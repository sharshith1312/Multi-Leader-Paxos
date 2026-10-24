import time
import threading
from typing import Tuple, List
from ..proto import paxos_pb2


from ..core import Transaction, Block, BallotNumber, Config
from ..storage import LocalLog, Datastore, BalanceManager
from ..consensus import PaxosState
from ..consensus.prepare_phase import PreparePhase
from ..consensus.accept_phase import AcceptPhase
from ..consensus.commit_phase import CommitPhase
from ..consensus.catchup import CatchUpManager
from ..network import PaxosGRPCClient


class PaxosServer:
    """Modified Paxos consensus protocol."""
    
    def __init__(self, server_id: str, port: int):
        self.server_id = server_id
        self.port = port
        self.client_id = Config.CLIENT_IDS[Config.SERVER_IDS.index(server_id)]
        
        # Storage components
        self.local_log = LocalLog(server_id)
        self.datastore = Datastore(server_id)
        self.balance_manager = BalanceManager(server_id)
        
        # Consensus components  
        self.paxos_state = PaxosState()
        self.prepare_phase = PreparePhase(server_id, self.paxos_state, self.datastore, self.local_log, self)
        self.accept_phase = AcceptPhase(server_id, self.paxos_state, self.datastore, self.local_log, self)
        self.commit_phase = CommitPhase(server_id, self.paxos_state, self.local_log, self.datastore, self)
        
        self.catchup_manager = CatchUpManager(server_id, self.datastore)
        
        # Network components
        self.grpc_client = PaxosGRPCClient(server_id)
        
        # Thread safety
        self.lock = threading.Lock()
        
        # Performance tracking
        self.transaction_count = 0
        self.start_time = time.time()
        self.latency_sum = 0.0
        
        # Round management
        self.round_counter = 0
        
        print(f"[INFO] {self.server_id} initialized on port {port}, managing client {self.client_id}")
        
    
    def add_peer(self, server_id: str, address: str):
        self.grpc_client.add_peer(server_id, address)
    
    def perform_startup_catchup(self):
        try:
            peer_stubs = self.grpc_client.get_all_stubs()
            if peer_stubs:  # Only if we have peers to sync with
                print(f"[CATCHUP] {self.server_id} performing startup catch-up")
                success, our_last_committed_block_id, missing_blocks_updated = self.catchup_manager.request_catch_up_active(peer_stubs)
                for block in missing_blocks_updated:
                    self.local_log.remove_committed_transactions(block)
                    # Update balance manager for synced blocks
                    self.on_block_committed_do_balance_changes(block)
                self.paxos_state.reset_accept_state_if_committed(self.datastore, self.server_id)
                if not success:
                    print(f"[WARN] {self.server_id} startup catch-up failed or not needed")
                else:
                    print(f"[INFO] {self.server_id} startup catch-up completed successfully")

        except Exception as e:
            print(f"[ERROR] {self.server_id} startup catch-up failed: {e}")
    
    def remove_peer(self, server_id: str):
        self.grpc_client.remove_peer(server_id)
    
    def get_balance(self, client_id: str) -> float:
        return self.balance_manager.get_balance(client_id)
    
    def has_sufficient_balance(self, client_id: str, amount: float) -> bool:
        return self.balance_manager.has_sufficient_balance(client_id, amount)
    
    def submit_transaction(self, transaction: Transaction) -> Tuple[bool, str, bool]:
        start_time = time.time()
        consensus_triggered = False
        
        try:
            # Add to local log
            if not self.local_log.add_transaction(transaction):
                return False, "Transaction already exists", False
            
            print(f"[INFO] {self.server_id} received transaction: {transaction.sender} -> {transaction.receiver}, ${transaction.amount}")
            
            # Check if sender has sufficient balance and update balances
            if self.balance_manager.update_balance_for_transaction(transaction.sender, transaction.receiver, transaction.amount):
                print(f"[INFO] {self.server_id} transaction applied locally (sufficient balance)")
            else:
                print(f"[WARN] {self.server_id} insufficient balance for {transaction.sender}, triggering consensus")
                consensus_triggered = True
                success, final_msg = self._trigger_consensus(transaction)
                if not success:
                    if "Insufficient balance" in final_msg:
                        self.local_log.remove_transaction(transaction)
                        print(f"[INFO] {self.server_id} removed transaction {transaction.id} from local log as the balance is insufficient even after consensus")
                    return False, final_msg, True
            
            # Update performance metrics
            self.transaction_count += 1
            self.latency_sum += (time.time() - start_time) * 1000  # ms
            
            return True, "", consensus_triggered
            
        except Exception as e:
            print(f"[ERROR] {self.server_id} failed to submit transaction: {e}")
            return False, str(e), consensus_triggered

    def _trigger_consensus(self, triggering_transaction: Transaction) -> Tuple[bool, str]:
        with self.lock:
            if self.paxos_state.is_proposer:
                print(f"[WARN] {self.server_id} already proposing, skipping")
                return False, "Another consensus already in progress"
            
            max_attempts = 3
            attempt = 0
            
            while attempt < max_attempts:
                attempt += 1
                try:
                    self.round_counter += 1
                    ballot = BallotNumber(self.round_counter, int(self.server_id[1:]))
                    self.paxos_state.set_proposer(ballot)
                    print(f"[PAXOS] {self.server_id} starting consensus attempt {attempt}/{max_attempts} with ballot {ballot}")
                    
                    # Phase 1: PREPARE
                    ack_responses, prepare_success = self._execute_prepare_phase(ballot)
                    if not prepare_success:
                        print(f"[PAXOS] {self.server_id} PREPARE phase failed, checking if transaction can now be processed")
                        # Check if another consensus completed and our transaction can now be processed
                        if self.balance_manager.update_balance_for_transaction(
                            triggering_transaction.sender, 
                            triggering_transaction.receiver, 
                            triggering_transaction.amount
                        ):
                            print(f"[PAXOS] {self.server_id} transaction now has sufficient balance after other consensus")
                            return True, "Transaction processed after external consensus"
                        continue
                        
                    # Phase 2: ACCEPT
                    major_block, accept_phase_status = self._execute_accept_phase(ballot, ack_responses, triggering_transaction)
                    if not accept_phase_status:
                        print(f"[PAXOS] {self.server_id} ACCEPT phase failed")
                        continue
                    
                    # Phase 3: COMMIT
                    commit_success = self._execute_commit_phase(ballot, major_block)  # send this request in thread
                    if commit_success:
                        print(f"[PAXOS] {self.server_id} consensus completed successfully")
                        # Check if our triggering transaction can now be processed
                        if self.balance_manager.update_balance_for_transaction(
                            triggering_transaction.sender,
                            triggering_transaction.receiver,
                            triggering_transaction.amount
                        ):
                            print(f"[PAXOS] {self.server_id} triggering transaction processed after consensus")
                            return True, "Transaction processed after successful consensus"
                        else:
                            print(f"[PAXOS] {self.server_id} triggering transaction still has insufficient balance after consensus")
                            return False, f"Insufficient balance for {triggering_transaction.sender} even after consensus"
                    else:
                        print(f"[PAXOS] {self.server_id} COMMIT phase failed")
                        return False, "Only Commit phase failed the block is already accepted by majority paxos handles this case"
                    
                except Exception as e:
                    print(f"[ERROR] {self.server_id} consensus attempt {attempt} failed: {e}")
                    continue
                finally:
                    self.paxos_state.clear_proposer()
            
            # All attempts failed
            print(f"[ERROR] {self.server_id} consensus failed after {max_attempts} attempts")
            return False, f"Consensus failed after {max_attempts} attempts"
    
    def _execute_prepare_phase(self, ballot: BallotNumber) -> List[paxos_pb2.AckResponse]:
        try:
            last_block_id = 0
            peer_stubs = self.grpc_client.get_all_stubs()

            print(f"[LEADER] {self.server_id} executing PREPARE phase with synchronization awareness for ballot {ballot}")

            # Leader catch-up before starting consensus
            print(f"[LEADER] {self.server_id} performing pre-consensus catch-up")
            success, last_block_id, missing_blocks_info = self.catchup_manager.request_catch_up_active(peer_stubs)
            for block in missing_blocks_info:
                self.local_log.remove_committed_transactions(block)
                # Update balance manager for all synced blocks
                self.on_block_committed_do_balance_changes(block)
            self.paxos_state.reset_accept_state_if_committed(self.datastore, self.server_id)
            ack_responses = []
            # Include self response first
            self_response = self.prepare_phase.handle_prepare_request(ballot, last_block_id, peer_stubs)
            if self_response.success:
                ack_responses.append(self_response)
                print(f"[LEADER] {self.server_id} included self ACK")
            else:
                print(f"[LEADER] {self.server_id} self PREPARE failed: {self_response.error_message}")
            
            peer_responses = self.prepare_phase.send_prepare_requests(ballot, last_block_id, peer_stubs)
            ack_responses.extend(peer_responses)
            success = True if Config.QUORUM_SIZE <= len(ack_responses) else False
            print(f"[LEADER] {self.server_id} PREPARE phase completed with {len(ack_responses)} total ACKs")
            return ack_responses, success
                
        except Exception as e:
            print(f"[ERROR] {self.server_id} PREPARE phase failed: {e}")
            return [], False
    
    def _execute_accept_phase(self, ballot: BallotNumber, ack_responses: List[paxos_pb2.AckResponse], curr_transaction: Transaction) -> Block:
        try:
            # Create major block
            last_block_id = self.datastore.get_last_block_id()
            major_block = self.accept_phase.create_major_block(ballot, ack_responses, last_block_id, curr_transaction)
            if not major_block:
                print(f"[PAXOS] {self.server_id} failed to create major block")
                return None
            
            # Include self response
            accepted_responses = []
            last_block_id = self.datastore.get_last_block_id()
            peer_stubs = self.grpc_client.get_all_stubs()
            self_response = self.accept_phase.handle_accept_request(ballot, major_block, last_block_id, peer_stubs)
            if self_response.success:
                accepted_responses.append(self_response)
            
            # Send to peers and collect responses
            peer_responses = self.accept_phase.send_accept_requests(ballot, major_block, peer_stubs)
            accepted_responses.extend(peer_responses)
            success = True if Config.QUORUM_SIZE <= len(accepted_responses) else False
            return major_block, success
        except Exception as e:
            print(f"[ERROR] {self.server_id} ACCEPT phase failed: {e}")
            return None
    
    def _execute_commit_phase(self, ballot: BallotNumber, major_block: Block) -> bool:
        try:
            peer_stubs = self.grpc_client.get_all_stubs()
            return self.commit_phase.send_commit_requests(ballot, major_block, peer_stubs)
            
        except Exception as e:
            print(f"[ERROR] {self.server_id} COMMIT phase failed: {e}")
            return False
    
    # gRPC request handlers (called by the gRPC service)

    def handle_prepare_request(self, ballot: BallotNumber, last_block_id: int, peer_stubs: dict) -> paxos_pb2.AckResponse:
        return self.prepare_phase.handle_prepare_request(ballot, last_block_id, peer_stubs)

    def handle_accept_request(self, ballot: BallotNumber, major_block: Block, last_committed_block_id: int, peer_stubs: dict) -> paxos_pb2.AcceptedResponse:
        return self.accept_phase.handle_accept_request(ballot, major_block, last_committed_block_id, peer_stubs)

    def handle_commit_request(self, ballot: BallotNumber, major_block: Block, 
                             leader_last_block_id: int = None, peer_stubs: dict = None) -> paxos_pb2.CommitResponse:
        return self.commit_phase.handle_commit_request(ballot, major_block, leader_last_block_id, peer_stubs)
    
    def get_missing_blocks(self, last_known_block_id: int) -> List[Block]:
        return self.datastore.get_blocks_after(last_known_block_id)
    
    def on_block_committed_do_balance_changes(self, block: Block):
        try:
            self.balance_manager.apply_block_changes(block)
            print(f"[INFO] {self.server_id} updated balances for committed block {block.block_id}")
        except Exception as e:
            print(f"[ERROR] {self.server_id} failed to update balances for block {block.block_id}: {e}")
    
    
    # Utility methods for CLI
    
    def get_performance_stats(self) -> Tuple[float, float]:
        elapsed = time.time() - self.start_time
        throughput = self.transaction_count / elapsed if elapsed > 0 else 0
        avg_latency = self.latency_sum / self.transaction_count if self.transaction_count > 0 else 0
        return throughput, avg_latency
    
    def cleanup(self):
        self.grpc_client.cleanup()
        print(f"[INFO] {self.server_id} server cleanup completed")
