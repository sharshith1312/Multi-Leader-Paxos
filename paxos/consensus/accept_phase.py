from typing import List, Dict, Optional, TYPE_CHECKING

from paxos.storage.datastore import Datastore
from paxos.storage.local_log import LocalLog

from ..proto import paxos_pb2
from ..core import BallotNumber, Block, Transaction, Config
from .paxos_state import PaxosState
from .catchup import CatchUpManager

if TYPE_CHECKING:
    from paxos.server.paxos_server import PaxosServer


class AcceptPhase:
    """Handles the ACCEPT phase of Modified Paxos consensus."""

    def __init__(self, server_id: str, paxos_state: PaxosState, datastore: Datastore, local_log: LocalLog, server: 'PaxosServer'):
        self.server_id = server_id
        self.paxos_state = paxos_state
        self.datastore = datastore
        self.local_log = local_log
        self.server = server
        self.catchup_manager = CatchUpManager(server_id, datastore)
    
    def create_major_block(self, ballot: BallotNumber, ack_responses: List[paxos_pb2.AckResponse],
                          last_block_id: int, curr_transaction: Transaction) -> Optional[Block]:

        try:
            # Analyze AcceptVal responses
            accept_val_responses = []
            empty_accept_val_responses = []
            
            for response in ack_responses:
                if response.accept_val and response.accept_val.transactions:
                    accept_val_responses.append(response)
                else:
                    empty_accept_val_responses.append(response)
            
            # Strategy - prefer empty AcceptVal quorum if possible
            if len(empty_accept_val_responses) >= Config.QUORUM_SIZE:
                print(f"[PAXOS] {self.server_id} forming quorum with {len(empty_accept_val_responses)} servers with empty AcceptVal")
                # Use empty AcceptVal responses to create new block
                return self._create_block_from_logs(ballot, empty_accept_val_responses, last_block_id, curr_transaction)
            
            # Handle AcceptVal responses
            if accept_val_responses:
                # Find highest AcceptVal
                highest_accept_val = None
                highest_accept_num = None
                
                for response in accept_val_responses:
                    accept_num = BallotNumber.from_protobuf(response.accept_num)
                    if not highest_accept_num or accept_num > highest_accept_num:
                        highest_accept_num = accept_num
                        highest_accept_val = Block.from_protobuf(response.accept_val)
                
                print(f"[PAXOS] {self.server_id} reusing valid AcceptVal from ballot {highest_accept_num}")
                return highest_accept_val
            
            # Phase 4: No AcceptVal, create from local logs
            return self._create_block_from_logs(ballot, ack_responses, last_block_id, curr_transaction)
            
        except Exception as e:
            print(f"[ERROR] {self.server_id} failed to create major block: {e}")
            return None

    def create_accept_request(self, ballot: BallotNumber, major_block: Block, 
                             leader_last_block_id: int = None) -> paxos_pb2.AcceptRequest:

        leader_block_id = leader_last_block_id if leader_last_block_id is not None else 0
        return paxos_pb2.AcceptRequest(
            ballot_id=ballot.to_protobuf(),
            major_block=major_block.to_protobuf(),
            server_id=int(self.server_id[1:]),
            last_committed_block_id=leader_block_id
        )
    
    def handle_accept_request(self, ballot: BallotNumber, major_block: Block, 
                             leader_last_block_id: int = None, peer_stubs: Dict = None) -> paxos_pb2.AcceptedResponse:
        try:

            # Check if we should accept this ballot
            if self.paxos_state.should_reject_ballot(ballot):
                return paxos_pb2.AcceptedResponse(
                    success=False,
                    error_message=f"Ballot {ballot} < current accept_num {self.paxos_state.accept_num}"
                )
            
            # Check if AcceptVal is already committed
            if self._is_block_already_committed(major_block):
                print(f"[PAXOS] {self.server_id} AcceptVal block {major_block.block_id} already committed")
                return paxos_pb2.AcceptedResponse(
                    success=False,
                    error_message=f"Block {major_block.block_id} already committed"
                )

            # Sync check before processing AcceptRequest
            if leader_last_block_id is not None and self.datastore:
                our_last_block_id = self.datastore.get_last_block_id()
                if our_last_block_id < leader_last_block_id:
                    print(f"[ACCEPT] {self.server_id} is behind leader (us: {our_last_block_id}, leader: {leader_last_block_id})")
                    if self.catchup_manager and peer_stubs:
                        print(f"[ACCEPT] {self.server_id} syncing before accepting")
                        success, our_last_committed_block_id, missing_blocks_updated = self.catchup_manager.request_catch_up_active(peer_stubs, leader_last_block_id)
                        for block in missing_blocks_updated:
                            self.local_log.remove_committed_transactions(block)
                            # Update balance manager for synced blocks
                            self.server.on_block_committed_do_balance_changes(block)
                        
                        self.paxos_state.reset_accept_state_if_committed(self.datastore, self.server_id)
                        # Clean up local logs after sync
                        # self._cleanup_local_logs_after_accept_sync() # if the above not working get all trasaction from block an do clean up
            
             # Check if AcceptVal is already committed
            if self._is_block_already_committed(major_block):
                print(f"[PAXOS] {self.server_id} AcceptVal block {major_block.block_id} already committed")
                return paxos_pb2.AcceptedResponse(
                    success=False,
                    error_message=f"Block {major_block.block_id} already committed"
                )
            
            # Update paxos state
            self.paxos_state.update_accept_state(ballot, major_block)
            
            print(f"[PAXOS] {self.server_id} ACCEPTED ballot {ballot} for block {major_block.block_id}")
            return paxos_pb2.AcceptedResponse(
                ballot_id=ballot.to_protobuf(),
                success=True
            )
            
        except Exception as e:
            print(f"[ERROR] {self.server_id} ACCEPT failed: {e}")
            return paxos_pb2.AcceptedResponse(
                success=False,
                error_message=str(e)
            )
    
    def send_accept_requests(self, ballot: BallotNumber, major_block: Block, peer_stubs: Dict[str, any]) -> List[paxos_pb2.AcceptedResponse]:
        accepted_responses = []
        
        # let leader's last committed block ID for synchronization
        leader_last_block_id = self.datastore.get_last_block_id() if self.datastore else 0
        
        # Create the accept request with sync info
        request = self.create_accept_request(ballot, major_block, leader_last_block_id)
        
        # Send to all peers
        for peer_id, stub in peer_stubs.items():
            try:
                response = stub.Accept(request, timeout=Config.GRPC_TIMEOUT_SECONDS)
                if response.success:
                    accepted_responses.append(response)
                    print(f"[PAXOS] {self.server_id} received ACCEPTED from {peer_id}")
                else:
                    print(f"[WARN] {self.server_id} ACCEPT rejected by {peer_id}: {response.error_message}")
                    
            except Exception as e:
                print(f"[WARN] {self.server_id} failed to reach {peer_id} for ACCEPT: {e}")
        
        # Check for quorum
        if len(accepted_responses) < Config.QUORUM_SIZE:
            error_msg = f"Insufficient ACCEPTED: {len(accepted_responses)}/{Config.QUORUM_SIZE}"
            print(f"[ERROR send_accept_requests(....)] {self.server_id} {error_msg}")
            return list()

        return accepted_responses

    def _is_block_already_committed(self, block: Block) -> bool:
        if not self.datastore:
            return False
        
        # Check if this exact block is committed
        committed_block = self.datastore.get_block(block.block_id)
        if committed_block:
            return True
        
        # Check if a later block is committed (indicates this block is outdated)
        last_committed_id = self.datastore.get_last_block_id()
        return last_committed_id >= block.block_id


    def _create_block_from_logs(self, ballot: BallotNumber, responses: List, last_block_id: int, curr_transaction: Transaction) -> Block:
        """Create new block from transaction logs."""
        # Collect and merge local logs
        all_transactions = []
        seen_tx_ids = set()
        
        for response in responses:
            for pb_tx in response.local_log:
                tx = Transaction.from_protobuf(pb_tx)
                if tx.id not in seen_tx_ids and curr_transaction.id != tx.id:
                    all_transactions.append(tx)
                    seen_tx_ids.add(tx.id)
        
        # Sort by timestamp for consistency
        all_transactions.sort(key=lambda x: x.timestamp)
        
        # Create new block
        next_block_id = last_block_id + 1
        major_block = Block(next_block_id, ballot, all_transactions)
        
        print(f"[PAXOS] {self.server_id} created new block {next_block_id} with {len(all_transactions)} transactions")
        return major_block
    
    def _cleanup_local_logs_after_accept_sync(self):
        if not hasattr(self, 'local_log') or not self.local_log or not self.datastore:
            return
            
        # Get all committed transaction sequences
        committed_sequences = set()
        for block in self.datastore.get_all_blocks():
            for tx in block.transactions:
                if tx.server_id == self.server_id:
                    committed_sequences.add(tx.sequence_number)
        
        current_transactions = self.local_log.get_all_transactions()
        
        # Remove transactions that are now committed
        uncommitted_transactions = [
            tx for tx in current_transactions 
            if tx.sequence_number not in committed_sequences
        ]
        
        if len(uncommitted_transactions) < len(current_transactions):
            removed_count = len(current_transactions) - len(uncommitted_transactions)
            print(f"[ACCEPT] {self.server_id} removed {removed_count} committed transactions from local log after sync")
            self.local_log._write_transactions(uncommitted_transactions)
