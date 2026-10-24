import time
from typing import List, Optional, Dict, TYPE_CHECKING

from paxos.core.data_structures import Block
from paxos.storage.datastore import Datastore
from paxos.storage.local_log import LocalLog
from ..proto import paxos_pb2
from ..core import BallotNumber, Config
from .paxos_state import PaxosState
from .catchup import CatchUpManager
from concurrent.futures import ThreadPoolExecutor, as_completed

if TYPE_CHECKING:
    from paxos.server.paxos_server import PaxosServer


class PreparePhase:

    def __init__(self, server_id: str, paxos_state: PaxosState, datastore: Datastore, local_log: LocalLog, server: 'PaxosServer'):
        self.server_id = server_id
        self.paxos_state = paxos_state
        self.datastore = datastore
        self.local_log = local_log
        self.server = server  # Reference to server for balance manager updates
        self.catchup_manager = CatchUpManager(server_id, datastore)
    
    def create_prepare_request(self, ballot: BallotNumber, last_committed_block_id: int) -> paxos_pb2.PrepareRequest:
        return paxos_pb2.PrepareRequest(
            ballot_id=ballot.to_protobuf(),
            last_committed_block_id=last_committed_block_id,
            server_id=int(self.server_id[1:])  # Convert S1 -> 1
        )
    
    def handle_prepare_request(self, ballot: BallotNumber, last_committed_block_id: int, peer_stubs: Dict = None) -> paxos_pb2.AckResponse:

        try:
            is_outdated = False
            if self.paxos_state.should_reject_ballot(ballot):
                return paxos_pb2.AckResponse(
                    success=False,
                    error_message=f"Ballot {ballot} <= current accept_num {self.paxos_state.accept_num}",
                    is_outdated=is_outdated
                )
            
            # Check if leader is behind IMMEDITELY respond with false so that leader can sync
            our_last_committed_block_id = self.datastore.get_last_block_id()
            
            if last_committed_block_id < our_last_committed_block_id:
                return paxos_pb2.AckResponse(
                    success=False,
                    error_message=f"Leader behind: leader_block={last_committed_block_id}, our_block={our_last_committed_block_id}",
                    last_block_id=our_last_committed_block_id,
                    is_outdated=True
                )

            # Handling case if the server is behind the leader
            is_outdated = self.catchup_manager.is_outdated(last_committed_block_id)
            
            if is_outdated and peer_stubs:
                print(f"[CATCHUP] {self.server_id} triggering active catch-up in PREPARE phase")
                try:
                    success, our_last_committed_block_id, missing_blocks_updated = self.catchup_manager.request_catch_up_active(peer_stubs, last_committed_block_id) # we can just get missing blocks from leader and sync no need to call all the peers
                    for block in missing_blocks_updated:
                        self.local_log.remove_committed_transactions(block)
                        # Update balance manager for synced blocks
                        self.server.on_block_committed_do_balance_changes(block)
                    self.paxos_state.reset_accept_state_if_committed(self.datastore, self.server_id)
                except Exception as catchup_error:
                    print(f"[WARN] {self.server_id} catch-up failed in PREPARE: {catchup_error}")

            old_accept_num = self.paxos_state.accept_num
            old_accept_val = self.paxos_state.accept_val  
            has_old_accept_val = self.paxos_state.has_accept_val()

            print(f"[PAXOS] {self.server_id} PREPARE: old_accept_num={old_accept_num}, has_val={has_old_accept_val}")
            if has_old_accept_val:
                promise_transactions = list()
            else:
                promise_transactions = self.local_log.get_all_transactions()

            response = paxos_pb2.AckResponse(
                ballot_id=ballot.to_protobuf(),
                local_log=[tx.to_protobuf() for tx in promise_transactions],
                last_block_id=our_last_committed_block_id,
                success=True,
                is_outdated=False
            )

            if old_accept_num is not None:
                response.accept_num.CopyFrom(old_accept_num.to_protobuf())
                print(f"[PAXOS] {self.server_id} including previous accept_num: {old_accept_num}")

            if old_accept_val is not None:
                response.accept_val.CopyFrom(old_accept_val.to_protobuf())
                print(f"[PAXOS] {self.server_id} including previous accept_val: block {old_accept_val.block_id}")

            self.paxos_state.update_accept_state(ballot)
            print(f"[PAXOS] {self.server_id} updated accept_num to {ballot}")
            
            return response
            
        except Exception as e:
            print(f"[ERROR handle_prepare_request(...)] {self.server_id} PREPARE failed: {e}")
            return paxos_pb2.AckResponse(
                success=False,
                error_message=str(e),
                is_outdated=False
            )
    
    def _send_prepare_to_peer(self, peer_id: str, stub, request: paxos_pb2.PrepareRequest) -> Optional[paxos_pb2.AckResponse]:
        try:
            response = stub.Prepare(request, timeout=Config.GRPC_TIMEOUT_SECONDS)
            
            if response.success:
                if hasattr(response, 'is_outdated') and response.is_outdated:
                    print(f"[PAXOS] {self.server_id} received ACK from {peer_id} (OUTDATED)")
                else:
                    print(f"[PAXOS] {self.server_id} received ACK from {peer_id}")
            else:
                print(f"[WARN] {self.server_id} ACK rejected by {peer_id}: {response.error_message}")
            
            return response
            
        except Exception as e:
            print(f"[ERROR _send_prepare_to_peer(....)] {self.server_id} failed to reach {peer_id}: {e}")
            return None
    
    def send_prepare_requests(self, ballot: BallotNumber, last_block_id: int, 
                        peer_stubs: Dict[str, any]) -> List[paxos_pb2.AckResponse]:
        
        request = self.create_prepare_request(ballot, last_block_id)
        
        # Step 1: Send prepare requests in parallel
        def send_parallel_requests(request):
            futures = {}
            with ThreadPoolExecutor(max_workers=len(peer_stubs)) as executor:
                for peer_id, stub in peer_stubs.items():
                    future = executor.submit(self._send_prepare_to_peer, peer_id, stub, request)
                    futures[future] = peer_id
            return futures

        futures = send_parallel_requests(request)

        # Step 2: Wait until initial timeout
        all_responses = []
        try:
            for future in as_completed(futures, timeout=Config.INITIAL_PREPARE_TIMEOUT):
                response = future.result()
                peer_id = futures[future]
                if response:
                    all_responses.append((peer_id, response))
        except Exception:
            print(f"[WARN] Timeout warning or {self.server_id} failed to get response from {futures[future]}: {e}")
        
        # Step 3: Check for reject requests with is_outdated=True
        outdated_rejections = []
        for peer_id, response in all_responses:
            if not response.success and getattr(response, 'is_outdated', False):
                outdated_rejections.append((peer_id, response))
        
        # If we have outdated rejections, sync and retry
        if outdated_rejections:
            print(f"[LEADER] {self.server_id} detected {len(outdated_rejections)} outdated rejections, syncing...")
            
            # Cancel remaining futures if possible (best effort)
            for future in futures:
                if not future.done():
                    future.cancel()
            
            # Sync with peers
            try:
                success, last_block_id, missing_blocks_updated = self.catchup_manager.request_catch_up_active(peer_stubs, last_block_id)
                for block in missing_blocks_updated:
                    self.local_log.remove_committed_transactions(block)  
                    # Update balance manager for synced blocks
                    self.server.on_block_committed_do_balance_changes(block)
                self.paxos_state.reset_accept_state_if_committed(self.datastore, self.server_id)
                if not success:
                    print(f"[LEADER] {self.server_id} sync reported failure, aborting PREPARE")
                    return []
                else:
                    print(f"[LEADER] {self.server_id} sync completed")
            except Exception as e:
                print(f"[LEADER] {self.server_id} sync failed: {e}")
            
            # Step 4: Send parallel requests again after sync
            updated_last_block_id = self.datastore.get_last_block_id() if self.datastore else last_block_id
            new_ballot = BallotNumber(ballot.round_id + 1, ballot.proposer_id)
            updated_request = self.create_prepare_request(new_ballot, updated_last_block_id)
            self.paxos_state.set_proposer(new_ballot)
            futures = send_parallel_requests(updated_request)
            
            # Wait for responses again
            all_responses = []
            try:
                for future in as_completed(futures, timeout=Config.INITIAL_PREPARE_TIMEOUT):
                    response = future.result()
                    peer_id = futures[future]
                    if response:
                        all_responses.append((peer_id, response))
            except Exception:
                pass
                # Timeout waiting for responses, continue

        # Step 5: Check if we reached quorum without rejections
        successful_responses = [resp for _, resp in all_responses if resp.success]
        rejection_count = len([resp for _, resp in all_responses if not resp.success])
        
        if len(successful_responses) >= Config.QUORUM_SIZE : # and rejection_count == 0
            print(f"[LEADER] {self.server_id} quorum reached, waiting for remaining servers...")
            
            # Start timer for 5-10 seconds to wait for remaining servers
            remaining_futures = [f for f in futures if not f.done()]
            if remaining_futures:
                try:
                    for future in as_completed(remaining_futures, timeout=Config.QUORUM_WAIT_TIMEOUT):
                        response = future.result()
                        peer_id = futures[future]
                        if response and response.success:
                            all_responses.append((peer_id, response))
                            successful_responses.append(response)
                            print(f"[LEADER] {self.server_id} additional ACK from {peer_id}")
                except Exception:
                    # Timeout waiting for remaining servers, continue
                    pass
        
        # Final check
        ack_responses = [resp for _, resp in all_responses if resp.success]
        
        if len(ack_responses) < Config.QUORUM_SIZE:
            print(f"[LEADER] {self.server_id} insufficient ACKs: {len(ack_responses)}/{Config.QUORUM_SIZE}")
            return []
        
        return ack_responses
    

    def _get_committed_transaction_sequences(self) -> set:
        """Get sequence numbers of all committed transactions."""
        committed_sequences = set()
        for block in self.datastore.get_all_blocks():
            for tx in block.transactions:
                if tx.server_id == self.server_id:
                    committed_sequences.add(tx.sequence_number)
        return committed_sequences
    
    # currently not used
    def _cleanup_local_logs_after_sync(self):
        if not self.local_log or not self.datastore:
            return
            
        committed_sequences = self._get_committed_transaction_sequences()
        current_transactions = self.local_log.get_all_transactions()
        
        uncommitted_transactions = [
            tx for tx in current_transactions 
            if tx.sequence_number not in committed_sequences
        ]
        
        if len(uncommitted_transactions) < len(current_transactions):
            removed_count = len(current_transactions) - len(uncommitted_transactions)
            print(f"[LEADER] {self.server_id} removed {removed_count} committed transactions from local log after sync")
            self.local_log._write_transactions(uncommitted_transactions)

    def validate_ack_response(self, response: paxos_pb2.AckResponse, expected_ballot: BallotNumber) -> bool:
        if not response.success:
            return False
        
        response_ballot = BallotNumber.from_protobuf(response.ballot_id)
        return response_ballot == expected_ballot
