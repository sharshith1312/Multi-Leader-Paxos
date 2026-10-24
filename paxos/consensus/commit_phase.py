from typing import Dict, TYPE_CHECKING

from paxos.consensus.catchup import CatchUpManager
from ..proto import paxos_pb2


from ..core import BallotNumber, Block, Config
from ..storage import LocalLog, Datastore
from .paxos_state import PaxosState

if TYPE_CHECKING:
    from paxos.server.paxos_server import PaxosServer


class CommitPhase:
    """Handles the COMMIT phase of Modified Paxos consensus."""
    
    def __init__(self, server_id: str, paxos_state: PaxosState, local_log: LocalLog, datastore: Datastore, server: 'PaxosServer'):
        self.server_id = server_id
        self.paxos_state = paxos_state
        self.local_log = local_log
        self.datastore = datastore
        self.server = server 
        self.catchup_manager = CatchUpManager(server_id, datastore)
    
    def create_commit_request(self, ballot: BallotNumber, major_block: Block, leader_last_block_id: int = None) -> paxos_pb2.CommitRequest:

        leader_block_id = leader_last_block_id if leader_last_block_id is not None else 0
        return paxos_pb2.CommitRequest(
            ballot_id=ballot.to_protobuf(),
            major_block=major_block.to_protobuf(),
            server_id=int(self.server_id[1:]),
            last_committed_block_id=leader_block_id
        )
    
    def handle_commit_request(self, ballot: BallotNumber, major_block: Block, leader_last_block_id: int = None, peer_stubs: Dict = None) -> paxos_pb2.CommitResponse:
        try:
            #  Sync check before processing CommitRequest
            if leader_last_block_id is not None:
                our_last_block_id = self.datastore.get_last_block_id()
                if our_last_block_id < leader_last_block_id:
                    print(f"[COMMIT] {self.server_id} is behind leader (us: {our_last_block_id}, leader: {leader_last_block_id})")
                    if peer_stubs:
                        print(f"[COMMIT] {self.server_id} syncing before committing")
                        success, our_last_committed_block_id, missing_blocks_updated = self.catchup_manager.request_catch_up_active(peer_stubs, leader_last_block_id)
                        for block in missing_blocks_updated:
                            self.local_log.remove_committed_transactions(block)
                            # Update balance manager for synced blocks
                            self.server.on_block_committed_do_balance_changes(block)
                        self.paxos_state.reset_accept_state_if_committed(self.datastore, self.server_id)
                        # Clean up local logs after sync
                        # self._cleanup_local_logs_after_commit_sync()
            
            if self._is_block_already_committed(major_block):
                print(f"[COMMIT] {self.server_id} major block {major_block.block_id} already committed")
                return paxos_pb2.CommitResponse(
                    success=True,
                    error_message=f"Block {major_block.block_id} already committed"
                )

            success = self.commit_block(ballot, major_block)
            return paxos_pb2.CommitResponse(
                success=success,
                error_message="" if success else "Commit failed"
            )
        except Exception as e:
            print(f"[ERROR handle_commit_request(....)] {self.server_id} COMMIT request handling failed: {e}")
            return paxos_pb2.CommitResponse(
                success=False,
                error_message=str(e)
            )
    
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
    
    def commit_block(self, ballot: BallotNumber, major_block: Block) -> bool:
        try:
            block_was_new = self.datastore.add_block(major_block)
            if not block_was_new:
                print(f"[COMMIT WARN] {self.server_id} block {major_block.block_id} already committed")
            
            if not self.local_log.remove_committed_transactions(major_block):
                print(f"[COMMIT WARN] {self.server_id} failed to update local log after commit")

            self.paxos_state.reset_accept_state()

            # Update balance manager
            self.server.on_block_committed_do_balance_changes(major_block)

            print(f"[PAXOS] {self.server_id} COMMITTED block {major_block.block_id} with log consistency")
            return True
            
        except Exception as e:
            print(f"[ERROR] {self.server_id} COMMIT failed: {e}")
            return False

 
    
    def send_commit_requests(self, ballot: BallotNumber, major_block: Block,
                           peer_stubs: Dict[str, any]) -> bool:
        commit_success = True
        
        # Commit locally first
        if not self.commit_block(ballot, major_block):
            commit_success = False
        
        leader_last_block_id = self.datastore.get_last_block_id() if self.datastore else 0
        request = self.create_commit_request(ballot, major_block, leader_last_block_id)
        
        # Send to all peers
        successful_commits = 0
        for peer_id, stub in peer_stubs.items():
            try:
                response = stub.Commit(request, timeout=Config.GRPC_TIMEOUT_SECONDS)
                if response.success:
                    successful_commits += 1
                    print(f"[PAXOS] {self.server_id} COMMIT successful at {peer_id}")
                else:
                    print(f"[WARN] {self.server_id} COMMIT failed at {peer_id}: {response.error_message}")
                    
            except Exception as e:
                print(f"[WARN] {self.server_id} failed to reach {peer_id} for COMMIT: {e}")
        
        print(f"[PAXOS] {self.server_id} consensus completed for block {major_block.block_id}")
        print(f"[PAXOS] {self.server_id} successful commits: {successful_commits + (1 if commit_success else 0)}/{len(peer_stubs) + 1}")
        
        return commit_success
    
    def _cleanup_local_logs_after_commit_sync(self):
        """Clean up local logs after sync during commit phase."""
        if not self.local_log or not self.datastore:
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
            print(f"[COMMIT] {self.server_id} removed {removed_count} committed transactions from local log after sync")
            self.local_log._write_transactions(uncommitted_transactions)
