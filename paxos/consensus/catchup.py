from typing import List, Optional, Dict, Tuple
from ..proto import paxos_pb2, paxos_pb2_grpc
from ..core.data_structures import Block
from ..core.config import Config
from ..storage.datastore import Datastore


class CatchUpManager:
    
    def __init__(self, server_id: str, datastore: Datastore):
        self.server_id = server_id
        self.datastore = datastore
        self.catch_up_in_progress = False
    
    def is_outdated(self, proposer_last_block_id: int) -> bool:

        our_last_block_id = self.datastore.get_last_block_id()
        is_behind = our_last_block_id < proposer_last_block_id
        
        if is_behind:
            print(f"[CATCHUP] {self.server_id} is outdated: we have block {our_last_block_id}, proposer has {proposer_last_block_id}")
        
        return is_behind

    def request_catch_up_active(self, peer_stubs: Dict[str, paxos_pb2_grpc.PaxosServiceStub], target_block_id: Optional[int] = None):
        if self.catch_up_in_progress:
            print(f"[CATCHUP] {self.server_id} catch-up already in progress")
            return False, None, []

        self.catch_up_in_progress = True
        
        try:
            our_last_block_id = self.datastore.get_last_block_id()
            # Combined query and sync - get max block ID and missing blocks in one call
            if our_last_block_id > 0:
                curr_block_id, success, missing_blocks = self._query_and_sync_missing_blocks(peer_stubs, our_last_block_id, target_block_id)
                    
                if success:
                    print(f"[CATCHUP] {self.server_id} successfully queried and synced missing blocks to block {curr_block_id}")
                    return True, curr_block_id, missing_blocks
                else:
                    print(f"[CATCHUP] {self.server_id} failed to catch up from any server")
                    return False, our_last_block_id, []
            else:
                print(f"[CATCHUP] {self.server_id} has no blocks to catch up")
                return True, our_last_block_id, []

        finally:
            self.catch_up_in_progress = False
    
    def _query_and_sync_missing_blocks(self, peer_stubs: Dict[str, paxos_pb2_grpc.PaxosServiceStub], our_last_block_id: int, target_block_id: Optional[int] = None) -> Tuple[int, bool, List[Block]]:
    
        max_block_id = our_last_block_id
        blocks_applied = 0
        if target_block_id and target_block_id == our_last_block_id:
            print(f"[CATCHUP] {self.server_id} already up-to-date (block {our_last_block_id})")
            return our_last_block_id, True, []

        print(f"[CATCHUP] {self.server_id} querying and syncing from block {our_last_block_id}")
        missing_blocks_info = []
        for server_id, stub in peer_stubs.items():
            try:
                # Single call to get missing blocks (which also reveals max block ID)
                sync_request = paxos_pb2.SyncRequest(
                    last_known_block_id=our_last_block_id,
                    server_id=int(self.server_id[1:])
                )
                
                sync_response = stub.SyncMissingBlocks(sync_request, timeout=Config.GRPC_TIMEOUT_SECONDS * 2)
                
                if not sync_response.success:
                    print(f"[CATCHUP] {self.server_id} sync failed with {server_id}: {sync_response.error_message}")
                    continue
                
                if not sync_response.missing_blocks:
                    print(f"[CATCHUP] {self.server_id} no missing blocks from {server_id}")
                    continue
                
                # Convert and apply missing blocks
                missing_blocks = [Block.from_protobuf(pb_block) for pb_block in sync_response.missing_blocks]
                
                print(f"[CATCHUP] {self.server_id} received {len(missing_blocks)} missing blocks from {server_id}")
                
                # Update max_block_id from received blocks
                for block in missing_blocks:
                    max_block_id = max(max_block_id, block.block_id)
                
                # Apply blocks in order
                for block in sorted(missing_blocks, key=lambda b: b.block_id):
                    if block.block_id <= our_last_block_id:
                        continue  # Skip blocks we already have
                        
                    if self.datastore.add_block(block):
                        missing_blocks_info.append(block)
                        print(f"[CATCHUP] {self.server_id} applied block {block.block_id}")
                        blocks_applied += 1
                        our_last_block_id = max(our_last_block_id, block.block_id)
                    else:
                        print(f"[WARN] {self.server_id} block {block.block_id} already exists or failed to add")
                
                # If we have a specific target and reached it, we can stop
                if target_block_id and our_last_block_id >= target_block_id:
                    break
                    
            except Exception as e:
                print(f"[CATCHUP] {self.server_id} failed to query/sync with {server_id}: {e}")
                continue
        
        # Success if we're now caught up to or beyond the maximum block ID discovered
        current_block_id = self.datastore.get_last_block_id()
        success = current_block_id >= max_block_id
        
        if blocks_applied > 0:
            print(f"[CATCHUP] {self.server_id} applied {blocks_applied} blocks, now at block {current_block_id}")

        return current_block_id, success, missing_blocks_info
