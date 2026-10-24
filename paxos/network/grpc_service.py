from typing import TYPE_CHECKING
from ..proto import paxos_pb2, paxos_pb2_grpc

from ..core import Transaction, BallotNumber, Block

if TYPE_CHECKING:
    # Avoid circular imports for type hints
    from ..server.paxos_server import PaxosServer


class PaxosGRPCService(paxos_pb2_grpc.PaxosServiceServicer):
    """gRPC service implementation for Paxos protocol."""
    
    def __init__(self, server: 'PaxosServer'):
        self.server = server
    
    def Prepare(self, request: paxos_pb2.PrepareRequest, context) -> paxos_pb2.AckResponse:
        try:
            ballot = BallotNumber.from_protobuf(request.ballot_id)
            peer_stubs = self.server.grpc_client.get_all_stubs()
            return self.server.handle_prepare_request(ballot, request.last_committed_block_id, peer_stubs)
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} PREPARE gRPC error: {e}")
            return paxos_pb2.AckResponse(
                success=False,
                error_message=str(e)
            )
    
    def Accept(self, request: paxos_pb2.AcceptRequest, context) -> paxos_pb2.AcceptedResponse:
        try:
            ballot = BallotNumber.from_protobuf(request.ballot_id)
            major_block = Block.from_protobuf(request.major_block)
            leader_last_block_id = getattr(request, 'last_committed_block_id', 0)
            peer_stubs = self.server.grpc_client.get_all_stubs()
            return self.server.handle_accept_request(ballot, major_block, leader_last_block_id, peer_stubs)
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} ACCEPT gRPC error: {e}")
            return paxos_pb2.AcceptedResponse(
                success=False,
                error_message=str(e)
            )
    
    def Commit(self, request: paxos_pb2.CommitRequest, context) -> paxos_pb2.CommitResponse:
        try:
            ballot = BallotNumber.from_protobuf(request.ballot_id)
            major_block = Block.from_protobuf(request.major_block)
            leader_last_block_id = getattr(request, 'last_committed_block_id', 0)
            peer_stubs = self.server.grpc_client.get_all_stubs()
            return self.server.handle_commit_request(ballot, major_block, leader_last_block_id, peer_stubs)
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} COMMIT gRPC error: {e}")
            return paxos_pb2.CommitResponse(
                success=False,
                error_message=str(e)
            )
    
    def SyncMissingBlocks(self, request: paxos_pb2.SyncRequest, context) -> paxos_pb2.SyncResponse:
        try:
            requesting_server_id = f"S{request.server_id}" if request.server_id else "Unknown"
            last_known_block = request.last_known_block_id
            our_last_block = self.server.datastore.get_last_block_id()
            
            print(f"[CATCHUP] {self.server.server_id} received sync request from {requesting_server_id}: they have block {last_known_block}, we have {our_last_block}")
            
            # Validate request
            if last_known_block <= 0:
                return paxos_pb2.SyncResponse(
                    success=False,
                    error_message="Invalid last_known_block_id (negative) or No blocks available"
                )
            
            # Handle special case: requesting server is ahead of us
            if last_known_block >= our_last_block:
                print(f"[WARN] {self.server.server_id} requesting server {requesting_server_id} is ahead or in sync (they: {last_known_block}, us: {our_last_block})")
                return paxos_pb2.SyncResponse(
                    missing_blocks=[],
                    success=True,
                    error_message=f"Requesting server is ahead or in sync: {last_known_block} > {our_last_block}"
                )
            
            
            # Get missing blocks
            missing_blocks = self.server.get_missing_blocks(last_known_block)
            
            if missing_blocks:
                block_ids = [block.block_id for block in missing_blocks]
                print(f"[CATCHUP] {self.server.server_id} sending {len(missing_blocks)} blocks to {requesting_server_id}: {block_ids}")
                
                # Limit the number of blocks sent in one request to prevent overwhelming
                max_blocks_per_sync = 500  # Configurable limit
                if len(missing_blocks) > max_blocks_per_sync:
                    print(f"[WARN] {self.server.server_id} limiting sync to {max_blocks_per_sync} blocks (total: {len(missing_blocks)})")
                    missing_blocks = missing_blocks[:max_blocks_per_sync]
                
                return paxos_pb2.SyncResponse(
                    missing_blocks=[block.to_protobuf() for block in missing_blocks],
                    success=True
                )
            else:
                print(f"[CATCHUP] {self.server.server_id} no missing blocks for {requesting_server_id}")
                return paxos_pb2.SyncResponse(
                    missing_blocks=[],
                    success=True
                )
                
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} SYNC gRPC error: {e}")
            return paxos_pb2.SyncResponse(
                success=False,
                error_message=f"Sync failed: {str(e)}"
            )
    
    def SubmitTransaction(self, request: paxos_pb2.TransactionRequest, context) -> paxos_pb2.TransactionResponse:
        try:
            print(f"[INFO] {self.server.server_id} SUBMIT gRPC request received for transaction {request.transaction.id}")
            transaction = Transaction.from_protobuf(request.transaction)
            success, error_msg, consensus_triggered = self.server.submit_transaction(transaction)
            
            return paxos_pb2.TransactionResponse(
                success=success,
                error_message=error_msg,
                consensus_triggered=consensus_triggered
            )
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} SUBMIT gRPC error: {e}")
            return paxos_pb2.TransactionResponse(
                success=False,
                error_message=str(e),
                consensus_triggered=False
            )
    
    def GetBalance(self, request: paxos_pb2.BalanceRequest, context) -> paxos_pb2.BalanceResponse:
        try:
            print(f"[INFO] {self.server.server_id} BALANCE gRPC request received for client {request.client_id}")
            balance = self.server.get_balance(request.client_id)
            return paxos_pb2.BalanceResponse(
                balance=balance,
                success=True
            )
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} BALANCE gRPC error: {e}")
            return paxos_pb2.BalanceResponse(
                balance=0.0,
                success=False,
                error_message=str(e)
            )

    def GetLocalLog(self, request: paxos_pb2.ServerInfoRequest, context) -> paxos_pb2.LocalLogResponse:
        try:
            print(f"[INFO] {self.server.server_id} GET_LOCAL_LOG gRPC request received for server {request.server_id}")
            transactions = self.server.local_log.get_all_transactions()
            return paxos_pb2.LocalLogResponse(
                transactions=[tx.to_protobuf() for tx in transactions],
                success=True
            )
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} GET_LOCAL_LOG gRPC error: {e}")
            return paxos_pb2.LocalLogResponse(
                transactions=[],
                success=False,
                error_message=str(e)
            )

    def GetDatastore(self, request: paxos_pb2.ServerInfoRequest, context) -> paxos_pb2.DatastoreResponse:
       
        try:
            print(f"[INFO] {self.server.server_id} GET_DATASTORE gRPC request received for server {request.server_id}")
            blocks = self.server.datastore.get_all_blocks()
            return paxos_pb2.DatastoreResponse(
                blocks=[block.to_protobuf() for block in blocks],
                success=True
            )
        except Exception as e:
            print(f"[ERROR] {self.server.server_id} GET_DATASTORE gRPC error: {e}")
            return paxos_pb2.DatastoreResponse(
                blocks=[],
                success=False,
                error_message=str(e)
            )