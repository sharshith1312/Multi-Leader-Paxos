import grpc
from typing import Dict, Set, Optional, Tuple
from ..proto import paxos_pb2_grpc, paxos_pb2

from ..core import Config

class PaxosGRPCClient:
    """gRPC client for communicating with other Paxos servers."""
    
    def __init__(self, server_id: str):
        self.server_id = server_id
        self.peers: Dict[str, str] = {}  # server_id -> address
        self.live_peers: Set[str] = set()
        self._stubs: Dict[str, paxos_pb2_grpc.PaxosServiceStub] = {}
        self._channels: Dict[str, grpc.Channel] = {}
    
    def add_peer(self, server_id: str, address: str):
        self.peers[server_id] = address
        self.live_peers.add(server_id)
        print(f"[INFO] {self.server_id} added peer {server_id} at {address}")
    
    def remove_peer(self, server_id: str):
        if server_id in self.live_peers:
            self.live_peers.remove(server_id)
            
            # Close connections
            if server_id in self._channels:
                self._channels[server_id].close()
                del self._channels[server_id]
            if server_id in self._stubs:
                del self._stubs[server_id]
                
            print(f"[INFO] {self.server_id} removed peer {server_id} from live peers")
    
    def get_stub(self, server_id: str) -> Optional[paxos_pb2_grpc.PaxosServiceStub]:
        if server_id not in self.live_peers:
            return None
        
        if server_id not in self._stubs:
            try:
                address = self.peers[server_id]
                channel = grpc.insecure_channel(address)
                stub = paxos_pb2_grpc.PaxosServiceStub(channel)
                
                self._channels[server_id] = channel
                self._stubs[server_id] = stub
                
            except Exception as e:
                print(f"[ERROR] {self.server_id} failed to create stub for {server_id}: {e}")
                self.remove_peer(server_id)
                return None
        
        return self._stubs[server_id]
    
    def get_all_stubs(self) -> Dict[str, paxos_pb2_grpc.PaxosServiceStub]:
        stubs = {}
        for peer_id in list(self.live_peers):
            stub = self.get_stub(peer_id)
            if stub:
                stubs[peer_id] = stub
        return stubs
    
    def test_peer_connectivity(self, server_id: str) -> bool:
        stub = self.get_stub(server_id)
        if not stub:
            return False
        
        try:
            # UsIng a simple balance query as a health check
            request = paxos_pb2.BalanceRequest(client_id='A')
            response = stub.GetBalance(request, timeout=Config.GRPC_TIMEOUT_SECONDS)
            return response.success
        except Exception as e:
            print(f"[WARN] {self.server_id} connectivity test failed for {server_id}: {e}")
            self.remove_peer(server_id)
            return False
    
    def get_live_peer_count(self) -> int:
        return len(self.live_peers)
    
    def get_total_server_count(self) -> int:
        return self.get_live_peer_count() + 1
    
    def has_quorum(self) -> bool:
        return self.get_total_server_count() >= Config.QUORUM_SIZE
    
    def cleanup(self):
        # Create a copy of channels to avoid "dictionary changed during iteration" error
        channels_to_close = list(self._channels.values())
        for channel in channels_to_close:
            try:
                channel.close()
            except Exception as e:
                print(f"[WARN] {self.server_id} error closing channel: {e}")
        
        self._channels.clear()
        self._stubs.clear()
        print(f"[INFO] {self.server_id} cleaned up all gRPC connections")
    
    def get_connection_summary(self) -> dict:
        return {
            'total_peers': len(self.peers),
            'live_peers': len(self.live_peers),
            'active_stubs': len(self._stubs),
            'has_quorum': self.has_quorum(),
            'live_peer_list': list(self.live_peers)
        }
