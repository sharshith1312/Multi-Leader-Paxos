import grpc
import threading
import time
import multiprocessing
import signal
import os
import sys
from concurrent import futures
from typing import Dict, Optional, Any
import atexit
from ..proto import paxos_pb2_grpc, paxos_pb2
from ..core import Config, Transaction
from ..server import PaxosServer
from ..network import PaxosGRPCService


def _run_server_process(server_id: str, port: int, is_initial_startup: bool = False):
    try:
        print(f"[PROCESS] Starting server {server_id} in process {os.getpid()}")
        
        # Create server instance
        server = PaxosServer(server_id, port)
        
        # Add peers
        for peer_id, peer_port in Config.SERVER_PORTS.items():
            if peer_id != server_id:
                server.add_peer(peer_id, f"localhost:{peer_port}")
        
        # Create and start gRPC server
        grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=Config.MAX_WORKERS))
        grpc_service = PaxosGRPCService(server)
        paxos_pb2_grpc.add_PaxosServiceServicer_to_server(grpc_service, grpc_server)
        grpc_server.add_insecure_port(f"[::]:{port}")
        grpc_server.start()
        
        if not is_initial_startup:
            server.perform_startup_catchup()
        

    
        # Setup graceful shutdown
        def signal_handler(signum, frame):
            print(f"[PROCESS] Server {server_id} received shutdown signal")
            server.cleanup()
            grpc_server.stop(grace=2)
            print(f"[PROCESS] Server {server_id} shutdown complete")
        
        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)
        
        print(f"[PROCESS] Server {server_id} started successfully on port {port}")
        # Keep the server running
        try:
            grpc_server.wait_for_termination()
            # while True:
            #     time.sleep(1)
        except KeyboardInterrupt:
            print(f"[PROCESS] Server {server_id} interrupted")
        finally:
            server.cleanup()
            grpc_server.stop(grace=2)
            
    except Exception as e:
        print(f"[ERROR] Server process {server_id} failed: {e}")
        raise


class PaxosCluster:
    """Manages a cluster of Paxos servers running in separate processes."""
    
    def __init__(self):
        self.processes: Dict[str, multiprocessing.Process] = {}
        self.grpc_stubs: Dict[str, paxos_pb2_grpc.PaxosServiceStub] = {}
        self.grpc_channels: Dict[str, grpc.Channel] = {}
        self.lock = threading.Lock()
        
        # Register cleanup on exit
        atexit.register(self.cleanup)

    def start_server(self, server_id: str, is_initial_startup: bool) -> bool:
        with self.lock:
            if server_id in self.processes and self.processes[server_id].is_alive():
                print(f"[WARN] Server {server_id} already running")
                return False
        
        try:
            port = Config.SERVER_PORTS[server_id]
            
            # Create and start server process
            process = multiprocessing.Process(
                target=_run_server_process,
                args=(server_id, port, is_initial_startup),
                name=f"PaxosServer-{server_id}"
            )
            process.daemon = False  # Don't make it a daemon so we can control shutdown
            process.start()
            
            # Wait a moment for the server to start
            time.sleep(1)
            
            # Check if process started successfully
            if not process.is_alive():
                print(f"[ERROR] Server {server_id} process failed to start")
                return False
            
            # Create gRPC connection to the server
            address = f"localhost:{port}"
            channel = grpc.insecure_channel(address)
            stub = paxos_pb2_grpc.PaxosServiceStub(channel)
            
            # Test the connection with a simple call (retry a few times)
            connection_successful = False
            for attempt in range(5):
                try:
                    # Try a simple balance query to test connection
                    request = paxos_pb2.BalanceRequest(client_id='A')
                    response = stub.GetBalance(request, timeout=1.0)
                    connection_successful = True
                    break
                except Exception as e:
                    if attempt < 4:  # Don't print error on last attempt
                        time.sleep(0.5)
                    else:
                        print(f"[WARN] Could not establish gRPC connection to {server_id}: {e}")
            
            with self.lock:
                self.processes[server_id] = process
                if connection_successful:
                    self.grpc_channels[server_id] = channel
                    self.grpc_stubs[server_id] = stub
            
            print(f"[INFO] Started server {server_id} in process {process.pid} on port {port}")
            return True
            
        except Exception as e:
            print(f"[ERROR] Failed to start server {server_id}: {e}")
            return False
    
    def stop_server(self, server_id: str) -> bool:
        with self.lock:
            if server_id not in self.processes:
                print(f"[WARN] Server {server_id} not running")
                return False
        
        try:
            process = self.processes[server_id]
            if server_id in self.grpc_channels:
                self.grpc_channels[server_id].close()
                del self.grpc_channels[server_id]
                del self.grpc_stubs[server_id]
            
            if process.is_alive():
                print(f"[INFO] Stopping server {server_id} process {process.pid}")
                process.terminate()
                process.join(timeout=5)
                
                # Force killING if still alive
                if process.is_alive():
                    print(f"[WARN] Force killing server {server_id} process {process.pid}")
                    process.kill()
                    process.join(timeout=2)
            
            with self.lock:
                del self.processes[server_id]
            
            print(f"[INFO] Stopped server {server_id}")
            return True
            
        except Exception as e:
            print(f"[ERROR] Failed to stop server {server_id}: {e}")
            return False
    
    def start_all_servers(self):
        for server_id in Config.SERVER_IDS:
            self.start_server(server_id, is_initial_startup=True)
        print("[INFO] Waiting for servers to initialize...")
        time.sleep(2)
    
    def stop_all_servers(self):
        for server_id in list(self.processes.keys()):
            self.stop_server(server_id)
    
    def is_server_running(self, server_id: str) -> bool:
        if server_id not in self.processes:
            return False
        return self.processes[server_id].is_alive()
    
    def get_server_stub(self, server_id: str) -> Optional[paxos_pb2_grpc.PaxosServiceStub]:
        with self.lock:
            if server_id in self.grpc_stubs:
                return self.grpc_stubs.get(server_id)

        # If no stub exists, try to connect. This is outside the initial lock to avoid blocking.
        print(f"[INFO] No active connection to {server_id}. Attempting to connect...")
        
        port = Config.SERVER_PORTS.get(server_id)
        if not port:
            print(f"[ERROR] Port for server {server_id} not found in config.")
            return None
        address = f'localhost:{port}'
        
        # Retry loop to give the external server time to start up.
        max_retries = 5
        retry_delay_seconds = 2.0
        for attempt in range(max_retries):
            try:
                channel = grpc.insecure_channel(address)
                stub = paxos_pb2_grpc.PaxosServiceStub(channel)
                # Use a simple, low-cost call like GetBalance to confirm the server is responsive.
                stub.GetBalance(paxos_pb2.BalanceRequest(client_id=Config.CLIENT_IDS[Config.SERVER_IDS.index(server_id.upper())]), timeout=retry_delay_seconds)

                # If the call succeeds, the server is ready.
                print(f"[INFO] Successfully connected to external server {server_id} on attempt {attempt + 1}.")
                
                # Lock again to safely update the shared dictionaries.
                with self.lock:
                    # It's possible another thread connected while we were retrying.
                    if server_id in self.grpc_stubs:
                        channel.close()  # Close the redundant channel.
                        return self.grpc_stubs[server_id]
                    
                    self.grpc_channels[server_id] = channel
                    self.grpc_stubs[server_id] = stub
                return stub
            except grpc.RpcError as e:
                if e.code() == grpc.StatusCode.UNAVAILABLE or e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                    print(f"[INFO] Connection attempt {attempt + 1}/{max_retries} to {server_id} failed. Server not ready. Retrying...")
                    time.sleep(retry_delay_seconds)  # Wait before next attempt
                else:
                    print(f"[ERROR] An unexpected gRPC error occurred while connecting to {server_id}: {e}")
                    return None
            except Exception as e:
                print(f"[ERROR] An unexpected error occurred while connecting to {server_id}: {e}")
                return None

        print(f"[ERROR] All connection attempts to {server_id} failed. Server is not reachable.")
        return None

    
    def get_server_stub1(self, server_id: str) -> Optional[paxos_pb2_grpc.PaxosServiceStub]:
        return self.grpc_stubs.get(server_id)
    
    def submit_transaction_to_server(self, server_id: str, sender: str, receiver: str, amount: float) -> bool:
        stub = self.get_server_stub(server_id)
        if not stub:
            print(f"[ERROR] Server {server_id} not running or not reachable")
            return False
        
        try:
            # Create transaction
            transaction = Transaction(sender, receiver, amount, server_id)
            # Submit via gRPC
            request = paxos_pb2.TransactionRequest(transaction=transaction.to_protobuf())
            response = stub.SubmitTransaction(request, timeout=90.0)
            
            if not response.success:
                print(f"[ERROR] Transaction failed: {response.error_message}")
            elif response.consensus_triggered:
                print(f"[INFO] Transaction triggered consensus")
            
            return response.success
            
        except Exception as e:
            print(f"[ERROR] Failed to submit transaction to {server_id}: {e}")
            return False
    
    def get_balance_from_server(self, server_id: str, client_id: str) -> Optional[float]:
        stub = self.get_server_stub(server_id)
        
        if not stub:
            print(f"[ERROR] Unable to get stub for server {server_id}")
            return None
        
        try:
            request = paxos_pb2.BalanceRequest(client_id=client_id)
            response = stub.GetBalance(request, timeout=5.0)
            
            if response.success:
                return response.balance
            else:
                print(f"[ERROR] Balance query failed: {response.error_message}")
                return None
                
        except Exception as e:
            print(f"[ERROR] Failed to get balance from {server_id}: {e}")
            return None
    
    def get_balance_without_consensus_from_all_servers(self, client_id: str) -> float:
        balances = []
        for server_id in Config.SERVER_IDS:
            if self.is_server_running(server_id):
                balance = self.get_balance_from_server(server_id, client_id)
                if balance is not None:
                    balances.append(balance)
        if balances:
            return sum(balances)
        return -99.99

    def get_cluster_status(self) -> dict:
        running_servers = 0
        total_servers = len(Config.SERVER_IDS)
        
        server_statuses = {}
        for server_id in Config.SERVER_IDS:
            if self.is_server_running(server_id):
                running_servers += 1
                server_statuses[server_id] = {
                    'status': 'RUNNING',
                    'process_id': self.processes[server_id].pid,
                    'has_grpc_connection': server_id in self.grpc_stubs
                }
            else:
                server_statuses[server_id] = {
                    'status': 'STOPPED',
                    'process_id': None,
                    'has_grpc_connection': False
                }
        
        return {
            'running_servers': running_servers,
            'total_servers': total_servers,
            'has_quorum': running_servers >= Config.QUORUM_SIZE,
            'servers': server_statuses
        }
    
    def get_performance_summary(self) -> dict:
        """
        Get performance summary for all servers via gRPC.
        
        Returns:
            Dictionary with performance metrics
        """
        # Note: Since servers are in separate processes, we can't directly access
        # their performance stats. This would require adding a gRPC method for
        # performance metrics. For now, return basic info.
        
        running_servers = sum(1 for server_id in Config.SERVER_IDS if self.is_server_running(server_id))
        
        return {
            'running_servers': running_servers,
            'note': 'Detailed performance metrics require gRPC performance endpoint'
        }
    
    def simulate_failure(self, server_id: str) -> bool:
        return self.stop_server(server_id)
    
    def recover_server(self, server_id: str) -> bool:
        return self.start_server(server_id, is_initial_startup=False)


    def ping_all_servers(self) -> Dict[str, bool]:
        connectivity = {}
        for server_id in Config.SERVER_IDS:
            if self.is_server_running(server_id):
                # Try to get balance as a connectivity test
                balance = self.get_balance_from_server(server_id, 'A')
                connectivity[server_id] = balance is not None
            else:
                connectivity[server_id] = False
        
        return connectivity
    
    def cleanup(self):
        print("[INFO] Cleaning up cluster...")
        self.stop_all_servers()
        
        # Close any remaining gRPC channels
        for channel in self.grpc_channels.values():
            try:
                channel.close()
            except Exception:
                pass
        
        self.grpc_channels.clear()
        self.grpc_stubs.clear()
        
        print("[INFO] Cluster cleanup completed")