import csv
import subprocess
import sys
import os
import platform
from typing import List, Optional

from ..core import Config
from ..management import PaxosCluster
from ..proto import paxos_pb2
from ..core import Transaction, Block


class PaxosCommands:
    """Command implementations for the Paxos CLI."""
    
    def __init__(self, cluster: PaxosCluster):
        self.cluster = cluster
        self.test_data = []
        self.test_index = 0
    
    def start_servers(self, server_ids: Optional[List[str]] = None) -> bool:
        if server_ids is None:
            self.cluster.start_all_servers()
            return True
        else:
            success = True
            for server_id in server_ids:
                if server_id.upper() not in Config.SERVER_IDS:
                    print(f"Invalid server ID: {server_id}")
                    success = False
                    continue
                if not self.cluster.start_server(server_id.upper()):
                    success = False
            return success
    
    def stop_servers(self, server_ids: Optional[List[str]] = None) -> bool:
        if server_ids is None:
            self.cluster.stop_all_servers()
            return True
        else:
            success = True
            for server_id in server_ids:
                if server_id.upper() not in Config.SERVER_IDS:
                    print(f"Invalid server ID: {server_id}")
                    success = False
                    continue
                if not self.cluster.stop_server(server_id.upper()):
                    success = False
            return success
    
    def start_servers_in_terminals(self, server_ids: Optional[List[str]] = None) -> bool:
        if server_ids is None:
            server_ids = Config.SERVER_IDS
        else:
            # Validate server IDs
            for server_id in server_ids:
                if server_id.upper() not in Config.SERVER_IDS:
                    print(f"Invalid server ID: {server_id}")
                    return False
            server_ids = [sid.upper() for sid in server_ids]
        
        project_root = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
        startup_script = os.path.join(project_root, "start_server.py")
        
        print(f"Starting {len(server_ids)} servers in separate terminals...")
        
        success_count = 0
        for server_id in server_ids:
            try:
                if self._start_server_in_terminal(startup_script, server_id):
                    print(f"Server {server_id} terminal opened")
                    success_count += 1
                else:
                    print(f"Failed to open terminal for server {server_id}")
            except Exception as e:
                print(f"Error starting server {server_id}: {e}")
        
        if success_count > 0:
            print(f"\nSuccessfully opened {success_count}/{len(server_ids)} server terminals")
            print("Use 'Ctrl+C' in each terminal to stop individual servers")
            return True
        else:
            print("Failed to start any servers in terminals")
            return False

    def _start_server_in_terminal(self, startup_script: str, server_id: str) -> bool:
        """Start a single server in a new terminal window."""
        
        system = platform.system().lower()
        
        try:
            if system == "darwin":  # macOS
                # Use AppleScript to open Terminal.app
                cmd = [
                    "osascript", "-e", 
                    f'tell application "Terminal" to do script "cd \\"{os.path.dirname(startup_script)}\\" && python3 start_server.py {server_id}"'
                ]
                subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                
            elif system == "linux":
                # Try different terminal emulators
                terminals = ["gnome-terminal", "xfce4-terminal", "konsole", "xterm"]
                
                for terminal in terminals:
                    try:
                        if terminal == "gnome-terminal":
                            cmd = [
                                terminal, "--", "bash", "-c", 
                                f"cd '{os.path.dirname(startup_script)}' && python3 start_server.py {server_id}; exec bash"
                            ]
                        elif terminal == "xfce4-terminal":
                            cmd = [
                                terminal, "-e", 
                                f"bash -c 'cd \"{os.path.dirname(startup_script)}\" && python3 start_server.py {server_id}; exec bash'"
                            ]
                        elif terminal == "konsole":
                            cmd = [
                                terminal, "-e", "bash", "-c",
                                f"cd '{os.path.dirname(startup_script)}' && python3 start_server.py {server_id}; exec bash"
                            ]
                        else:  # xterm
                            cmd = [
                                terminal, "-e", "bash", "-c",
                                f"cd '{os.path.dirname(startup_script)}' && python3 start_server.py {server_id}; exec bash"
                            ]
                        
                        subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                        return True
                    except FileNotFoundError:
                        continue
                
                print(f"No supported terminal found on Linux")
                return False
            elif system == "windows":
                # Windows Command Prompt
                cmd = [
                    "cmd", "/c", "start", "cmd", "/k", 
                    f"cd /d \"{os.path.dirname(startup_script)}\" && python start_server.py {server_id}"
                ]
                subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            else:
                print(f"Unsupported operating system: {system}")
                return False
            
            return True
            
        except Exception as e:
            print(f"Failed to start terminal for {server_id}: {e}")
            return False
    
    def submit_transaction(self, server_id: str, sender: str, receiver: str, amount: float) -> bool:
        if server_id.upper() not in Config.SERVER_IDS:
            print(f"Invalid server ID: {server_id}")
            return False
        
        if sender.upper() not in Config.CLIENT_IDS or receiver.upper() not in Config.CLIENT_IDS:
            print(f"Invalid client IDs. Must be one of: {Config.CLIENT_IDS}")
            return False
        
        success = self.cluster.submit_transaction_to_server(
            server_id.upper(), sender.upper(), receiver.upper(), amount
        )
        
        if success:
            print(f"Transaction submitted: {sender.upper()} -> {receiver.upper()}, ${amount}")
        
        return success
    

    def print_balance(self, client_id: str) -> bool:
        """Get balance for client from specific server via RPC."""
        try:
            server_id = Config.CLIENT_TO_SERVER_MAP.get(client_id.upper())
            balance = self.cluster.get_balance_from_server(server_id.upper(), client_id)
            if balance is not None:
                print(f"=== Balance from {server_id.upper()} and Client : {client_id.upper()} is balance {balance} ===")
            else:
                print(f"=== Balance from {server_id.upper()} and Client : {client_id.upper()} is not available or unable to get due to some error ===")
               
            return True
        except Exception as e:
            print(f"[ERROR] Failed to get balance from {server_id.upper()}: {e}")
            return False

    def print_logs(self, server_id: str) -> bool:
        """Print local log from specific server via RPC."""
        if server_id.upper() not in Config.SERVER_IDS:
            print(f"Invalid server ID: {server_id}")
            return False
        
        stub = self.cluster.get_server_stub(server_id.upper())
        if not stub:
            print(f"[ERROR] Server {server_id.upper()} not running or not reachable")
            return False
        
        try:
            request = paxos_pb2.ServerInfoRequest(server_id=server_id.upper())
            response = stub.GetLocalLog(request, timeout=5.0)
            
            if response.success:
                print(f"=== Local Log from {server_id.upper()} ===")
                if not response.transactions:
                    print("Local log is empty")
                else:
                    for tx_pb in response.transactions:
                        tx = Transaction.from_protobuf(tx_pb)
                        print(f"  {tx.id}: {tx.sender} -> {tx.receiver}, ${tx.amount}")
            else:
                print(f"[ERROR] Failed to get local log: {response.error_message}")
            return response.success
        except Exception as e:
            print(f"[ERROR] Failed to get local log from {server_id.upper()}: {e}")
            return False

    def print_databases(self, server_id: str) -> bool:
        """Print datastore from specific server via RPC."""
        if server_id.upper() not in Config.SERVER_IDS:
            print(f"Invalid server ID: {server_id}")
            return False
        
        stub = self.cluster.get_server_stub(server_id.upper())
        if not stub:
            print(f"[ERROR] Server {server_id.upper()} not running or not reachable")
            return False
        
        try:
            request = paxos_pb2.ServerInfoRequest(server_id=server_id.upper())
            response = stub.GetDatastore(request, timeout=5.0)
            
            if response.success:
                print(f"=== Datastore from {server_id.upper()} ===")
                if not response.blocks:
                    print("Datastore is empty")
                else:
                    for block_pb in response.blocks:
                        block = Block.from_protobuf(block_pb)
                        print(f"  Block {block.block_id} (ballot {block.ballot_number}):")
                        for tx in block.transactions:
                            print(f"    {tx.id}: {tx.sender} -> {tx.receiver}, ${tx.amount}")
            else:
                print(f"[ERROR] Failed to get datastore: {response.error_message}")
            return response.success
        except Exception as e:
            print(f"[ERROR] Failed to get datastore from {server_id.upper()}: {e}")
            return False

    def print_balance_of_client_without_consensus(self, client_id: str) -> bool:
        balance = self.cluster.get_balance_without_consensus_from_all_servers(client_id)
        print(f"Client {client_id}: ${balance:.2f}")
        return True

    def show_performance(self) -> bool:
        perf_summary = self.cluster.get_performance_summary()
        
        print("Cluster Performance Summary:")
        print(f"  Running servers: {perf_summary['running_servers']}/{len(Config.SERVER_IDS)}")
        
        # Show server status
        status = self.cluster.get_cluster_status()
        for server_id, server_info in status['servers'].items():
            if server_info['status'] == 'RUNNING':
                print(f"  {server_id}: RUNNING (PID: {server_info['process_id']})")
            else:
                print(f"  {server_id}: STOPPED")
        
        if 'note' in perf_summary:
            print(f"\nNote: {perf_summary['note']}")
            print("For detailed metrics, performance tracking would need")
            print("to be implemented via gRPC endpoints or log analysis.")
        
        return True
    
    def show_status(self) -> bool:
        status = self.cluster.get_cluster_status()
        
        print(f"Cluster Status:")
        print(f"Running servers: {status['running_servers']}/{status['total_servers']}")
        print(f"Has quorum: {status['has_quorum']}")
        
        for server_id, server_status in status['servers'].items():
            print(f"  {server_id}: {server_status['status']}")
        
        return True
    
    def crash_server(self, server_id: str) -> bool:
        if server_id.upper() not in Config.SERVER_IDS:
            print(f"Invalid server ID: {server_id}")
            return False
        
        if self.cluster.simulate_failure(server_id.upper()):
            print(f"Server {server_id.upper()} crashed")
            return True
        return False
    
    def recover_server(self, server_id: str) -> bool:
        if server_id.upper() not in Config.SERVER_IDS:
            print(f"Invalid server ID: {server_id}")
            return False
        
        if self.cluster.recover_server(server_id.upper()):
            print(f"Server {server_id.upper()} recovered")
            return True
        return False
    
    def load_test_data(self, filename: str) -> bool:
        try:
            self.test_data = []
            with open(filename, 'r') as f:
                reader = csv.reader(f)
                header_skipped = False
                for row in reader:
                    # Skip header row
                    if not header_skipped:
                        header_skipped = True
                        continue
                    
                    if len(row) >= 4:
                        server_id, sender, receiver, amount = row[:4]
                        self.test_data.append({
                            'server_id': server_id.strip().upper(),
                            'sender': sender.strip().upper(),
                            'receiver': receiver.strip().upper(),
                            'amount': float(amount.strip())
                        })
            
            self.test_index = 0
            print(f"Loaded {len(self.test_data)} test transactions from {filename}")
            return True
            
        except FileNotFoundError:
            print(f"File not found: {filename}")
            return False
        except Exception as e:
            print(f"Failed to load test data: {e}")
            return False
    
    def process_next_set(self) -> bool:
        if not self.test_data:
            print("No test data loaded. Use 'loadtest filename.csv' first.")
            return False
        
        if self.test_index >= len(self.test_data):
            print("All test transactions processed.")
            return True
        
        # Process next batch
        batch_size = min(Config.BATCH_SIZE, len(self.test_data) - self.test_index)
        
        print(f"Processing next {batch_size} transactions...")
        success_count = 0
        
        for i in range(batch_size):
            tx = self.test_data[self.test_index + i]
            success = self.cluster.submit_transaction_to_server(
                tx['server_id'], tx['sender'], tx['receiver'], tx['amount']
            )
            if success:
                success_count += 1
                print(f"[SUCCESS] {tx['sender']} -> {tx['receiver']}: ${tx['amount']}")
            else:
                print(f"[FAILED] {tx['sender']} -> {tx['receiver']}: ${tx['amount']}")
        
        self.test_index += batch_size
        print(f"Processed {self.test_index}/{len(self.test_data)} transactions "
              f"({success_count}/{batch_size} successful)")
        
        return success_count > 0
