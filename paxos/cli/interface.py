from typing import List

from ..management import PaxosCluster
from .commands import PaxosCommands


class PaxosCLI:
    """Command-Line Interface for Paxos system."""
    
    def __init__(self):
        self.cluster = PaxosCluster()
        self.commands = PaxosCommands(self.cluster)
    
    def start_interactive_mode(self):
        """Start interactive command-line mode."""
        print("=== Paxos Consensus System ===")
        print("Type 'help' for available commands")
        
        while True:
            try:
                command = input("\npaxos> ").strip()
                if not command:
                    continue
                
                if command.lower() in ['exit', 'quit']:
                    break
                
                self.execute_command(command)
                
            except KeyboardInterrupt:
                print("\nExiting...")
                break
            except Exception as e:
                print(f"[ERROR] Command failed: {e}")
        
        self.cleanup()
    
    def execute_command(self, command: str):
        """Execute a CLI command."""
        parts = command.split()
        if not parts:
            return
        
        cmd = parts[0].lower()
        args = parts[1:]
        
        try:
            if cmd == 'help':
                self.show_help()
            elif cmd == 'start':
                self.commands.start_servers(args if args else None)
            elif cmd == 'start_terminals' or cmd == 'terminals':
                self.commands.start_servers_in_terminals(args if args else None)
            elif cmd == 'stop':
                self.commands.stop_servers(args if args else None)
            elif cmd == 'submit':
                self._handle_submit_command(args)
            elif cmd == 'balance':
                self._handle_balance_command(args)
            elif cmd == 'balance_no_consensus':
                self._handle_balance_command_no_consensus(args)
            elif cmd == 'printlog':
                self._handle_printlog_command(args)
            elif cmd == 'printdb':
                self._handle_printdb_command(args)
            elif cmd == 'performance':
                self.commands.show_performance()
            elif cmd == 'status':
                self.commands.show_status()
            elif cmd == 'crash':
                self._handle_crash_command(args)
            elif cmd == 'recover':
                self._handle_recover_command(args)
            elif cmd == 'loadtest':
                self._handle_loadtest_command(args)
            elif cmd == 'nextset':
                self.commands.process_next_set()
            else:
                print(f"Unknown command: {cmd}. Type 'help' for available commands.")
        except Exception as e:
            print(f"[ERROR] Command execution failed: {e}")

    def _handle_balance_command(self, args: List[str]):
        if len(args) == 0:
            print("Usage: balance client_id")
            return

        client_id = args[0]
        self.commands.print_balance(client_id)

    def _handle_printlog_command(self, args: List[str]):
        if len(args) == 0:
            print("Usage: printlog server_id")
            return
        
        server_id = args[0]
        self.commands.print_logs(server_id)

    def _handle_printdb_command(self, args: List[str]):
        if len(args) == 0:
            print("Usage: printdb server_id")
            return
        
        server_id = args[0]
        self.commands.print_databases(server_id)

    def _handle_balance_command_no_consensus(self, args: List[str]):
        if len(args) == 0:
            print("Usage: balance_no_consensus client_id ")
            return

        client_id = args[0]
        self.commands.print_balance_of_client_without_consensus(client_id)

    def show_help(self):
        """Show available commands."""
        help_text = """
Available Commands:
  start [server_id...]      - Start all servers or specific servers (S1-S5)
  terminals [server_id...]  - Start servers in separate terminal windows
  stop [server_id...]       - Stop all servers or specific servers
  submit server sender receiver amount - Submit transaction
  balance client_id         - Show balance for specific client
  balance_no_consensus client_id - Show balance for specific client without consensus
  printlog server_id        - Show local log from specific server
  printdb server_id         - Show committed blocks from specific server
  performance               - Show performance statistics
  status                    - Show cluster status
  crash server_id           - Simulate server crash
  recover server_id         - Recover crashed server
  loadtest filename.csv     - Load test data from CSV file
  nextset                   - Process next set of test transactions
  help                      - Show this help message
  exit/quit                 - Exit the program

Examples:
  start                     - Start all servers
  start S1 S2               - Start servers S1 and S2
  terminals                 - Start all servers in separate terminals
  terminals S1 S3           - Start S1 and S3 in separate terminals
  submit S1 A B 100         - Submit $100 transaction from A to B via S1
  balance A                 - Show balance for client A
  balance_no_consensus A    - Show balance for client A without consensus
  printlog S1               - Show local log from S1
  printdb S1                - Show committed blocks from S1
  crash S2                  - Simulate crash of S2
  recover S2                - Recover S2 after crash
  loadtest sample_test.csv  - Load test transactions
  nextset                   - Process next 5 test transactions
        """
        print(help_text)
    
    def _handle_submit_command(self, args: List[str]):
        if len(args) < 4:
            print("Usage: submit server_id sender receiver amount")
            return
        
        try:
            server_id = args[0]
            sender = args[1]
            receiver = args[2]
            amount = float(args[3])
            
            self.commands.submit_transaction(server_id, sender, receiver, amount)
            
        except ValueError:
            print("Invalid amount. Must be a number.")
        except Exception as e:
            print(f"Transaction failed: {e}")
    
    def _handle_crash_command(self, args: List[str]):
        if len(args) == 0:
            print("Usage: crash server_id")
            return
        
        server_id = args[0]
        self.commands.crash_server(server_id)
    
    def _handle_recover_command(self, args: List[str]):
        if len(args) == 0:
            print("Usage: recover server_id")
            return
        
        server_id = args[0]
        self.commands.recover_server(server_id)
    
    def _handle_loadtest_command(self, args: List[str]):
        if len(args) == 0:
            print("Usage: loadtest filename.csv")
            return
        
        filename = args[0]
        self.commands.load_test_data(filename)
    
    def cleanup(self):
        self.cluster.cleanup()
        print("CLI cleanup completed")
    
    def auto_start_servers(self):
        print("Starting all servers...")
        self.commands.start_servers()
