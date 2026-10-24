#!/usr/bin/env python3
import argparse
import sys
import os
import shutil
# Add the paxos package to Python path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from paxos.cli import PaxosCLI
from paxos.scripts.create_sample_data import create_sample_test_data

# delete logs and db directory when restarting
if os.path.exists('logs'):
    shutil.rmtree('logs')
if os.path.exists('db'):
    shutil.rmtree('db')

def main():
    parser = argparse.ArgumentParser(
        description='Paxos Consensus System - Production-ready distributed consensus',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                          # Start interactive CLI
  %(prog)s --auto-start             # Start CLI with all servers running
  %(prog)s --test                   # Run integration tests
  %(prog)s --test --performance     # Run performance tests
  %(prog)s --sample                 # Create sample test data
  %(prog)s --help                   # Show this help message

For more information, see the README.md file.
        """
    )
    
    # Mode selection
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        '--sample', 
        action='store_true',
        help='Create sample test data file and exit'
    )
    
    # CLI options
    parser.add_argument(
        '--auto-start', 
        action='store_true',
        help='Automatically start all servers when launching CLI'
    )
    
    # Test options
    parser.add_argument(
        '--performance', 
        action='store_true',
        help='Run performance tests (use with --test)'
    )
    
    # System options
    parser.add_argument(
        '--verbose', '-v',
        action='store_true',
        help='Enable verbose output'
    )
    parser.add_argument(
        '--version',
        action='version',
        version='Paxos Consensus System v1.0.0'
    )
    
    args = parser.parse_args()
    
    # Handle different modes
    try:
        if args.sample:
            return handle_sample_mode(args)
        else:
            return handle_cli_mode(args)
    except KeyboardInterrupt:
        print("\n[INFO] Operation cancelled by user")
        return 0
    except Exception as e:
        print(f"[ERROR] Unexpected error: {e}")
        if args.verbose:
            import traceback
            traceback.print_exc()
        return 1


def handle_sample_mode(args):
    print("Creating sample test data...")
    try:
        create_sample_test_data()
        print("✓ Sample test data created successfully")
        return 0
    except Exception as e:
        print(f"✗ Failed to create sample data: {e}")
        return 1


def handle_cli_mode(args):
    """Handle CLI mode."""
    print("Starting Paxos Consensus System")
    print("=" * 50)
    
    if args.verbose:
        print("[INFO] Verbose mode enabled")
        print(f"[INFO] Python path: {sys.path[0]}")
        print(f"[INFO] Working directory: {os.getcwd()}")
    
    try:
        cli = PaxosCLI()
        
        if args.auto_start:
            cli.auto_start_servers()
        
        cli.start_interactive_mode()
        return 0
        
    except KeyboardInterrupt:
        print("\n[INFO] Shutting down gracefully...")
        return 0
    except Exception as e:
        print(f"[ERROR] CLI failed: {e}")
        if args.verbose:
            import traceback
            traceback.print_exc()
        return 1


def show_system_info():
    import platform
    from paxos.core import Config
    
    print("System Information:")
    print(f"  Platform: {platform.platform()}")
    print(f"  Python: {platform.python_version()}")
    print(f"  Architecture: {platform.architecture()[0]}")
    print(f"  Processor: {platform.processor()}")
    print()
    print("Paxos Configuration:")
    print(f"  Server IDs: {Config.SERVER_IDS}")
    print(f"  Client IDs: {Config.CLIENT_IDS}")
    print(f"  Quorum Size: {Config.QUORUM_SIZE}")
    print(f"  Initial Balance: ${Config.INITIAL_BALANCE}")
    print(f"  ACK Timeout: {Config.ACK_WAIT_TIMEOUT_MS}ms")


if __name__ == '__main__':
    # Show system info in verbose mode
    if '--verbose' in sys.argv or '-v' in sys.argv:
        show_system_info()
        print()
    
    sys.exit(main())
