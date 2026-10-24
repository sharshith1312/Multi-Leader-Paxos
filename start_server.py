#!/usr/bin/env python3
"""
Individual server startup script for terminal execution.
"""

import sys
import os
import argparse

# Add the paxos package to Python path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from paxos.management.cluster import _run_server_process
from paxos.core import Config


def main():
    parser = argparse.ArgumentParser(description='Start a single Paxos server')
    parser.add_argument('server_id', choices=Config.SERVER_IDS, 
                       help='Server ID to start (S1, S2, S3, S4, S5)')
    
    args = parser.parse_args()
    
    # Get port for this server
    port = Config.SERVER_PORTS[args.server_id]
    
    print(f"🚀 Starting Paxos Server {args.server_id} on port {port}")
    print(f"Press Ctrl+C to stop the server")
    print("-" * 50)
    
    try:
        _run_server_process(args.server_id, port, is_initial_startup=True)
    except KeyboardInterrupt:
        print(f"\n✅ Server {args.server_id} stopped gracefully")
    except Exception as e:
        print(f"❌ Server {args.server_id} failed: {e}")


if __name__ == "__main__":
    main()
