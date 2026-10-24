"""
Configuration constants for the Paxos consensus system.
"""

class Config:
    """Configuration constants for the Paxos system."""
    
    # Timing constants
    ACK_WAIT_TIMEOUT_MS = 300
    GRPC_TIMEOUT_SECONDS = 1.0
    
    # System constants
    INITIAL_BALANCE = 100.0  # Initial balance for each client
    QUORUM_SIZE = 3  # Majority of 5 servers
    
    # Client and server identifiers
    CLIENT_IDS = ['A', 'B', 'C', 'D', 'E']
    SERVER_IDS = ['S1', 'S2', 'S3', 'S4', 'S5']

    # Mapping of client IDs to server IDs
    CLIENT_TO_SERVER_MAP = {
        'A': 'S1',
        'B': 'S2',
        'C': 'S3',
        'D': 'S4',
        'E': 'S5'
    }

    # Network configuration
    SERVER_PORTS = {
        'S1': 50001,
        'S2': 50002,
        'S3': 50003,
        'S4': 50004,
        'S5': 50005
    }
    
    # Storage paths
    LOG_DIR = './logs'
    DB_DIR = './db'
    
    # Performance settings
    MAX_WORKERS = 10
    BATCH_SIZE = 5  # For test data processing

    # Enhanced quorum construction timeouts
    INITIAL_PREPARE_TIMEOUT = 5.0      # Max time to wait for ANY response
    QUORUM_WAIT_TIMEOUT = 5.0          # Additional time after quorum reached
    PREFER_ALL_SERVERS = True     
