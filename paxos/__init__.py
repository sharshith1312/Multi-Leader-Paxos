"""
Paxos Consensus System

A distributed consensus system implementing Modified Paxos protocol 
in Python using gRPC for fault-tolerant banking applications.

Main Components:
- core: Data structures, configuration, and exceptions
- storage: Local logs and persistent datastore  
- consensus: Modified Paxos protocol implementation
- network: gRPC communication layer
- server: Main server coordination
- management: Cluster management utilities
- cli: Command-line interface

Example Usage:
    >>> from paxos.cli import PaxosCLI
    >>> cli = PaxosCLI()
    >>> cli.auto_start_servers()
    >>> cli.start_interactive_mode()
"""

# Core components
from .core import (
    Transaction, Block, BallotNumber, Config, StorageException
)

# Storage components
from .storage import LocalLog, Datastore

# Consensus components  
from .consensus import PaxosState
from .consensus.prepare_phase import PreparePhase
from .consensus.accept_phase import AcceptPhase
from .consensus.commit_phase import CommitPhase

# Network components
from .network import PaxosGRPCService, PaxosGRPCClient

# Server components
from .server import PaxosServer

# Management components
from .management import PaxosCluster

# CLI components
from .cli import PaxosCLI, PaxosCommands

__version__ = "1.0.0"
__author__ = "Distributed Systems Implementation"
__description__ = "Production-ready Paxos consensus system for fault-tolerant applications"

__all__ = [
    # Core
    'Transaction',
    'Block', 
    'BallotNumber',
    'Config',
    
    # Exceptions
    'StorageException',

    # Storage
    'LocalLog',
    'Datastore',
    
    # Consensus
    'PaxosState',
    'PreparePhase',
    'AcceptPhase', 
    'CommitPhase',
    
    # Network
    'PaxosGRPCService',
    'PaxosGRPCClient',
    
    # Server
    'PaxosServer',
    
    # Management
    'PaxosCluster',
    
    # CLI
    'PaxosCLI',
    'PaxosCommands'
]
