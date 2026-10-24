"""
Network module for gRPC communication in Paxos consensus system.

This module handles all network communication between Paxos servers,
including gRPC service implementation and client utilities.
"""

from .grpc_service import PaxosGRPCService
from .client import PaxosGRPCClient

__all__ = [
    'PaxosGRPCService',
    'PaxosGRPCClient'
]
