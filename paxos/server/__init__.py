"""
Server module for Paxos consensus system.

This module contains the main server implementation that coordinates
all other components to provide a complete Paxos consensus service.
"""

from .paxos_server import PaxosServer

__all__ = [
    'PaxosServer'
]
