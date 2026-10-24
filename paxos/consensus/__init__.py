"""
Consensus module for Modified Paxos protocol implementation.

This module contains the core consensus logic split into distinct phases:
- PREPARE phase: Ballot preparation and promise collection
- ACCEPT phase: Value proposal and acceptance 
- COMMIT phase: Final commitment and state cleanup
"""

from .paxos_state import PaxosState
from .catchup import CatchUpManager

__all__ = [
    'PaxosState',
    'CatchUpManager'
]
