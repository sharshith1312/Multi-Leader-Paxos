"""
Command-line interface module for Paxos consensus system.

This module provides an interactive CLI for managing and testing
the Paxos consensus system.
"""

from .interface import PaxosCLI
from .commands import PaxosCommands

__all__ = [
    'PaxosCLI',
    'PaxosCommands'
]
