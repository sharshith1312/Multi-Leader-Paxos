"""
Management module for Paxos cluster orchestration.

This module provides cluster management functionality for starting,
stopping, and monitoring Paxos servers.
"""

from .cluster import PaxosCluster

__all__ = [
    'PaxosCluster'
]
