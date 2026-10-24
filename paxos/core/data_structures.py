import random
import uuid
import time
from typing import List, Dict, Optional, Tuple, Any
from dataclasses import dataclass, asdict
from ..proto import paxos_pb2

@dataclass
class Transaction:
    id: str
    sender: str
    receiver: str
    amount: float
    timestamp: int
    sequence_number: int 
    server_id: str 
    
    def __init__(self, sender: str, receiver: str, amount: float, 
                 server_id: str, sequence_number: Optional[int] = None,
                 id: Optional[str] = None, timestamp: Optional[int] = None):
        self.id = id or str(uuid.uuid4())
        self.sender = sender
        self.receiver = receiver
        self.amount = amount
        self.server_id = server_id
        self.sequence_number = sequence_number or self._generate_sequence_number()
        self.timestamp = timestamp or int(time.time() * 1000)
    
    @staticmethod
    def _generate_sequence_number() -> int:
        """Generate globally unique sequence number."""
        # Use timestamp + random component for uniqueness
        return int(time.time() * 1000000) + random.randint(0, 999)
    
    def to_protobuf(self) -> paxos_pb2.Transaction:
        """Convert to protobuf with sequence number."""
        return paxos_pb2.Transaction(
            id=self.id,
            sender=self.sender,
            receiver=self.receiver,
            amount=self.amount,
            timestamp=self.timestamp,
            sequence_number=self.sequence_number,
            server_id=self.server_id
        )
    
    @classmethod
    def from_protobuf(cls, pb_tx: paxos_pb2.Transaction) -> 'Transaction':
        """Create from protobuf with sequence number."""
        return cls(
            sender=pb_tx.sender,
            receiver=pb_tx.receiver,
            amount=pb_tx.amount,
            server_id=pb_tx.server_id,
            sequence_number=pb_tx.sequence_number,
            id=pb_tx.id,
            timestamp=pb_tx.timestamp
        )
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        return asdict(self)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Transaction':
        """Create from dictionary."""
        return cls(**data)
    
    def __eq__(self, other) -> bool:
        """Check equality by transaction ID."""
        if not isinstance(other, Transaction):
            return False
        return self.id == other.id
    
    def __hash__(self) -> int:
        """Hash based on transaction ID."""
        return hash(self.id)
    
    def __str__(self) -> str:
        """String representation."""
        return f"Transaction({self.id}: {self.sender} -> {self.receiver}, ${self.amount})"


@dataclass
class BallotNumber:
    round_id: int
    proposer_id: int
    
    def __init__(self, round_id: int, proposer_id: int):
        self.round_id = round_id
        self.proposer_id = proposer_id
    
    def __lt__(self, other: 'BallotNumber') -> bool:
        if self.round_id != other.round_id:
            return self.round_id < other.round_id
        return self.proposer_id < other.proposer_id
    
    def __eq__(self, other: 'BallotNumber') -> bool:
        if not isinstance(other, BallotNumber):
            return False
        return self.round_id == other.round_id and self.proposer_id == other.proposer_id
    
    def __le__(self, other: 'BallotNumber') -> bool:
        return self < other or self == other
    
    def __gt__(self, other: 'BallotNumber') -> bool:
        return not self <= other
    
    def __ge__(self, other: 'BallotNumber') -> bool:
        return not self < other
    
    def __ne__(self, other: 'BallotNumber') -> bool:
        return not self == other
    
    def __hash__(self) -> int:
        return hash((self.round_id, self.proposer_id))
    
    def to_protobuf(self) -> paxos_pb2.BallotNumber:
        return paxos_pb2.BallotNumber(
            round_id=self.round_id,
            proposer_id=self.proposer_id
        )
    
    @classmethod
    def from_protobuf(cls, pb_ballot: paxos_pb2.BallotNumber) -> 'BallotNumber':
        return cls(pb_ballot.round_id, pb_ballot.proposer_id)
    
    def to_tuple(self) -> Tuple[int, int]:
        return (self.round_id, self.proposer_id)
    
    def __str__(self) -> str:
        return f"({self.round_id},{self.proposer_id})"


@dataclass
class Block:
    """Block containing committed transactions."""
    block_id: int
    ballot_number: BallotNumber
    transactions: List[Transaction]
    
    def __init__(self, block_id: int, ballot_number: BallotNumber, transactions: List[Transaction]):
        self.block_id = block_id
        self.ballot_number = ballot_number
        self.transactions = transactions
    
    def to_protobuf(self) -> paxos_pb2.Block:
        """Convert to protobuf message."""
        return paxos_pb2.Block(
            block_id=self.block_id,
            ballot_number=self.ballot_number.to_protobuf(),
            transactions=[tx.to_protobuf() for tx in self.transactions]
        )
    
    @classmethod
    def from_protobuf(cls, pb_block: paxos_pb2.Block) -> 'Block':
        """Create from protobuf message."""
        return cls(
            block_id=pb_block.block_id,
            ballot_number=BallotNumber.from_protobuf(pb_block.ballot_number),
            transactions=[Transaction.from_protobuf(tx) for tx in pb_block.transactions]
        )
    
    def get_transaction_ids(self) -> List[str]:
        return [tx.id for tx in self.transactions]
    
    def __eq__(self, other) -> bool:
        if not isinstance(other, Block):
            return False
        return self.block_id == other.block_id
    
    def __hash__(self) -> int:
        return hash(self.block_id)
    
    def __str__(self) -> str:
        return f"Block({self.block_id}, ballot={self.ballot_number}, {len(self.transactions)} txns)"
