from dataclasses import dataclass
from typing import Optional

from ..core import BallotNumber, Block


@dataclass
class PaxosState:
    
    def __init__(self):
        self.accept_num: Optional[BallotNumber] = None
        self.accept_val: Optional[Block] = None
        self.current_ballot: Optional[BallotNumber] = None
        self.is_proposer: bool = False
    
    def reset(self):
        self.accept_num = None
        self.accept_val = None
        self.current_ballot = None
        self.is_proposer = False
    
    def set_proposer(self, ballot: BallotNumber):
        self.is_proposer = True
        self.current_ballot = ballot
    
    def clear_proposer(self):
        self.is_proposer = False
        self.current_ballot = None
    
    def update_accept_state(self, ballot: BallotNumber, value: Optional[Block] = None):
        self.accept_num = ballot
        if value is not None:
            self.accept_val = value
    
    def can_accept_ballot(self, ballot: BallotNumber) -> bool:
        return self.accept_num is None or ballot >= self.accept_num
    
    def should_reject_ballot(self, ballot: BallotNumber) -> bool:
        return not self.can_accept_ballot(ballot)
    
    def has_accept_val(self) -> bool:
        return self.accept_val is not None
    
    def reset_accept_state(self):
        self.accept_num = None
        self.accept_val = None
        print(f"Reset AcceptNum and AcceptVal after commit")

    def reset_accept_state_if_committed(self, datastore, server_id=None):
        server_id = server_id or "Unknown"
        if self.has_accept_val():
            accept_val = self.accept_val
            # Check if the acceptVal block is now committed
            if datastore.has_block(accept_val.block_id):
                print(f"[LEADER] {server_id} resetting acceptNum/acceptVal - block {accept_val.block_id} now committed")
                self.reset_accept_state()
    
    def get_state_summary(self) -> dict:
        return {
            'accept_num': str(self.accept_num) if self.accept_num else None,
            'has_accept_val': self.has_accept_val(),
            'current_ballot': str(self.current_ballot) if self.current_ballot else None,
            'is_proposer': self.is_proposer
        }
