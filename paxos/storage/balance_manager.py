import json
import os
import threading
from pathlib import Path
from typing import Dict
from ..core import Config, Block


class BalanceManager:
    
    def __init__(self, server_id: str):
        self.server_id = server_id
        self.balance_file = os.path.join(Config.DB_DIR, f"{server_id}_balances.json")
        self.lock = threading.Lock()
        self._ensure_balance_directory()
        self._initialize_balances()
    
    def _ensure_balance_directory(self):
        Path(Config.DB_DIR).mkdir(exist_ok=True)
    
    def _initialize_balances(self):
        with self.lock:
            if not os.path.exists(self.balance_file):
                # Initialize with default balances
                initial_balances = {}
                for client_id in Config.CLIENT_IDS:
                    client_id_correspond_server = Config.CLIENT_TO_SERVER_MAP.get(client_id)
                    if client_id_correspond_server == self.server_id:
                        initial_balances[client_id] = Config.INITIAL_BALANCE
                    else:
                        initial_balances[client_id] = 0.0
                self._write_balances(initial_balances)
                print(f"[BALANCE] {self.server_id} initialized balances file with defaults")

    
    def _read_balances(self) -> Dict[str, float]:
        try:
            with open(self.balance_file, 'r') as f:
                return json.load(f)
        except (FileNotFoundError, json.JSONDecodeError, Exception):
            return {}
    
    def _write_balances(self, balances: Dict[str, float]):
        try:
            with open(self.balance_file, 'w') as f:
                json.dump(balances, f, indent=2)
        except Exception as e:
            raise Exception(f"Failed to write balances: {e}")
    
    def get_balance(self, client_id: str) -> float:
        with self.lock:
            balances = self._read_balances()
            return balances.get(client_id, -100)
    
    def has_sufficient_balance(self, client_id: str, amount: float) -> bool:
        return self.get_balance(client_id) >= amount
    
    def update_balance_for_transaction(self, sender: str, receiver: str, amount: float) -> bool:
        print(f"[BALANCE] {self.server_id} updating balances for transaction: {sender} -> {receiver} : ${amount:.2f}")
        with self.lock:
            balances = self._read_balances()
            
            sender_balance = balances.get(sender)
            if sender_balance < amount:
                return False
            
            # Update balances
            balances[sender] = sender_balance - amount
            balances[receiver] = balances.get(receiver, 0.0) + amount
            
            self._write_balances(balances)
            print(f"[BALANCE] {self.server_id} updated balances: {sender} -${amount:.2f}, {receiver} +${amount:.2f}")
            return True
    
    def apply_block_changes(self, block: Block):
        with self.lock:
            balances = self._read_balances()
            
            # Calculate total changes from the block excluding current server logs
            changes = {}
            for tx in block.transactions:
                if tx.server_id != self.server_id and Config.CLIENT_TO_SERVER_MAP.get(tx.receiver) == self.server_id:
                    changes[tx.receiver] = changes.get(tx.receiver, 0.0) + tx.amount

                elif tx.server_id == self.server_id:
                    changes[tx.receiver] = changes.get(tx.receiver, 0.0) - tx.amount

            # Apply changes
            for client_id, change in changes.items():
                current_balance = balances.get(client_id)
                balances[client_id] = current_balance + change
            
            self._write_balances(balances)
            

    def get_all_balances(self) -> Dict[str, float]:
        with self.lock:
            return self._read_balances().copy()
    
