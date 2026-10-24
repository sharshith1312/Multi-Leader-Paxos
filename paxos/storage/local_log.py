import json
import os
import threading
from pathlib import Path
from typing import List

from ..core import Transaction, Config, Block
from ..core.exceptions import StorageException


class LocalLog:
    
    def __init__(self, server_id: str):
        self.server_id = server_id
        self.log_file = os.path.join(Config.LOG_DIR, f"{server_id}.log")
        self.lock = threading.RLock()
        self._ensure_log_directory()
    
    def _ensure_log_directory(self):
        Path(Config.LOG_DIR).mkdir(exist_ok=True)
    
    def add_transaction(self, transaction: Transaction) -> bool:
        print(f"[INFO] {self.server_id} adding transaction {transaction.id}")
        with self.lock:
            try:
                transactions = self.get_all_transactions()
                
                # Validate sequence number uniqueness
                existing_sequences = {tx.sequence_number for tx in transactions}
                if transaction.sequence_number in existing_sequences:
                    print(f"[WARN] {self.server_id} duplicate sequence number {transaction.sequence_number}")
                    return False
                
                transactions.append(transaction)
                # Sort by sequence number for consistent ordering
                transactions.sort(key=lambda tx: tx.sequence_number)
                self._write_transactions(transactions)
                
                print(f"[LOG] {self.server_id} added transaction {transaction.id} (seq: {transaction.sequence_number})")
                return True
                
            except Exception as e:
                raise StorageException(f"Failed to add transaction: {e}")
    
    def get_all_transactions(self) -> List[Transaction]:
        # This method should not acquire the lock itself, 
        # as it's called by other methods that already hold the lock.
        try:
            if not os.path.exists(self.log_file):
                return []
            
            with open(self.log_file, 'r') as f:
                data = json.load(f)
                return [Transaction.from_dict(tx_data) for tx_data in data]
                
        except (FileNotFoundError, json.JSONDecodeError):
            return []
        except Exception as e:
            raise StorageException(f"Failed to read log: {e}")
    

    def remove_transaction(self, transaction: Transaction) -> bool:
        with self.lock:
            try:
                transactions = self.get_all_transactions()
                transactions = [tx for tx in transactions if tx.id != transaction.id]
                self._write_transactions(transactions)
                return True
            except Exception as e:
                raise StorageException(f"Failed to remove transaction: {e}")
    
    def clear_log(self) -> bool:
        with self.lock:
            try:
                self._write_transactions([])
                return True
            except Exception as e:
                raise StorageException(f"Failed to clear log: {e}")
    
    def _write_transactions(self, transactions: List[Transaction]):
        try:
            with open(self.log_file, 'w') as f:
                json.dump([tx.to_dict() for tx in transactions], f, indent=2)
        except Exception as e:
            raise StorageException(f"Failed to write transactions to log: {e}")
    

    def get_transaction_count(self) -> int:
        return len(self.get_all_transactions())
    
    def has_transaction(self, transaction_id: str) -> bool:
        transactions = self.get_all_transactions()
        return any(tx.id == transaction_id for tx in transactions)


    def remove_committed_transactions(self, committed_block: Block) -> bool:
        with self.lock:
            try:
                current_transactions = self.get_all_transactions()
                # Find sequence numbers of OUR transactions that were committed
                our_committed_sequences = {
                    tx.sequence_number for tx in committed_block.transactions 
                    if tx.server_id == self.server_id
                }
                
                print(f"[LOG] {self.server_id} removing {len(our_committed_sequences)} committed transactions")

                # Remove only our transactions that were committed
                remaining_transactions = [
                    tx for tx in current_transactions 
                    if tx.sequence_number not in our_committed_sequences
                ]
        
                self._write_transactions(remaining_transactions)
                
                print(f"[LOG] {self.server_id} log updated: {len(remaining_transactions)} transactions remaining")
                return True
                
            except Exception as e:
                raise StorageException(f"Failed to remove committed transactions: {e}")
    
