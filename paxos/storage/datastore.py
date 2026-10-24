import json
import sqlite3
import threading
import os
from pathlib import Path
from typing import List, Dict, Optional

from ..core import Block, BallotNumber, Transaction, Config
from ..core.exceptions import StorageException


class Datastore:
    
    def __init__(self, server_id: str):
        self.server_id = server_id
        self.db_file = os.path.join(Config.DB_DIR, f"{server_id}.db")
        self.lock = threading.Lock()
        self._ensure_db_directory()
        self._initialize_db()
    
    def _ensure_db_directory(self):
        Path(Config.DB_DIR).mkdir(exist_ok=True)
    
    def _initialize_db(self):
        with self.lock:
            try:
                conn = sqlite3.connect(self.db_file)
                try:
                    conn.execute('''
                        CREATE TABLE IF NOT EXISTS blocks (
                            block_id INTEGER PRIMARY KEY,
                            ballot TEXT NOT NULL,
                            transactions TEXT NOT NULL,
                            timestamp INTEGER DEFAULT (strftime('%s', 'now'))
                        )
                    ''')
                    conn.commit()
                finally:
                    conn.close()
            except Exception as e:
                raise StorageException(f"Failed to initialize database: {e}")
    
    def add_block(self, block: Block) -> bool:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                # Check if block already exists
                cursor = conn.execute(
                    "SELECT COUNT(*) FROM blocks WHERE block_id = ?",
                    (block.block_id,)
                )
                if cursor.fetchone()[0] > 0:
                    return False  # Block already exists

                current_last_block_id = self.get_last_block_id()
                expected_next_block_id = current_last_block_id + 1
                
                if block.block_id != expected_next_block_id:
                    print(
                        f"[DATASTORE ERROR] Block sequence violation: expected {expected_next_block_id}, got {block.block_id}. "
                    )
                
                if current_last_block_id > 0:
                    last_block = self.get_block(current_last_block_id)
                    if last_block and block.ballot_number <= last_block.ballot_number:
                        print(
                            f"[DATASTORE ERROR] Ballot regression: new block {block.ballot_number} <= last block {last_block.ballot_number}"
                        )
                
                ballot_str = f"{block.ballot_number.round_id},{block.ballot_number.proposer_id}"
                transactions_json = json.dumps([tx.to_dict() for tx in block.transactions])
                
                conn.execute(
                    "INSERT INTO blocks (block_id, ballot, transactions) VALUES (?, ?, ?)",
                    (block.block_id, ballot_str, transactions_json)
                )
                conn.commit()
                
                print(f"[DATASTORE] {block.block_id} added successfully (ballot: {block.ballot_number})")
                return True
                
            except Exception as e:
                raise StorageException(f"Failed to add block to datastore: {e}")
            finally:
                conn.close()

    def has_gaps(self) -> bool:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                cursor = conn.execute("SELECT block_id FROM blocks ORDER BY block_id")
                block_ids = [row[0] for row in cursor.fetchall()]
                
                if not block_ids:
                    return False
                
                # Check for sequential consistency
                expected_ids = list(range(1, len(block_ids) + 1))
                return block_ids != expected_ids
                
            finally:
                conn.close()
    
    def get_block(self, block_id: int) -> Optional[Block]:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                cursor = conn.execute(
                    "SELECT block_id, ballot, transactions FROM blocks WHERE block_id = ?",
                    (block_id,)
                )
                row = cursor.fetchone()
                if not row:
                    return None
                
                return self._row_to_block(row)
                
            except Exception as e:
                raise StorageException(f"Failed to get block from datastore: {e}")
            finally:
                conn.close()
    
    def get_all_blocks(self) -> List[Block]:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                cursor = conn.execute(
                    "SELECT block_id, ballot, transactions FROM blocks ORDER BY block_id"
                )
                blocks = []
                for row in cursor:
                    blocks.append(self._row_to_block(row))
                return blocks
                
            except Exception as e:
                raise StorageException(f"Failed to get blocks from datastore: {e}")
            finally:
                conn.close()
    
    def get_last_block_id(self) -> int:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                cursor = conn.execute("SELECT MAX(block_id) FROM blocks")
                result = cursor.fetchone()[0]
                return result if result is not None else 0
                
            except Exception as e:
                raise StorageException(f"Failed to get last block ID: {e}")
            finally:
                conn.close()
    
    def get_blocks_after(self, block_id: int) -> List[Block]:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                cursor = conn.execute(
                    "SELECT block_id, ballot, transactions FROM blocks WHERE block_id > ? ORDER BY block_id",
                    (block_id,)
                )
                blocks = []
                for row in cursor:
                    blocks.append(self._row_to_block(row))
                return blocks
                
            except Exception as e:
                raise StorageException(f"Failed to get blocks after {block_id}: {e}")
            finally:
                conn.close()
    
    def get_block_count(self) -> int:
        with self.lock:
            conn = sqlite3.connect(self.db_file)
            try:
                cursor = conn.execute("SELECT COUNT(*) FROM blocks")
                return cursor.fetchone()[0]
            except Exception as e:
                raise StorageException(f"Failed to get block count: {e}")
            finally:
                conn.close()
    
    def _row_to_block(self, row: tuple) -> Block:
        try:
            block_id, ballot_str, transactions_json = row
            round_id, proposer_id = map(int, ballot_str.split(','))
            ballot_number = BallotNumber(round_id, proposer_id)
            
            transactions_data = json.loads(transactions_json)
            transactions = [Transaction.from_dict(tx_data) for tx_data in transactions_data]
            
            return Block(block_id, ballot_number, transactions)
            
        except Exception as e:
            raise StorageException(f"Failed to parse block data: {e}")
    
    def has_block(self, block_id: int) -> bool:
        return self.get_block(block_id) is not None
