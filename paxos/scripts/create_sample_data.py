"""
Script to create sample test data for the Paxos consensus system.
"""

import csv
import os
import random


def create_sample_test_data(filename: str = 'sample_test.csv'):
    """
    Create sample test data file with various transaction patterns.
    
    Args:
        filename: Name of the CSV file to create
    """
    # Basic transaction set that won't trigger consensus
    basic_transactions = [
        ['S1', 'A', 'B', '100'],
        ['S2', 'B', 'C', '150'],
        ['S3', 'C', 'D', '200'],
        ['S4', 'D', 'E', '250'],
        ['S5', 'E', 'A', '300'],
    ]
    
    # Transactions that will trigger consensus (drain A's balance)
    consensus_transactions = [
        ['S1', 'A', 'C', '400'],  # This should trigger consensus
        ['S2', 'A', 'D', '500'],  # This too
        ['S3', 'A', 'E', '600'],  # And this
    ]
    
    # Recovery transactions (move money back to A)
    recovery_transactions = [
        ['S4', 'B', 'A', '200'],
        ['S5', 'C', 'A', '150'],
        ['S1', 'D', 'A', '100'],
    ]
    
    # Random transaction set for stress testing
    random_transactions = []
    clients = ['A', 'B', 'C', 'D', 'E']
    servers = ['S1', 'S2', 'S3', 'S4', 'S5']
    
    for i in range(10):
        sender = random.choice(clients)
        receiver = random.choice([c for c in clients if c != sender])
        amount = random.uniform(10, 100)
        server = random.choice(servers)
        random_transactions.append([server, sender, receiver, f'{amount:.2f}'])
    
    # Combine all transactions
    all_transactions = (
        basic_transactions + 
        consensus_transactions + 
        recovery_transactions + 
        random_transactions
    )
    
    # Write to CSV file
    with open(filename, 'w', newline='') as f:
        writer = csv.writer(f)
        # Add header
        writer.writerow(['server_id', 'sender', 'receiver', 'amount'])
        writer.writerows(all_transactions)
    
    print(f"Created {filename} with {len(all_transactions)} test transactions:")
    print(f"  - {len(basic_transactions)} basic transactions")
    print(f"  - {len(consensus_transactions)} consensus-triggering transactions")
    print(f"  - {len(recovery_transactions)} recovery transactions")
    print(f"  - {len(random_transactions)} random stress-test transactions")


def create_stress_test_data(filename: str = 'stress_test.csv', num_transactions: int = 100):
    """
    Create stress test data with many random transactions.
    
    Args:
        filename: Name of the CSV file to create
        num_transactions: Number of transactions to generate
    """
    transactions = []
    clients = ['A', 'B', 'C', 'D', 'E']
    servers = ['S1', 'S2', 'S3', 'S4', 'S5']
    
    for i in range(num_transactions):
        sender = random.choice(clients)
        receiver = random.choice([c for c in clients if c != sender])
        # Mix of small and large amounts to occasionally trigger consensus
        if random.random() < 0.1:  # 10% chance of large transaction
            amount = random.uniform(500, 1000)
        else:
            amount = random.uniform(1, 100)
        server = random.choice(servers)
        transactions.append([server, sender, receiver, f'{amount:.2f}'])
    
    # Write to CSV file
    with open(filename, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['server_id', 'sender', 'receiver', 'amount'])
        writer.writerows(transactions)
    
    print(f"Created {filename} with {num_transactions} stress test transactions")


def create_failure_test_data(filename: str = 'failure_test.csv'):
    """
    Create test data designed to test failure scenarios.
    
    Args:
        filename: Name of the CSV file to create
    """
    transactions = []
    
    # Phase 1: Normal operations
    phase1 = [
        ['S1', 'A', 'B', '100'],
        ['S2', 'B', 'C', '50'],
        ['S3', 'C', 'D', '25'],
        ['# FAIL S4 S5'],  # Comment indicating failure simulation
        ['S1', 'A', 'E', '200'],  # Should work with 3 servers
        ['S2', 'B', 'A', '75'],
        ['# RECOVER S4 S5'],  # Comment indicating recovery
        ['S4', 'D', 'A', '100'],  # Should work with all servers
        ['S5', 'E', 'B', '150'],
    ]
    
    # Phase 2: Consensus under failure
    phase2 = [
        ['# FAIL S3'],  # Fail another server
        ['S1', 'A', 'B', '1000'],  # Large transaction to trigger consensus
        ['# RECOVER S3'],
        ['S3', 'C', 'D', '500'],
    ]
    
    transactions.extend(phase1)
    transactions.extend(phase2)
    
    # Write to CSV file (including comments for manual testing)
    with open(filename, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['server_id', 'sender', 'receiver', 'amount'])
        for row in transactions:
            if isinstance(row, list) and len(row) == 4:
                writer.writerow(row)
            # Skip comment rows for CSV, but they're useful for manual testing
    
    print(f"Created {filename} with failure scenario test data")
    print("Note: Comments (# FAIL/RECOVER) are for manual testing guidance")


if __name__ == '__main__':
    import argparse
    
    parser = argparse.ArgumentParser(description='Create test data for Paxos system')
    parser.add_argument('--stress', action='store_true', help='Create stress test data')
    parser.add_argument('--failure', action='store_true', help='Create failure test data')
    parser.add_argument('--count', type=int, default=100, help='Number of transactions for stress test')
    parser.add_argument('--output', '-o', default='sample_test.csv', help='Output filename')
    
    args = parser.parse_args()
    
    if args.stress:
        create_stress_test_data(args.output, args.count)
    elif args.failure:
        create_failure_test_data(args.output)
    else:
        create_sample_test_data(args.output)
