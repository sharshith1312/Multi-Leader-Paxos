# Paxos Consensus System

A Python implementation of a small distributed transaction system using a modified Paxos consensus protocol. The project runs five gRPC servers that maintain replicated transaction blocks and coordinate transfers between five clients.

This project is intended for learning, demonstrations, and local failure-recovery experiments.

## Features

- Five-server cluster: `S1` through `S5`
- Five clients: `A` through `E`
- Majority quorum of three servers
- Three-stage consensus flow:
  1. `PREPARE`
  2. `ACCEPT`
  3. `COMMIT`
- Recovery and catch-up for servers that rejoin the cluster
- gRPC communication between servers and clients
- SQLite block datastore for each server
- JSON local transaction log for each server
- JSON balance state for each server
- Interactive command-line interface
- CSV-based transaction batches
- Crash, recovery, status, balance, and datastore inspection commands

## Requirements

- Python 3.10 or newer
- `pip`
- macOS, Linux, or Windows
- A local terminal for each server when using the `terminals` command

The runtime dependencies are listed in [`requirements.txt`](requirements.txt):

- `grpcio`
- `grpcio-tools`
- `protobuf`

## Installation

From the project root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

On Windows PowerShell, activate the environment with:

```powershell
.venv\Scripts\Activate.ps1
```

## Running the system

### Interactive cluster manager

Start the interactive CLI:

```bash
python3 main.py
```

Start the CLI and automatically launch all five servers:

```bash
python3 main.py --auto-start
```

Other supported top-level options:

```text
--sample       Create sample_test.csv and exit
--verbose, -v  Print system information and detailed errors
--version      Print the application version
--help         Show command-line help
```

The servers listen on:

| Server | Port | Initial client |
|---|---:|---|
| `S1` | `50001` | `A` |
| `S2` | `50002` | `B` |
| `S3` | `50003` | `C` |
| `S4` | `50004` | `D` |
| `S5` | `50005` | `E` |

The cluster uses `localhost` for all peer connections.

### Run one server directly

To run an individual server in its own terminal:

```bash
python3 start_server.py S1
```

Replace `S1` with `S2`, `S3`, `S4`, or `S5` as needed. To run the complete cluster this way, open five terminals and start one server in each terminal.

From the interactive CLI, the following command opens server terminals using the host operating system's terminal application:

```text
terminals
```

You can also select specific servers:

```text
terminals S1 S3
```

## Important data-reset behavior

`main.py` removes the `logs/` and `db/` directories when it is imported or started. This resets local runtime state, including:

- `logs/S*.log`
- `db/S*.db`
- `db/S*_balances.json`

Do not start `main.py` if you need to preserve the current local cluster state. A server started with [`start_server.py`](start_server.py) does not perform this top-level reset and can use the existing state files.

These runtime files are ignored by Git; see [`.gitignore`](.gitignore).

## Interactive CLI commands

After starting [`main.py`](main.py), enter commands at the `paxos>` prompt.

| Command | Description |
|---|---|
| `start` | Start all servers managed by the CLI |
| `terminals [server_id...]` | Open one terminal per selected server |
| `stop [server_id...]` | Stop all or selected managed servers |
| `submit server sender receiver amount` | Submit a transaction through a server |
| `balance client_id` | Read a client's balance from its assigned server |
| `balance_no_consensus client_id` | Inspect the sum of balances reported by running servers without consensus |
| `printlog server_id` | Display a server's uncommitted local transaction log |
| `printdb server_id` | Display committed blocks stored by a server |
| `status` | Show running servers and whether the cluster has quorum |
| `performance` | Show basic running-server and process information |
| `crash server_id` | Stop a server to simulate a failure |
| `recover server_id` | Restart a failed server and perform catch-up |
| `loadtest filename.csv` | Load transactions from a CSV file |
| `nextset` | Submit the next batch of up to five loaded transactions |
| `help` | Display command help |
| `exit` / `quit` | Stop the CLI and clean up managed servers |

### Transaction example

```text
submit S1 A B 25
balance A
balance B
status
```

Each client starts with a balance of `$100.00` on its assigned server. A transaction is applied locally when the sender has sufficient funds. When the sender lacks sufficient funds, the server starts the Paxos flow to reconcile replicated state before retrying the transaction.

## CSV test data

CSV files loaded by `loadtest` must contain this header and four columns:

```csv
server_id,sender,receiver,amount
S1,A,B,25
S2,B,C,10
```

Generate the default sample data file with:

```bash
python3 main.py --sample
```

This creates `sample_test.csv` with basic transfers, transfers intended to trigger consensus, recovery transfers, and random transactions.

Additional data generators are available directly:

```bash
python3 -m paxos.scripts.create_sample_data --stress --count 100 --output stress_test.csv
python3 -m paxos.scripts.create_sample_data --failure --output failure_test.csv
```

Then, in the CLI:

```text
loadtest sample_test.csv
nextset
nextset
```

`nextset` processes at most five rows at a time, as configured by `Config.BATCH_SIZE`.


### Core components

- [`paxos/core/config.py`](paxos/core/config.py) contains server IDs, ports, client mappings, quorum size, timeouts, and storage paths.
- [`paxos/core/data_structures.py`](paxos/core/data_structures.py) defines `Transaction`, `BallotNumber`, and `Block`.
- [`paxos/server/paxos_server.py`](paxos/server/paxos_server.py) coordinates transaction submission, consensus, catch-up, and balance updates.
- [`paxos/network/grpc_service.py`](paxos/network/grpc_service.py) exposes the RPC handlers.
- [`paxos/network/client.py`](paxos/network/client.py) manages peer channels and connectivity checks.
- [`paxos/management/cluster.py`](paxos/management/cluster.py) starts and stops server processes and manages client-side stubs.
- [`paxos/cli/`](paxos/cli/) implements the interactive commands.

### Consensus flow

When a server needs to coordinate a transaction:

1. The proposer increments its round counter and creates a ballot number.
2. **Prepare:** the proposer contacts peers and collects promises, including any previously accepted value and local log information.
3. **Accept:** the proposer selects or creates a major block and asks a quorum to accept it.
4. **Commit:** the proposer commits the block locally and sends commit requests to peers.
5. Each committed block is written to the server's SQLite datastore, committed transactions are removed from the local log, and balances are updated.

The implementation performs synchronization checks during prepare, accept, and commit. A recovered server requests missing blocks from peers before continuing.

## Persistence

Each server uses the following files:

| Path | Contents |
|---|---|
| `db/S1.db` through `db/S5.db` | Committed blocks in SQLite |
| `db/S1_balances.json` through `db/S5_balances.json` | Per-server client balances |
| `logs/S1.log` through `logs/S5.log` | Pending local transactions |

The datastore enforces sequential block IDs and stores each block's ballot and serialized transactions. The local log is sorted by transaction sequence number and is cleaned up after a transaction is committed.

## Protobuf generation

The gRPC API is defined in [`paxos/proto/paxos.proto`](paxos/proto/paxos.proto). Generated Python modules are checked into [`paxos/proto/paxos_pb2.py`](paxos/proto/paxos_pb2.py) and [`paxos/proto/paxos_pb2_grpc.py`](paxos/proto/paxos_pb2_grpc.py).

If the `.proto` file changes, regenerate those modules from the project root:

```bash
./paxos/scripts/generate_proto.sh
```

The script requires `grpcio-tools` to be installed in the active Python environment.

## Configuration

The main settings are in [`paxos/core/config.py`](paxos/core/config.py):

- `SERVER_IDS`: five servers, `S1`–`S5`
- `CLIENT_IDS`: five clients, `A`–`E`
- `QUORUM_SIZE`: `3`
- `INITIAL_BALANCE`: `100.0`
- `SERVER_PORTS`: ports `50001`–`50005`
- `MAX_WORKERS`: gRPC worker threads per server
- `BATCH_SIZE`: number of CSV transactions processed by `nextset`
- `GRPC_TIMEOUT_SECONDS`: peer RPC timeout

## Troubleshooting

- **A server cannot be reached:** confirm that its port is free and that the server process is running.
- **Transactions fail with no quorum:** at least three of the five servers must be running.
- **A recovered server has stale data:** use `recover Sx`; startup catch-up requests missing committed blocks from peers.
- **The CLI cannot find a CSV file:** provide a path relative to the directory where `main.py` is launched, or use an absolute path.
- **Generated protobuf imports fail:** activate the virtual environment and rerun `./paxos/scripts/generate_proto.sh`.

## Project layout

```text
.
├── main.py                       # Interactive CLI entry point
├── start_server.py               # Standalone server entry point
├── requirements.txt              # Python dependencies
├── sample_test.csv               # Example transaction input
├── paxos/
│   ├── cli/                      # Interactive command handling
│   ├── consensus/                # Prepare, accept, commit, and catch-up logic
│   ├── core/                     # Configuration and data structures
│   ├── management/               # Multi-process cluster management
│   ├── network/                  # gRPC client and service
│   ├── proto/                    # Protobuf definition and generated modules
│   ├── scripts/                  # Test-data and protobuf-generation scripts
│   ├── server/                   # Server orchestration
│   └── storage/                  # SQLite, JSON balance, and local-log storage
├── db/                           # Generated runtime state
└── logs/                         # Generated runtime logs
```

## Validation

There is currently no automated test suite in the repository. The recommended smoke test is:

1. Install the dependencies.
2. Run `python3 main.py --auto-start`.
3. At the prompt, run `status`.
4. Submit a small transfer such as `submit S1 A B 10`.
5. Inspect the result with `balance A`, `balance B`, and `printdb S1`.
6. Run `crash S5`, submit another transaction while quorum remains, then run `recover S5` and inspect its datastore.
