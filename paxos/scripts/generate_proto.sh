#!/bin/bash
"""
Script to generate Python protobuf files from .proto definitions.
"""

set -e  # Exit on any error

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
PROTO_DIR="$PROJECT_ROOT/paxos/proto"

echo "Generating protobuf files..."
echo "Project root: $PROJECT_ROOT"
echo "Proto directory: $PROTO_DIR"

# Check if protoc is installed
if ! command -v python3 -m grpc_tools.protoc &> /dev/null; then
    echo "Error: grpc_tools not found. Please install with:"
    echo "  pip install grpcio-tools"
    exit 1
fi

# Change to project root directory
cd "$PROJECT_ROOT"

# Generate Python files from proto
echo "Running protoc..."
python3 -m grpc_tools.protoc \
    --proto_path=paxos/proto \
    --python_out=paxos/proto \
    --grpc_python_out=paxos/proto \
    paxos/proto/paxos.proto

echo "✓ Generated protobuf files:"
echo "  - paxos/proto/paxos_pb2.py"
echo "  - paxos/proto/paxos_pb2_grpc.py"

# Verify files were created
if [[ -f "$PROTO_DIR/paxos_pb2.py" && -f "$PROTO_DIR/paxos_pb2_grpc.py" ]]; then
    echo "✓ Protobuf generation successful!"
else
    echo "✗ Protobuf generation failed!"
    exit 1
fi
