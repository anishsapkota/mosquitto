#!/bin/bash
#
# Run Mosquitto Cluster Tests
#
# Usage:
#   ./run_tests.sh          # Build, start cluster, run tests
#   ./run_tests.sh --no-build   # Skip build, just start and test
#   ./run_tests.sh --down       # Stop the cluster
#

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Parse arguments
NO_BUILD=false
DOWN_ONLY=false

for arg in "$@"; do
    case $arg in
        --no-build)
            NO_BUILD=true
            ;;
        --down)
            DOWN_ONLY=true
            ;;
    esac
done

# Stop cluster and exit
if [ "$DOWN_ONLY" = true ]; then
    log_info "Stopping cluster..."
    docker compose down -v
    exit 0
fi

# Build images
if [ "$NO_BUILD" = false ]; then
    log_info "Building Docker images..."
    docker compose build
fi

# Start cluster
log_info "Starting 3-node Mosquitto cluster..."
docker compose up -d

# Wait for cluster to stabilize
log_info "Waiting for cluster to stabilize (10 seconds)..."
sleep 10

# Show cluster status
log_info "Cluster status:"
docker compose ps

# Show initial logs
log_info "Node logs (last 10 lines each):"
echo "--- Node 1 ---"
docker compose logs --tail=10 node1
echo "--- Node 2 ---"
docker compose logs --tail=10 node2
echo "--- Node 3 ---"
docker compose logs --tail=10 node3

# Check if Python environment exists
if [ ! -d "venv" ]; then
    log_info "Creating Python virtual environment..."
    python3 -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
else
    source venv/bin/activate
fi

# Run tests
log_info "Running cluster tests..."
echo ""
python test_cluster.py -v --wait 2

# Capture exit code
TEST_EXIT_CODE=$?

echo ""
if [ $TEST_EXIT_CODE -eq 0 ]; then
    log_info "All tests passed!"
else
    log_error "Some tests failed."
fi

# Ask if user wants to keep cluster running
echo ""
read -p "Keep cluster running? [y/N] " -n 1 -r
echo ""
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    log_info "Stopping cluster..."
    docker compose down -v
fi

exit $TEST_EXIT_CODE
