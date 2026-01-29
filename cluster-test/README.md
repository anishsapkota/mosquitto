# Mosquitto Cluster Test

Docker Compose setup for testing the Raft-based Mosquitto cluster.

## Quick Start

```bash
# Run everything (build, start, test)
./run_tests.sh

# Skip build if images already exist
./run_tests.sh --no-build

# Stop the cluster
./run_tests.sh --down
```

## Manual Usage

### Start the Cluster

```bash
# Build images
docker compose build

# Start 3-node cluster
docker compose up -d

# View logs
docker compose logs -f
```

### Run Tests

```bash
# Create virtual environment
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Run tests
python test_cluster.py -v
```

### Connect with mosquitto_sub/pub

```bash
# Subscribe via node1 (port 1883)
mosquitto_sub -h localhost -p 1883 -t "test/#" -v

# Publish via node2 (port 1893)
mosquitto_pub -h localhost -p 1893 -t "test/hello" -m "world"

# Connect to node3 (port 1903)
mosquitto_sub -h localhost -p 1903 -t "#" -v
```

## Cluster Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Node 1    │    │   Node 2    │    │   Node 3    │
│ MQTT: 1883  │    │ MQTT: 1893  │    │ MQTT: 1903  │
│ Raft: 1884  │    │ Raft: 1894  │    │ Raft: 1904  │
│ 172.28.0.10 │◄──►│ 172.28.0.11 │◄──►│ 172.28.0.12 │
└─────────────┘    └─────────────┘    └─────────────┘
      Raft Consensus Network (port 1884)
```

## Configuration

Each node's config is in `conf/nodeN.conf`:

| Setting | Node 1 | Node 2 | Node 3 |
|---------|--------|--------|--------|
| cluster_node_id | 1 | 2 | 3 |
| MQTT port (host) | 1883 | 1893 | 1903 |
| Raft port (host) | 1884 | 1894 | 1904 |
| IP (internal) | 172.28.0.10 | 172.28.0.11 | 172.28.0.12 |

## Test Cases

The Python test suite covers:

1. **Basic Connectivity** - Connect to all three nodes
2. **Pub/Sub Same Node** - Publish and subscribe on same node
3. **Pub/Sub Cross Node** - Subscribe on node1, publish on node2
4. **Retained Messages** - Verify retained message persistence
5. **Leader Redirect** - MQTT5 Server Reference for non-leaders
6. **QoS Levels** - Test QoS 0, 1, and 2
