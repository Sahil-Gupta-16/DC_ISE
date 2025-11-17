# src/config.py
# Distributed banking system configuration

from src.types import ServerConfig

# Define all servers in the cluster
# Higher ID = higher priority in Bully algorithm
SERVERS: list[ServerConfig] = [
    ServerConfig(id=1, port=8001, host="localhost"),
    ServerConfig(id=2, port=8002, host="localhost"),
    ServerConfig(id=3, port=8003, host="localhost"),
]

# Cluster settings
HEARTBEAT_TIMEOUT = 5.0  # seconds
HEARTBEAT_INTERVAL = 2.0  # seconds
CLOCK_SYNC_INTERVAL = 10.0  # seconds
ELECTION_TIMEOUT = 2.0  # seconds
