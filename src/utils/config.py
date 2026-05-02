import os
from dataclasses import dataclass, field
from typing import List
from dotenv import load_dotenv

load_dotenv()


@dataclass
class NodeConfig:
    node_id: str = ""
    host: str = "0.0.0.0"
    port: int = 8001
    node_type: str = "lock"

    lock_peers: List[str] = field(default_factory=list)
    queue_peers: List[str] = field(default_factory=list)
    cache_peers: List[str] = field(default_factory=list)
    pbft_peers: List[str] = field(default_factory=list)

    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_password: str = ""

    raft_election_timeout_min: int = 150
    raft_election_timeout_max: int = 300
    raft_heartbeat_interval: int = 50

    queue_ack_timeout: int = 30
    queue_max_retries: int = 3
    queue_message_ttl: int = 86400
    queue_vnodes: int = 150

    cache_capacity: int = 1000
    cache_default_ttl: int = 3600

    jwt_secret: str = "dev-secret"
    jwt_expiry_seconds: int = 3600
    tls_enabled: bool = False
    certs_dir: str = "./certs"

    log_level: str = "INFO"
    audit_log_file: str = "./logs/audit.log"

    metrics_enabled: bool = True
    metrics_port: int = 8080


def _parse_peers(env_var: str) -> List[str]:
    raw = os.getenv(env_var, "")
    return [p.strip() for p in raw.split(",") if p.strip()]


def load_config() -> NodeConfig:
    return NodeConfig(
        node_id=os.getenv("NODE_ID", "node-1"),
        host=os.getenv("NODE_HOST", "0.0.0.0"),
        port=int(os.getenv("NODE_PORT", "8001")),
        node_type=os.getenv("NODE_TYPE", "lock"),

        lock_peers=_parse_peers("LOCK_PEERS"),
        queue_peers=_parse_peers("QUEUE_PEERS"),
        cache_peers=_parse_peers("CACHE_PEERS"),
        pbft_peers=_parse_peers("PBFT_PEERS"),

        redis_host=os.getenv("REDIS_HOST", "localhost"),
        redis_port=int(os.getenv("REDIS_PORT", "6379")),
        redis_db=int(os.getenv("REDIS_DB", "0")),
        redis_password=os.getenv("REDIS_PASSWORD", ""),

        raft_election_timeout_min=int(os.getenv("RAFT_ELECTION_TIMEOUT_MIN", "150")),
        raft_election_timeout_max=int(os.getenv("RAFT_ELECTION_TIMEOUT_MAX", "300")),
        raft_heartbeat_interval=int(os.getenv("RAFT_HEARTBEAT_INTERVAL", "50")),

        queue_ack_timeout=int(os.getenv("QUEUE_ACK_TIMEOUT", "30")),
        queue_max_retries=int(os.getenv("QUEUE_MAX_RETRIES", "3")),
        queue_message_ttl=int(os.getenv("QUEUE_MESSAGE_TTL", "86400")),
        queue_vnodes=int(os.getenv("QUEUE_VNODES", "150")),

        cache_capacity=int(os.getenv("CACHE_CAPACITY", "1000")),
        cache_default_ttl=int(os.getenv("CACHE_DEFAULT_TTL", "3600")),

        jwt_secret=os.getenv("JWT_SECRET", "dev-secret"),
        jwt_expiry_seconds=int(os.getenv("JWT_EXPIRY_SECONDS", "3600")),
        tls_enabled=os.getenv("TLS_ENABLED", "false").lower() == "true",
        certs_dir=os.getenv("CERTS_DIR", "./certs"),

        log_level=os.getenv("LOG_LEVEL", "INFO"),
        audit_log_file=os.getenv("AUDIT_LOG_FILE", "./logs/audit.log"),

        metrics_enabled=os.getenv("METRICS_ENABLED", "true").lower() == "true",
        metrics_port=int(os.getenv("METRICS_PORT", "8080")),
    )
