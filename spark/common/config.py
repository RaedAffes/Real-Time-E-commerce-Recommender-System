import os


def env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def env_int(name: str, default: int) -> int:
    try:
        return int(env(name, str(default)))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(env(name, str(default)))
    except ValueError:
        return default


def env_bool(name: str, default: bool = False) -> bool:
    v = env(name, "1" if default else "0").strip().lower()
    return v in {"1", "true", "yes", "y", "on"}


SPARK_MASTER_URL = env("SPARK_MASTER_URL", "local[1]")
KAFKA_BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = env("KAFKA_TOPIC", "ecommerce-events")

HDFS_NAMENODE_URI = env("HDFS_NAMENODE_URI", "hdfs://hdfs-namenode:8020").rstrip("/")
HDFS_RAW_PATH = env("HDFS_RAW_PATH", "/data/raw")
HDFS_PROCESSED_PATH = env("HDFS_PROCESSED_PATH", "/data/processed")
HDFS_RECOMMENDATIONS_PATH = env("HDFS_RECOMMENDATIONS_PATH", "/data/recommendations")
HDFS_CHECKPOINT_PATH = env("HDFS_CHECKPOINT_PATH", "/data/checkpoints")

CASSANDRA_HOST = env("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = env("CASSANDRA_PORT", "9042")
CASSANDRA_KEYSPACE = env("CASSANDRA_KEYSPACE", "ecommerce")
CASSANDRA_DATACENTER = env("CASSANDRA_DATACENTER", "datacenter1")
CASSANDRA_USER = env("CASSANDRA_USER", "cassandra")
CASSANDRA_PASSWORD = env("CASSANDRA_PASSWORD", "cassandra")

SPARK_STREAMING_TRIGGER_SECONDS = env_int("SPARK_STREAMING_TRIGGER_SECONDS", 5)
SPARK_SHUFFLE_PARTITIONS = env_int("SPARK_SHUFFLE_PARTITIONS", 1)

ALS_RANK = env_int("ALS_RANK", 10)
ALS_MAX_ITER = env_int("ALS_MAX_ITER", 10)
ALS_REG_PARAM = env_float("ALS_REG_PARAM", 0.1)
ALS_ALPHA = env_float("ALS_ALPHA", 40.0)
ALS_TOP_N = env_int("ALS_TOP_N", 10)
ALS_MODEL_VERSION_PREFIX = env("ALS_MODEL_VERSION_PREFIX", "als_implicit")

# Real-time behavioral recommendation
REALTIME_TOP_N = env_int("REALTIME_TOP_N", 10)
HYBRID_TOP_N = env_int("HYBRID_TOP_N", 10)
REALTIME_LOOKBACK_HOURS = env_int("REALTIME_LOOKBACK_HOURS", 72)
REALTIME_DECAY_HALFLIFE_HOURS = env_float("REALTIME_DECAY_HALFLIFE_HOURS", 24.0)
REALTIME_MIN_SCORE = env_float("REALTIME_MIN_SCORE", 1.5)
REALTIME_CATEGORY_BOOST = env_float("REALTIME_CATEGORY_BOOST", 1.0)
REALTIME_BRAND_BOOST = env_float("REALTIME_BRAND_BOOST", 0.5)
HYBRID_REALTIME_WEIGHT = env_float("HYBRID_REALTIME_WEIGHT", 0.6)
HYBRID_ALS_WEIGHT = env_float("HYBRID_ALS_WEIGHT", 0.4)

ALS_WEIGHT_VIEW = env_float("ALS_WEIGHT_VIEW", 1.0)
ALS_WEIGHT_CART = env_float("ALS_WEIGHT_CART", 3.0)
ALS_WEIGHT_PURCHASE = env_float("ALS_WEIGHT_PURCHASE", 5.0)
ALS_WEIGHT_REMOVE_FROM_CART = env_float("ALS_WEIGHT_REMOVE_FROM_CART", -2.0)

EVENT_WEIGHTS = {
    "view": ALS_WEIGHT_VIEW,
    "cart": ALS_WEIGHT_CART,
    "purchase": ALS_WEIGHT_PURCHASE,
    "remove_from_cart": ALS_WEIGHT_REMOVE_FROM_CART,
}

VALID_EVENT_TYPES = set(EVENT_WEIGHTS.keys())


def hdfs_path(*parts: str) -> str:
    cleaned = []
    for p in parts:
        if not p:
            continue
        cleaned.append(p.strip("/"))
    suffix = "/".join([c for c in cleaned if c])
    return f"{HDFS_NAMENODE_URI}/{suffix}"
