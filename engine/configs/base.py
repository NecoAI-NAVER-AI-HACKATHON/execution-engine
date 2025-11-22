import os

# ---------------- Config ----------------
REDIS_URL = os.getenv("REDIS_URL", "redis://35.189.8.131:6379/1")
WORKFLOW_FILE = os.getenv("WORKFLOW_FILE", "workflow.json")

MAIN_QUEUE = "queue:main"
DELAYED_ZSET = "queue:delayed"
DLQ = "queue:dlq"
PUBSUB_PREFIX = "workflow:"  # publish to workflow:{instance_id}

MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "8"))
DELAYED_CHECK_INTERVAL = float(os.getenv("DELAYED_CHECK_INTERVAL", "1.0"))
BRPOP_TIMEOUT = int(os.getenv("BRPOP_TIMEOUT", "5"))
BASE_BACKOFF_SECONDS = float(os.getenv("BASE_BACKOFF_SECONDS", "2"))
MAX_BACKOFF_SECONDS = float(os.getenv("MAX_BACKOFF_SECONDS", "60"))
DEFAULT_TASK_TIMEOUT = float(os.getenv("DEFAULT_TASK_TIMEOUT", "60"))
