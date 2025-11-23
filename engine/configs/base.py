import os
from dotenv import load_dotenv

load_dotenv()

# ---------------- Config ----------------
REDIS_HOST = os.getenv("REDIS_HOST", "unknown_host")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "1"))
REDIS_DSN = f"redis://{REDIS_HOST}:{REDIS_PORT}/{REDIS_DB}"
WORKFLOW_FILE = os.getenv("WORKFLOW_FILE", "workflow.json")
HOST = os.getenv("DB_HOST")
PORT = os.getenv("DB_PORT")
USER = os.getenv("DB_USER")
PASSWORD = os.getenv("DB_PASSWORD")
ENGINE = os.getenv("DB_ENGINE")
NAME = os.getenv("DB_NAME")
POSTGRES_DSN = f"{ENGINE}://{USER}:{PASSWORD}@{HOST}:{PORT}/{NAME}"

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

# Google Sheets API Config
PROJECT_ID = os.getenv("PROJECT_ID", "")
PRIVATE_KEY_ID = os.getenv("PRIVATE_KEY_ID", "")
PRIVATE_KEY = os.getenv("PRIVATE_KEY")
CLIENT_EMAIL = os.getenv("CLIENT_EMAIL", "")
CLIENT_ID = os.getenv("CLIENT_ID", "")
CLIENT_X509_CERT_URL = os.getenv("CLIENT_X509_CERT_URL", "")
