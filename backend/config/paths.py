from pathlib import Path


# Trading-AI/backend
BACKEND_DIR = Path(__file__).resolve().parent.parent

# Trading-AI
PROJECT_DIR = BACKEND_DIR.parent


# Database
DATABASE_DIR = BACKEND_DIR
TRADES_DB = DATABASE_DIR / "trades.db"


# Logs
LOG_DIR = BACKEND_DIR / "logs"

# Cache
CACHE_DIR = BACKEND_DIR / "cache"

# Reports
REPORT_DIR = BACKEND_DIR / "reports"


# Auto create folders
LOG_DIR.mkdir(exist_ok=True)

CACHE_DIR.mkdir(exist_ok=True)

REPORT_DIR.mkdir(exist_ok=True)