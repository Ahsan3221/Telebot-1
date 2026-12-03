"""Configuration and validation for the WishWheel support bot."""
import os
import re

BRAND = "WishWheel"
PREFIX = "wishwheel"
GAMES = (
    "Orionstars", "Firekirin", "Ultrapanda", "Juwa", "GameVault",
    "Riversweeps", "Milkyway", "Vblink", "Gameroom", "CashMaster",
)
TRAFFIC_SOURCES = {"website": "🌐 Website", "facebook": "📘 Facebook"}
BONUS_OPTIONS = {
    "signup120": "💰 120% Signup Bonus",
    "freeplay": "🎁 Redeemable Freeplay",
}
LABELS = {"new": "🆕 New", "freeplay": "🎁 Freeplay", "depositor": "💰 Depositor",
          "regular": "⭐ Regular", "vip": "👑 VIP"}
WORKFLOW = {"new", "pending", "in_progress", "resolved"}


def env_ids(name):
    """Read ID lists separated by commas, spaces, semicolons or JSON brackets."""
    raw = os.getenv(name, "")
    return {int(item) for item in re.findall(r"(?<![-\w])\d+(?!\w)", raw)
            if int(item) > 0}


# ID-bearing infrastructure and separately scoped security fields are never
# automatically treated as ordinary staff accounts.
_NON_STAFF_ID_PARTS = (
    "GROUP", "CHAT", "CHANNEL", "BOT", "APP", "DATABASE", "DB_", "ACCOUNT",
    "BUSINESS", "PROJECT", "TOPIC", "MESSAGE", "CAMPAIGN", "PAYMENT",
    "SERVICE", "NETWORK", "CUSTOMER", "PLAYER", "WEBHOOK", "RAILWAY",
    "PORTFOLIO", "AD_", "TRANSACTION", "ORDER", "CREDENTIAL",
)


def configured_staff_sources():
    """Honor named Telegram staff ID variables, including individually named team IDs.

    For example: AUTHORIZED_STAFF_IDS, STAFF_IDS, ADMIN_IDS, MANAGER_IDS,
    SALMAN_ID, RAMZAN_ID. This never interprets token or infrastructure fields.
    """
    sources = {}
    for key in os.environ:
        key_upper = key.upper()
        if not key_upper.endswith(("_ID", "_IDS")):
            continue
        if any(part in key_upper for part in _NON_STAFF_ID_PARTS):
            continue
        for user_id in env_ids(key):
            sources.setdefault(user_id, set()).add(key)
    return sources


def positive_int(name, default, *, minimum=0, maximum=None):
    value = int(os.getenv(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} cannot be less than {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} cannot exceed {maximum}")
    return value


def positive_float(name, default, *, minimum=0.0, maximum=None):
    value = float(os.getenv(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} cannot be less than {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} cannot exceed {maximum}")
    return value


def bool_env(name, default=False):
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return bool(default)
    normalized = raw.strip().casefold()
    if normalized in ("1", "true", "yes", "on"):
        return True
    if normalized in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"{name} must be a boolean value (true/false)")


class Config:
    def __init__(self):
        self.token = os.getenv("BOT_TOKEN", "").strip()
        self.group_id = int(os.getenv("SUPPORT_GROUP_ID", "0") or "0")
        self.db_url = os.getenv("DATABASE_URL", "").strip()
        self.staff_id_sources = configured_staff_sources()
        self.owner_ids = env_ids("OWNER_IDS") | env_ids("OWNER_ID")
        self.seed_staff = set(self.staff_id_sources) - self.owner_ids
        self.privacy_url = os.getenv("PRIVACY_POLICY_URL", "").strip()
        self.retention_days = positive_int("RETENTION_DAYS", "0")
        self.broadcast_gap = max(1.0, float(os.getenv("BROADCAST_GAP_SECONDS", "1.0")))
        self.max_delivery_attempts = max(1, positive_int("MAX_DELIVERY_ATTEMPTS", "8"))

        # Worker lifecycle, pacing, and monitoring thresholds
        self.worker_shutdown_timeout = positive_float(
            "WORKER_SHUTDOWN_TIMEOUT_SECONDS", 15.0, minimum=1.0, maximum=120.0
        )
        self.support_queue_warn_seconds = positive_float(
            "SUPPORT_QUEUE_WARN_SECONDS", 30.0, minimum=1.0
        )
        self.support_min_interval = positive_float(
            "SUPPORT_MIN_INTERVAL_SECONDS", 0.05, minimum=0.0, maximum=5.0
        )
        self.mirror_gap = positive_float(
            "MIRROR_GAP_SECONDS", 0.5, minimum=0.1, maximum=30.0
        )
        self.profile_gap = positive_float(
            "PROFILE_GAP_SECONDS", 0.5, minimum=0.1, maximum=30.0
        )
        self.reconcile_interval = positive_float(
            "RECONCILE_INTERVAL_SECONDS", 60.0, minimum=5.0, maximum=3600.0
        )

        # Bounded database concurrency and outbox lease duration
        self.db_concurrency_limit = positive_int(
            "DB_CONCURRENCY_LIMIT", 8, minimum=1, maximum=50
        )
        self.delivery_lease_seconds = positive_int(
            "DELIVERY_LEASE_SECONDS", 120, minimum=30, maximum=900
        )

        # Bounded Telegram network and API call timeouts
        self.telegram_connect_timeout = positive_float(
            "TELEGRAM_CONNECT_TIMEOUT_SECONDS", 10.0, minimum=1.0, maximum=120.0
        )
        self.telegram_read_timeout = positive_float(
            "TELEGRAM_READ_TIMEOUT_SECONDS", 20.0, minimum=1.0, maximum=120.0
        )
        self.telegram_write_timeout = positive_float(
            "TELEGRAM_WRITE_TIMEOUT_SECONDS", 20.0, minimum=1.0, maximum=120.0
        )
        self.telegram_api_call_timeout = positive_float(
            "TELEGRAM_API_CALL_TIMEOUT_SECONDS", 30.0, minimum=5.0, maximum=180.0
        )

        # Broadcast draft confirmation TTL
        self.broadcast_draft_ttl_seconds = positive_int(
            "BROADCAST_DRAFT_TTL_SECONDS", 900, minimum=60, maximum=86400
        )

        # Encrypted legacy credential storage (disabled by default; fail-closed if unkeyed)
        self.account_secret_storage_enabled = bool_env(
            "ACCOUNT_SECRET_STORAGE_ENABLED", False
        )
        self.account_encryption_key = os.getenv("ACCOUNT_ENCRYPTION_KEY", "").strip()
        self.credential_admin_ids = env_ids("CREDENTIAL_ADMIN_IDS")

    def validate(self):
        if not self.token:
            raise RuntimeError("BOT_TOKEN is missing")
        if not self.group_id:
            raise RuntimeError("SUPPORT_GROUP_ID is missing")
        if not self.db_url:
            raise RuntimeError("DATABASE_URL is missing")
        if self.telegram_api_call_timeout >= self.delivery_lease_seconds:
            raise RuntimeError(
                "TELEGRAM_API_CALL_TIMEOUT_SECONDS must be smaller than DELIVERY_LEASE_SECONDS"
            )
        # Legacy apps may have no OWNER_IDS yet. Avoid crashing on upgrade.
        # Missing ACCOUNT_ENCRYPTION_KEY fails closed for secret operations without
        # breaking non-secret support operations.
