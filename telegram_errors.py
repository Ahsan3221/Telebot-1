"""Telegram API error normalization, classification, retry calculation and redaction."""
import asyncio
import re
from datetime import timedelta

_SECRET_PATTERNS = (
    # Telegram bot tokens: 6+ digits followed by colon and token body
    (re.compile(r"\b\d{6,}:[A-Za-z0-9_-]{20,}\b"), "[REDACTED_TOKEN]"),
    # PostgreSQL / URI connection strings with credentials
    (re.compile(r"(?i)postgres(?:ql)?://[^\s'\"<>]+"), "[REDACTED_DSN]"),
    # Authorization headers / Bearer tokens
    (re.compile(r"(?i)\b(authorization\s*[:=]\s*)(?:bearer\s+)?\S+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1[REDACTED]"),
    # Key/value secret fragments (password, secret, api_key, token)
    (re.compile(r"(?i)\b(password|passwd|passcode|secret|api[_-]?key|encryption[_-]?key|bot[_-]?token)\s*[:=]\s*\S+"), r"\1=[REDACTED]"),
    # Fernet-style base64 ciphertext tokens
    (re.compile(r"\bgAAAAA[A-Za-z0-9_-]{20,}\b"), "[REDACTED_CIPHERTEXT]"),
)


def normalized_telegram_error(error) -> str:
    """Normalize Telegram exception messages so punctuation/underscore variants match cleanly."""
    return re.sub(r"[\s_-]+", " ", str(error or "").casefold()).strip()


def redact_secrets(value) -> str:
    """Strip tokens, DSNs, credentials and authorization headers from arbitrary text."""
    text = str(value or "")
    for pattern, replacement in _SECRET_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def sanitize_error(error, limit: int = 250) -> str:
    """Produce a single-line, secret-free diagnostic summary for DB/logs/staff replies."""
    raw = redact_secrets(error)
    compact = re.sub(r"\s+", " ", raw).strip()
    if not compact:
        compact = type(error).__name__ if isinstance(error, BaseException) else "Unknown error"
    return compact[:limit]


def retry_after_seconds(value) -> int:
    """Convert python-telegram-bot 22.5 RetryAfter.retry_after (int, float, or timedelta) to seconds."""
    if isinstance(value, timedelta):
        return max(1, int(value.total_seconds()) + 1)
    try:
        return max(1, int(float(value)) + 1)
    except (TypeError, ValueError):
        return 5


def is_not_modified(error) -> bool:
    """True for harmless Telegram 'Topic_not_modified' and 'Message is not modified' errors."""
    return "not modified" in normalized_telegram_error(error)


def is_not_closed(error) -> bool:
    """True when Telegram reports a forum topic is already open/not closed."""
    msg = normalized_telegram_error(error)
    return "not closed" in msg or "topic not closed" in msg


def is_topic_closed(error) -> bool:
    """True when Telegram reports the forum topic is closed (reopenable, not deleted)."""
    msg = normalized_telegram_error(error)
    return "topic closed" in msg or "topic is closed" in msg or "forum topic is closed" in msg


def is_topic_definitively_missing(error) -> bool:
    """True ONLY when Telegram confirms a forum topic/thread does not exist or was deleted."""
    if is_topic_closed(error):
        return False
    msg = normalized_telegram_error(error)
    return any(term in msg for term in (
        "message thread not found",
        "thread not found",
        "forum topic not found",
        "forum topic deleted",
        "topic deleted",
    ))


def is_topic_missing(error) -> bool:
    """True for missing or closed forum topics (compatible with legacy topic checks)."""
    return is_topic_definitively_missing(error) or is_topic_closed(error)


def is_profile_message_missing(error) -> bool:
    """True ONLY when a pinned profile message is definitively deleted or uneditable."""
    if is_not_modified(error) or is_transient_network_error(error):
        return False
    msg = normalized_telegram_error(error)
    return any(term in msg for term in (
        "message to edit not found",
        "message not found",
        "message id invalid",
        "message can't be edited",
        "message cannot be edited",
        "message cant be edited",
    ))


def is_source_message_missing(error) -> bool:
    """True when the original Telegram message reference can no longer be copied."""
    msg = normalized_telegram_error(error)
    return any(term in msg for term in (
        "message to copy not found",
        "message can't be copied",
        "message cannot be copied",
        "message cant be copied",
        "message id invalid",
        "message to forward not found",
    ))


def is_unreachable_player(error) -> bool:
    """True when the customer blocked the bot, deactivated their account, or chat is invalid."""
    msg = normalized_telegram_error(error)
    return any(term in msg for term in (
        "bot was blocked by the user",
        "bot is blocked by the user",
        "bot was blocked",
        "user is deactivated",
        "chat not found",
        "user not found",
        "bot can't initiate conversation",
        "bot cannot initiate conversation",
    ))


def is_permission_error(error) -> bool:
    """True when Telegram rejects an action due to missing group/bot permissions."""
    if is_unreachable_player(error):
        return False
    msg = normalized_telegram_error(error)
    return any(term in msg for term in (
        "not enough rights",
        "bot is not a member",
        "have no rights",
        "chat admin required",
        "need administrator rights",
        "forbidden",
        "not enough permissions",
    ))


def is_transient_network_error(error) -> bool:
    """True for timeouts, gateway errors, read errors, or temporary network failures."""
    if isinstance(error, (asyncio.TimeoutError, TimeoutError, ConnectionError, OSError)):
        return True
    name = type(error).__name__.casefold()
    if any(token in name for token in ("timedout", "timeout", "readerror", "connecterror", "networkerror", "remoteprotocolerror")):
        return True
    msg = normalized_telegram_error(error)
    return any(term in msg for term in (
        "timed out",
        "timeout",
        "readerror",
        "read error",
        "bad gateway",
        "service unavailable",
        "gateway timeout",
        "internal server error",
        "temporarily unavailable",
        "connection reset",
        "connection aborted",
        "remote protocol error",
        "network error",
    ))


def is_ambiguous_send_error(error) -> bool:
    """True when an I/O interruption after send initiation leaves delivery outcome uncertain.

    Connect-time errors before transmitting the request (e.g. ConnectError/DNS) are excluded
    so only post-transmission read/timeout/gateway interruptions mark a send uncertain.
    """
    name = type(error).__name__.casefold()
    if any(token in name for token in ("connecterror", "connecttimeout", "gaierror")):
        return False
    if isinstance(error, (asyncio.TimeoutError, TimeoutError)):
        return True
    if any(token in name for token in ("timedout", "readtimeout", "readerror", "remoteprotocolerror")):
        return True
    msg = normalized_telegram_error(error)
    if any(term in msg for term in ("connect timeout", "connection refused", "name or service not known", "temporary failure in name resolution")):
        return False
    return any(term in msg for term in (
        "timed out",
        "read timeout",
        "readerror",
        "read error",
        "bad gateway",
        "gateway timeout",
        "remote protocol error",
    ))


def is_definitive_api_rejection(error) -> bool:
    """True ONLY when Telegram returned an explicit rejecting API response.

    RetryAfter (HTTP 429) and explicit API rejections (BadRequest, Forbidden, InvalidToken)
    prove Telegram did not create the external topic/profile. NetworkError, TimedOut,
    5xx gateway errors, timeouts, cancellations, and unknown errors return False so durable
    creation intents remain recorded for safe reconciliation.
    """
    if isinstance(
        error,
        (
            asyncio.CancelledError,
            asyncio.TimeoutError,
            TimeoutError,
            ConnectionError,
            OSError,
        ),
    ):
        return False

    cls_names = {
        cls.__name__.casefold()
        for cls in type(error).__mro__
    }

    if "retryafter" in cls_names:
        return True

    if is_ambiguous_send_error(error):
        return False

    if "timedout" in cls_names:
        return False

    # BadRequest inherits from NetworkError in PTB 22.5.
    # Explicit API rejection must be classified before
    # the general NetworkError inheritance check.
    if "telegramerror" in cls_names and (
        "badrequest" in cls_names
        or "forbidden" in cls_names
        or "invalidtoken" in cls_names
    ):
        return not is_transient_network_error(error)

    if "networkerror" in cls_names:
        return False

    if is_transient_network_error(error):
        return False

    # Unknown errors must remain uncertain.
    return False


def is_permanent_error(error) -> bool:
    """True when retrying the same Telegram API call will never succeed."""
    return (
        is_unreachable_player(error)
        or is_source_message_missing(error)
        or is_permission_error(error)
    )


def classify_telegram_error(error) -> str:
    """Return a stable, sanitized error category for metrics and structured logging."""
    if hasattr(error, "retry_after"):
        return "rate_limit"
    if is_not_modified(error):
        return "not_modified"
    if is_topic_closed(error):
        return "topic_closed"
    if is_topic_definitively_missing(error):
        return "topic_missing"
    if is_unreachable_player(error):
        return "unreachable_player"
    if is_source_message_missing(error):
        return "source_message_missing"
    if is_permission_error(error):
        return "permission_error"
    if is_ambiguous_send_error(error):
        return "timeout_or_ambiguous"
    if is_transient_network_error(error):
        return "transient_network"
    return "unknown_error"
