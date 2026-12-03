"""Shared delivery outcome, state, provenance, and lane definitions."""
from dataclasses import dataclass, field
from enum import Enum

SUPPORT_DIRECTIONS = (
    "customer",
    "staff",
    "shortcut",
)

NOTIFICATION_DIRECTIONS = (
    "broadcast",
)

ALL_DIRECTIONS = SUPPORT_DIRECTIONS + NOTIFICATION_DIRECTIONS

# Outbox job states
STATE_PENDING = "pending"
STATE_PROCESSING = "processing"
STATE_SENT = "sent"
STATE_SKIPPED = "skipped"
STATE_DEAD = "dead"
STATE_UNCERTAIN = "uncertain"

TERMINAL_JOB_STATES = frozenset({
    STATE_SENT,
    STATE_SKIPPED,
    STATE_DEAD,
    STATE_UNCERTAIN,
})

# Pre-send lease phases for ambiguous delivery detection
PHASE_CLAIMED = "claimed"
PHASE_SENDING = "sending"
PHASE_RECORDED = "recorded"
PHASE_UNCERTAIN = "uncertain"

# Parent broadcast lifecycle states
BROADCAST_DRAFT = "draft"
BROADCAST_CANCELLED = "cancelled"
BROADCAST_QUEUED = "queued"
BROADCAST_PROCESSING = "processing"
BROADCAST_COMPLETED = "completed"
BROADCAST_COMPLETED_WITH_ERRORS = "completed_with_errors"
BROADCAST_COMPLETED_WITH_SKIPS = "completed_with_skips"
BROADCAST_COMPLETED_WITH_UNCERTAIN = "completed_with_uncertain"

BROADCAST_STATUS_LABELS = {
    BROADCAST_DRAFT: "Draft",
    BROADCAST_CANCELLED: "Cancelled",
    BROADCAST_QUEUED: "Queued",
    BROADCAST_PROCESSING: "Processing",
    BROADCAST_COMPLETED: "Completed",
    BROADCAST_COMPLETED_WITH_ERRORS: "Completed with errors",
    BROADCAST_COMPLETED_WITH_SKIPS: "Completed with skips",
    BROADCAST_COMPLETED_WITH_UNCERTAIN: "Completed with uncertain deliveries",
}

# Provenance for broadcast queued_count accounting
COUNT_SOURCE_ORIGINAL = "original_recorded"
COUNT_SOURCE_RECONSTRUCTED = "reconstructed_from_legacy_rows"

# Standard mirror skip reasons
MIRROR_SKIP_TOPIC_MISSING = "topic_missing"
MIRROR_SKIP_TOPIC_CLOSED = "topic_closed"
MIRROR_SKIP_CUSTOMER_DELETED = "customer_deleted"
MIRROR_SKIP_CUSTOMER_BLOCKED = "customer_blocked"


class DeliveryOutcome(str, Enum):
    SENT = "sent"
    SKIPPED = "skipped"


@dataclass(frozen=True)
class DeliveryResult:
    outcome: DeliveryOutcome
    reason: str = ""
    telegram_message_id: int | None = None
    already_recorded: bool = field(default=False, compare=False)


class AmbiguousDeliveryError(Exception):
    """Raised when an external Telegram send/copy may have succeeded but confirmation failed."""

    def __init__(self, message: str, cause: Exception | None = None):
        super().__init__(message)
        self.cause = cause


class AmbiguousTopicCreationError(AmbiguousDeliveryError):
    """Raised when create_forum_topic timed out/failed ambiguously and requires reconciliation."""


class AmbiguousProfileCreationError(AmbiguousDeliveryError):
    """Raised when creating a pinned profile message timed out/failed ambiguously."""


class ClaimLostError(Exception):
    """Raised when a worker loses ownership of a leased outbox or mirror claim."""


class TopicOwnershipConflictError(Exception):
    """Raised when a topic assignment conflicts with another customer's existing mapping."""

    def __init__(self, message: str, *, topic_id: int | None = None, reason: str = "topic_owned_by_another_customer"):
        super().__init__(message)
        self.topic_id = topic_id
        self.reason = reason


class ProfileOwnershipConflictError(Exception):
    """Raised when a profile message assignment conflicts with another customer's mapping."""

    def __init__(self, message: str, *, message_id: int | None = None, reason: str = "profile_message_owned_by_another_customer"):
        super().__init__(message)
        self.message_id = message_id
        self.reason = reason
