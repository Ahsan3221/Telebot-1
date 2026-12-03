"""WishWheel Telegram support + lightweight CRM.

Single-service Telegram long-polling bot with separated support, notification,
staff-mirror, and profile-maintenance workers. Preserves existing customer IDs,
forum topic mappings, and legacy PostgreSQL tables (users, topics, staff, wishwheel_*).
"""
import asyncio
import logging
import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from psycopg2 import IntegrityError
from telegram import (
    BotCommand,
    BotCommandScopeChat,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.error import RetryAfter, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    MessageHandler,
    filters,
)

from crm import (
    extract_raw_command_body,
    is_ambiguous_send_error,
    is_definitive_api_rejection,
    is_not_closed,
    is_not_modified,
    is_permanent_error,
    is_permission_error,
    is_profile_message_missing,
    is_topic_closed,
    is_topic_definitively_missing,
    is_topic_missing,
    is_transient_network_error,
    is_unreachable_player,
    normalize_game,
    normalize_label,
    normalize_workflow,
    normalized_telegram_error,
    parse_account_template,
    parse_broadcast_command,
    parse_game,
    parse_source,
    profile_content_hash,
    profile_text,
    retry_after_seconds,
    retry_delay,
    safe_username,
    sanitize_error,
    short,
    topic_title,
)
from database import Database
from delivery_types import (
    AmbiguousTopicCreationError,
    BROADCAST_STATUS_LABELS,
    COUNT_SOURCE_ORIGINAL,
    COUNT_SOURCE_RECONSTRUCTED,
    DeliveryOutcome,
    DeliveryResult,
    NOTIFICATION_DIRECTIONS,
    ProfileOwnershipConflictError,
    SUPPORT_DIRECTIONS,
    TopicOwnershipConflictError,
)
from delivery_workers import (
    TelegramRateLimiter,
    WorkerTracker,
    clean_broadcast_body,
    deliver_job as _worker_deliver_job,
    mirror_one_broadcast,
    mirror_worker,
    notification_worker,
    profile_worker,
    support_worker,
)
from security import (
    AccountSecretVault,
    SecretStorageError,
)
from settings import BONUS_OPTIONS, BRAND, Config, GAMES, LABELS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger(__name__)


class BlockedCustomer(Exception):
    """Customer is suspended from bot-managed support messages."""


class State:
    def __init__(self, cfg, db):
        self.cfg = cfg
        self.db = db
        self.roles = {}
        self.revoked_roles = set()
        self.tasks = []
        self._user_locks = {}
        self._lock_guard = asyncio.Lock()
        self._profile_locks = {}
        self._profile_lock_guard = asyncio.Lock()
        self._db_closed = False

        # Independent lane wake-up events (no shared head-of-line blocking).
        self.support_wakeup = asyncio.Event()
        self.broadcast_wakeup = asyncio.Event()
        self.mirror_wakeup = asyncio.Event()
        self.profile_wakeup = asyncio.Event()
        self.shutdown_event = asyncio.Event()

        self.rate_limiter = TelegramRateLimiter(
            support_min_interval=float(getattr(cfg, "support_min_interval", 0.05)),
            broadcast_gap=float(getattr(cfg, "broadcast_gap", 1.0)),
            mirror_gap=float(getattr(cfg, "mirror_gap", 0.5)),
            profile_gap=float(getattr(cfg, "profile_gap", 0.5)),
        )
        self.worker_tracker = WorkerTracker()
        self.vault = AccountSecretVault(
            getattr(cfg, "account_encryption_key", ""),
            storage_enabled=bool(getattr(cfg, "account_secret_storage_enabled", False)),
        )

    @asynccontextmanager
    async def lock(self, user_id):
        # Ref counting prevents cleanup races while tasks wait on the per-user lock.
        async with self._lock_guard:
            entry = self._user_locks.get(user_id)
            if entry is None:
                entry = [asyncio.Lock(), 0]
                self._user_locks[user_id] = entry
            entry[1] += 1
        try:
            async with entry[0]:
                yield
        finally:
            async with self._lock_guard:
                entry[1] -= 1
                if entry[1] == 0 and self._user_locks.get(user_id) is entry:
                    self._user_locks.pop(user_id, None)

    @asynccontextmanager
    async def profile_lock(self, user_id):
        """Separate per-customer lock for profile maintenance so it never blocks support topic recovery."""
        async with self._profile_lock_guard:
            entry = self._profile_locks.get(user_id)
            if entry is None:
                entry = [asyncio.Lock(), 0]
                self._profile_locks[user_id] = entry
            entry[1] += 1
        try:
            async with entry[0]:
                yield
        finally:
            async with self._profile_lock_guard:
                entry[1] -= 1
                if entry[1] == 0 and self._profile_locks.get(user_id) is entry:
                    self._profile_locks.pop(user_id, None)


def state(context):
    return context.application.bot_data["state"]


def in_group(update, s):
    return bool(update.effective_chat and update.effective_chat.id == s.cfg.group_id)


def in_private(update):
    return bool(update.effective_chat and update.effective_chat.type == "private")


def owner(update, s):
    return bool(update.effective_user and update.effective_user.id in s.cfg.owner_ids)


def is_credential_admin(update, s):
    """Separate authorization check for audited private credential recovery."""
    uid = update.effective_user.id if update.effective_user else None
    if uid is None:
        return False
    if uid in getattr(s, "revoked_roles", ()):
        return False
    if uid in getattr(s.cfg, "credential_admin_ids", ()):
        return True
    return s.roles.get(uid) == "credential_admin"


def staff_role(update, s):
    """Resolve saved and Railway staff independently of optional role labels."""
    uid = update.effective_user.id if update.effective_user else None
    if uid is None:
        return None
    if uid in s.cfg.owner_ids:
        return "owner"
    if uid in getattr(s, "revoked_roles", ()):
        return None
    if uid in s.cfg.seed_staff:
        return "staff"
    role = s.roles.get(uid)
    if role is None:
        return None
    return role if role in ("owner", "admin", "staff", "credential_admin") else "staff"


async def _refresh_roles_cache(s):
    s.roles = await s.db.roles()
    if hasattr(s.db, "revoked_staff"):
        s.revoked_roles = await s.db.revoked_staff()


async def staff_access(update, context):
    """One canonical access check for commands, callbacks and forum replies."""
    s = state(context)
    if not update.effective_user or not in_group(update, s):
        return None
    msg = getattr(update, "effective_message", None)
    if msg is not None and getattr(msg, "sender_chat", None):
        return None
    uid = update.effective_user.id
    role = staff_role(update, s)
    if role:
        return role
    try:
        await _refresh_roles_cache(s)
    except Exception as exc:
        log.warning("Could not refresh staff roles for id=%s: %s", uid, sanitize_error(exc))
    if uid in getattr(s, "revoked_roles", ()) and uid not in s.cfg.owner_ids:
        return None
    role = staff_role(update, s)
    if role:
        return role
    try:
        member = await context.bot.get_chat_member(
            chat_id=s.cfg.group_id,
            user_id=uid,
        )
        status = getattr(member.status, "value", member.status)
        if str(status).lower() in ("administrator", "creator", "owner"):
            return "admin"
    except Exception as exc:
        log.info("Telegram admin lookup unavailable user=%s: %s", uid, sanitize_error(exc))
    return None


async def authorize(update, context, owner_only=False):
    s = state(context)
    message = update.effective_message
    if not message or not in_group(update, s):
        return False
    role = await staff_access(update, context)
    if not role:
        uid = update.effective_user.id if update.effective_user else "unknown"
        if getattr(message, "sender_chat", None):
            await message.reply_text(
                "⛔ Anonymous admin mode hides your personal Telegram ID. "
                "Post as your own account, then retry /staffcheck."
            )
        else:
            await message.reply_text(
                f"⛔ Staff access not found for Telegram ID {uid}. "
                "Send /staffcheck here to see exactly what is missing."
            )
        log.warning(
            "Staff authorization rejected: user_id=%s chat_id=%s; "
            "configured_ids=%d active_db_staff=%d",
            uid,
            update.effective_chat.id,
            len(s.cfg.owner_ids | s.cfg.seed_staff),
            len(s.roles),
        )
        return False
    return True


async def staffcheck(update, context):
    """Self-service, non-privileged staff authorization diagnostics."""
    s = state(context)
    msg = update.effective_message
    if not msg or not in_group(update, s):
        return
    actor = update.effective_user
    uid = actor.id if actor else None
    role = await staff_access(update, context)
    sources = getattr(s.cfg, "staff_id_sources", {}).get(uid, ())
    in_db = s.roles.get(uid) if uid is not None else None
    is_revoked = uid in getattr(s, "revoked_roles", ()) if uid is not None else False
    anonymous = bool(getattr(msg, "sender_chat", None))
    await msg.reply_text(
        f"🔎 STAFF ACCESS CHECK\n"
        f"👤 Telegram ID: {uid or 'unknown'}\n"
        f"📍 Group: {update.effective_chat.id}\n"
        f"🗄️ Active DB role: {'REVOKED' if is_revoked else (in_db or 'not found')}\n"
        f"⚙️ Railway ID variable(s): {', '.join(sorted(sources)) or 'not found'}\n"
        f"🛡️ Effective permission: {role or 'NOT AUTHORIZED'}\n"
        + ("⚠️ You are posting anonymously. Turn anonymous admin off.\n" if anonymous else "")
        + (
            "Ask a staff admin to use /addstaff with this Telegram ID, "
            "or add it to a Railway staff ID variable and redeploy."
            if not role
            else "✅ Broadcast and CRM commands are enabled."
        )
    )


async def topic_customer(update, context, owner_only=False):
    if not await authorize(update, context, owner_only):
        return None
    mid = update.effective_message.message_thread_id
    if not mid or mid == 1:
        await update.effective_message.reply_text("⚠️ Use this command inside a customer forum topic.")
        return None
    row = await state(context).db.by_topic(mid)
    if not row:
        await update.effective_message.reply_text("⚠️ No customer mapped to this topic.")
    return row


def game_keyboard():
    keys = []
    for i in range(0, len(GAMES), 2):
        keys.append([
            InlineKeyboardButton(f"🎮 {x}", callback_data=f"game:{x}")
            for x in GAMES[i:i + 2]
        ])
    return InlineKeyboardMarkup(keys)


def bonus_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(v, callback_data=f"bonus:{k}")]
        for k, v in BONUS_OPTIONS.items()
    ])


def unreachable_player(exc):
    return is_unreachable_player(exc)


async def schedule_profile_refresh(s, uid):
    """Coalesce and schedule profile maintenance asynchronously without blocking support."""
    try:
        if hasattr(s.db, "profile_queue_enqueue"):
            await s.db.profile_queue_enqueue(uid)
        wakeup = getattr(s, "profile_wakeup", None)
        if wakeup is not None:
            wakeup.set()
    except Exception as exc:
        log.warning("profile_refresh_enqueue_failed error=%s", sanitize_error(exc))


async def _save_profile_cache(s, uid, *, expected_topic_id, content_hash=None, title_cached=None):
    if not hasattr(s.db, "update_profile_cache"):
        return True
    try:
        return await s.db.update_profile_cache(
            uid,
            content_hash=content_hash,
            title_cached=title_cached,
            expected_topic_id=expected_topic_id,
        )
    except TypeError:
        return await s.db.update_profile_cache(
            uid,
            content_hash=content_hash,
            title_cached=title_cached,
        )


async def _save_profile_id(
    s,
    uid,
    message_id,
    *,
    content_hash,
    expected_topic_id,
    expected_op_id=None,
    pin_pending=None,
    actor_id=None,
    audit_action=None,
):
    try:
        return await s.db.profile_id(
            uid,
            message_id,
            content_hash=content_hash,
            expected_topic_id=expected_topic_id,
            expected_op_id=expected_op_id,
            pin_pending=pin_pending,
            actor_id=actor_id,
            audit_action=audit_action,
        )
    except TypeError:
        try:
            return await s.db.profile_id(
                uid,
                message_id,
                content_hash=content_hash,
                expected_topic_id=expected_topic_id,
                actor_id=actor_id,
                audit_action=audit_action,
            )
        except TypeError:
            try:
                return await s.db.profile_id(
                    uid,
                    message_id,
                    content_hash=content_hash,
                    expected_topic_id=expected_topic_id,
                )
            except TypeError:
                await s.db.profile_id(uid, message_id)
                return True


async def _mark_profile_pinned(s, uid, message_id, *, expected_topic_id):
    if not hasattr(s.db, "mark_profile_pinned"):
        return True
    try:
        try:
            return await s.db.mark_profile_pinned(
                uid,
                int(message_id),
                expected_topic_id=expected_topic_id,
            )
        except TypeError:
            return await s.db.mark_profile_pinned(uid, int(message_id))
    except Exception as exc:
        log.warning(
            "mark_profile_pinned_failed user=%s message_id=%s error=%s",
            uid,
            message_id,
            sanitize_error(exc),
        )
        return None


async def _mark_profile_uncertain(s, uid, *, expected_topic_id, error, op_id=None, bounded=False):
    if not hasattr(s.db, "mark_profile_creation_uncertain"):
        return

    async def _call():
        try:
            await s.db.mark_profile_creation_uncertain(
                uid,
                expected_topic_id=expected_topic_id,
                error=error,
                op_id=op_id,
            )
        except TypeError:
            await s.db.mark_profile_creation_uncertain(
                uid,
                expected_topic_id=expected_topic_id,
                error=error,
            )

    try:
        if bounded:
            await asyncio.wait_for(asyncio.shield(_call()), timeout=2.0)
        else:
            await _call()
    except BaseException as exc:
        log.warning("mark_profile_uncertain_failed user=%s error=%s", uid, sanitize_error(exc))


async def _abort_profile_creation_intent_best_effort(s, uid, op_id, *, expected_topic_id):
    if not op_id or not hasattr(s.db, "abort_profile_creation_intent"):
        return
    try:
        await s.db.abort_profile_creation_intent(
            uid,
            op_id,
            expected_topic_id=expected_topic_id,
        )
    except Exception as exc:
        log.warning(
            "abort_profile_creation_intent_failed user=%s op_id=%s error=%s",
            uid,
            op_id,
            sanitize_error(exc),
        )


def _is_permanent_pin_error(exc) -> bool:
    if is_topic_closed(exc) or is_topic_definitively_missing(exc) or is_profile_message_missing(exc):
        return True
    if is_permission_error(exc):
        return True
    msg = normalized_telegram_error(exc)
    return any(
        term in msg
        for term in (
            "message to pin not found",
            "can t be pinned",
            "cannot be pinned",
            "cant be pinned",
            "chat can t be pinned",
        )
    )


async def _pin_profile_message(s, bot, uid, message_id, *, expected_topic_id):
    """Pin an existing profile message and persist completion independently of content hash.

    Returns a retry delay (seconds) on transient/rate-limit failures so profile_worker retries
    pinning under existing bounded retry rules without creating a duplicate profile message.
    """
    api_timeout = float(getattr(s.cfg, "telegram_api_call_timeout", 30.0))
    rate_limiter = getattr(s, "rate_limiter", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    if rate_limiter is not None:
        proceed = await rate_limiter.acquire("profile", shutdown_event, scope="group")
        if not proceed:
            return 15
    try:
        await asyncio.wait_for(
            bot.pin_chat_message(
                chat_id=s.cfg.group_id,
                message_id=int(message_id),
                disable_notification=True,
            ),
            timeout=api_timeout,
        )
        marked = await _mark_profile_pinned(s, uid, int(message_id), expected_topic_id=expected_topic_id)
        return 15 if marked is None else None
    except RetryAfter as exc:
        delay = retry_after_seconds(exc.retry_after)
        if rate_limiter:
            rate_limiter.note_retry_after(delay, scope="group")
        log.warning("telegram_rate_limited worker=profile op=pin_profile retry_seconds=%d", delay)
        return delay
    except TelegramError as exc:
        if is_not_modified(exc):
            marked = await _mark_profile_pinned(s, uid, int(message_id), expected_topic_id=expected_topic_id)
            return 15 if marked is None else None
        if _is_permanent_pin_error(exc):
            if rate_limiter and is_permission_error(exc):
                rate_limiter.note_error(exc)
            log.warning(
                "Profile pin permanently skipped user=%s message_id=%s: %s",
                uid,
                message_id,
                sanitize_error(exc),
            )
            return None
        if rate_limiter:
            rate_limiter.note_error(exc)
        log.warning("Profile pin failed user=%s message_id=%s: %s", uid, message_id, sanitize_error(exc))
        return 15
    except (asyncio.TimeoutError, TimeoutError) as exc:
        if rate_limiter:
            rate_limiter.note_issue("timeouts")
        log.info("Profile pin timed out user=%s message_id=%s: %s", uid, message_id, sanitize_error(exc))
        return 15


async def _mark_topic_uncertain_best_effort(s, uid, error, *, op_id=None, bounded=False):
    if not hasattr(s.db, "mark_topic_creation_uncertain"):
        return

    async def _call():
        try:
            await s.db.mark_topic_creation_uncertain(uid, error, op_id=op_id)
        except TypeError:
            await s.db.mark_topic_creation_uncertain(uid, error)

    try:
        if bounded:
            await asyncio.wait_for(asyncio.shield(_call()), timeout=2.0)
        else:
            await _call()
    except BaseException as exc:
        log.warning("mark_topic_uncertain_failed user=%s error=%s", uid, sanitize_error(exc))


async def _abort_topic_creation_intent_best_effort(s, uid, op_id):
    if not op_id or not hasattr(s.db, "abort_topic_creation_intent"):
        return
    try:
        await s.db.abort_topic_creation_intent(uid, op_id)
    except Exception as exc:
        log.warning(
            "abort_topic_creation_intent_failed user=%s op_id=%s error=%s",
            uid,
            op_id,
            sanitize_error(exc),
        )


async def _assign_topic_with_intent(s, uid, topic_id, *, title_cached, expected_op_id=None):
    try:
        res = await s.db.assign_topic(
            uid,
            topic_id,
            title_cached=title_cached,
            expected_op_id=expected_op_id,
        )
    except TypeError:
        try:
            res = await s.db.assign_topic(uid, topic_id, title_cached=title_cached)
        except TypeError:
            res = await s.db.assign_topic(uid, topic_id)
    return True if res is None else bool(res)


async def _update_profile_locked(s, bot, uid, *, row=None, parts=None):
    """Best-effort profile title & pinned message maintenance serialized by s.profile_lock(uid).

    Telegram API calls run OUTSIDE the support-critical s.lock(uid) using a snapshot read,
    and DB writes are conditionally fenced on expected_topic_id so stale profile refreshes
    never overwrite a newly recovered support topic mapping.

    Returns retry delay in seconds when a transient/rate-limit error should be retried
    later by profile_worker, or None when completed / no-op / awaiting reconciliation.
    """
    if row is None or parts is None:
        async with s.lock(uid):
            row = await s.db.user(uid)
            if not row or not row.get("topic_id"):
                return None
            parts = await s.db.profile_parts(uid)
    if not row or not row.get("topic_id"):
        return None

    expected_topic_id = int(row["topic_id"])
    api_timeout = float(getattr(s.cfg, "telegram_api_call_timeout", 30.0))
    rate_limiter = getattr(s, "rate_limiter", None)

    body = profile_text(row, *parts)
    body_hash = profile_content_hash(body)
    desired_title = topic_title(row)

    # 1. Topic title update (skip when cached title is unchanged).
    if row.get("topic_title_cached") != desired_title:
        try:
            await asyncio.wait_for(
                bot.edit_forum_topic(s.cfg.group_id, expected_topic_id, name=desired_title),
                timeout=api_timeout,
            )
            still_valid = await _save_profile_cache(
                s, uid, expected_topic_id=expected_topic_id, title_cached=desired_title
            )
            if still_valid is False:
                log.info("Discarded stale topic title cache write user=%s old_topic_id=%s", uid, expected_topic_id)
                return None
        except RetryAfter as exc:
            delay = retry_after_seconds(exc.retry_after)
            if rate_limiter:
                rate_limiter.note_retry_after(delay, scope="group")
            log.warning("telegram_rate_limited worker=profile op=edit_topic retry_seconds=%d", delay)
            return delay
        except TelegramError as exc:
            if is_not_modified(exc):
                still_valid = await _save_profile_cache(
                    s, uid, expected_topic_id=expected_topic_id, title_cached=desired_title
                )
                if still_valid is False:
                    return None
            elif is_topic_closed(exc) or is_topic_definitively_missing(exc):
                return None
            elif is_transient_network_error(exc):
                if rate_limiter:
                    rate_limiter.note_issue("timeouts")
                return 15
            else:
                if rate_limiter:
                    rate_limiter.note_error(exc)
                log.warning("Topic title update failed user=%s: %s", uid, sanitize_error(exc))
        except (asyncio.TimeoutError, TimeoutError) as exc:
            if rate_limiter:
                rate_limiter.note_issue("timeouts")
            log.info("Topic title update timed out user=%s: %s", uid, sanitize_error(exc))
            return 15

    # Stop before any profile mutation/creation while an unresolved creation intent exists.
    if row.get("profile_creation_uncertain") or row.get("profile_creation_op_id"):
        log.warning(
            "profile_creation_uncertain_blocked user_id=%s topic_id=%s op_id=%s action=await_reconcileprofile",
            uid,
            expected_topic_id,
            row.get("profile_creation_op_id"),
        )
        return None

    # 2. Pinned profile message update & independent pin recovery.
    pid = row.get("profile_message_id")
    pin_pending = bool(row.get("profile_pin_pending"))
    if pid:
        if row.get("profile_content_hash") == body_hash:
            if pin_pending:
                return await _pin_profile_message(
                    s, bot, uid, int(pid), expected_topic_id=expected_topic_id
                )
            return None
        try:
            await asyncio.wait_for(
                bot.edit_message_text(body, chat_id=s.cfg.group_id, message_id=int(pid)),
                timeout=api_timeout,
            )
            still_valid = await _save_profile_cache(
                s, uid, expected_topic_id=expected_topic_id, content_hash=body_hash
            )
            if still_valid is False:
                return None
            if pin_pending:
                return await _pin_profile_message(
                    s, bot, uid, int(pid), expected_topic_id=expected_topic_id
                )
            return None
        except RetryAfter as exc:
            delay = retry_after_seconds(exc.retry_after)
            if rate_limiter:
                rate_limiter.note_retry_after(delay, scope="group")
            log.warning("telegram_rate_limited worker=profile op=edit_profile retry_seconds=%d", delay)
            # Never create replacement profile messages during rate limits.
            return delay
        except TelegramError as exc:
            if is_not_modified(exc):
                still_valid = await _save_profile_cache(
                    s, uid, expected_topic_id=expected_topic_id, content_hash=body_hash
                )
                if still_valid is False:
                    return None
                if pin_pending:
                    return await _pin_profile_message(
                        s, bot, uid, int(pid), expected_topic_id=expected_topic_id
                    )
                return None
            if is_profile_message_missing(exc):
                # Definitively deleted/uneditable: fall through to create a replacement
                # while keeping the old profile_message_id until replacement succeeds.
                log.info("Profile message missing, recreating user=%s", uid)
            else:
                # Transient timeouts, read errors, bad gateway, or unknown errors:
                # preserve current profile_message_id and defer retry; never duplicate pins.
                if rate_limiter:
                    rate_limiter.note_error(exc)
                log.warning("Profile edit deferred user=%s: %s", uid, sanitize_error(exc))
                return 15
        except (asyncio.TimeoutError, TimeoutError) as exc:
            if rate_limiter:
                rate_limiter.note_issue("timeouts")
            log.info("Profile edit timed out user=%s: %s", uid, sanitize_error(exc))
            return 15

    # 3. Create new profile message (fresh topic or definitively missing original profile).
    # Persist a topic-fenced durable creation intent BEFORE calling Telegram send_message().
    op_id = None
    if hasattr(s.db, "begin_profile_creation_intent"):
        intent = await s.db.begin_profile_creation_intent(
            uid,
            expected_topic_id=expected_topic_id,
        )
        status = intent.get("status") if isinstance(intent, dict) else None
        if status == "stale_topic":
            log.info(
                "Skipped profile creation for stale topic user=%s old_topic_id=%s",
                uid,
                expected_topic_id,
            )
            return None
        if status != "created" or not intent.get("op_id"):
            log.warning(
                "profile_creation_uncertain_blocked user_id=%s topic_id=%s op_id=%s action=await_reconcileprofile",
                uid,
                expected_topic_id,
                intent.get("op_id") if isinstance(intent, dict) else None,
            )
            return None
        op_id = str(intent["op_id"])

    try:
        msg = await asyncio.wait_for(
            bot.send_message(
                chat_id=s.cfg.group_id,
                message_thread_id=expected_topic_id,
                text=body,
                disable_notification=True,
            ),
            timeout=api_timeout,
        )
    except asyncio.CancelledError:
        err_text = (
            f"Profile creation interrupted/cancelled (op={op_id})"
            if op_id
            else "Profile creation interrupted/cancelled"
        )
        await _mark_profile_uncertain(
            s,
            uid,
            expected_topic_id=expected_topic_id,
            error=err_text,
            op_id=op_id,
            bounded=True,
        )
        log.warning(
            "profile_creation_uncertain user_id=%s topic_id=%s op_id=%s reason=cancelled",
            uid,
            expected_topic_id,
            op_id,
        )
        raise
    except RetryAfter as exc:
        delay = retry_after_seconds(exc.retry_after)
        if rate_limiter:
            rate_limiter.note_retry_after(delay, scope="group")
        await _abort_profile_creation_intent_best_effort(
            s, uid, op_id, expected_topic_id=expected_topic_id
        )
        log.warning("telegram_rate_limited worker=profile op=send_profile retry_seconds=%d", delay)
        return delay
    except TelegramError as exc:
        if is_topic_closed(exc) or is_topic_definitively_missing(exc):
            await _abort_profile_creation_intent_best_effort(
                s, uid, op_id, expected_topic_id=expected_topic_id
            )
            return None
        if is_definitive_api_rejection(exc):
            await _abort_profile_creation_intent_best_effort(
                s, uid, op_id, expected_topic_id=expected_topic_id
            )
            if rate_limiter:
                rate_limiter.note_error(exc)
            log.warning("Profile creation failed user=%s: %s", uid, sanitize_error(exc))
            return None
        if rate_limiter:
            if is_ambiguous_send_error(exc) or is_transient_network_error(exc):
                rate_limiter.note_issue("timeouts")
            else:
                rate_limiter.note_error(exc)
        err_text = sanitize_error(exc)
        detail = f"Profile creation outcome uncertain (op={op_id}): {err_text}" if op_id else err_text
        await _mark_profile_uncertain(
            s,
            uid,
            expected_topic_id=expected_topic_id,
            error=detail,
            op_id=op_id,
        )
        log.warning(
            "profile_creation_uncertain user_id=%s topic_id=%s op_id=%s error=%s",
            uid,
            expected_topic_id,
            op_id,
            err_text,
        )
        # Stop automatic blind retries so duplicate pinned profiles are never created.
        return None
    except Exception as exc:
        if rate_limiter:
            if isinstance(exc, (asyncio.TimeoutError, TimeoutError)) or is_ambiguous_send_error(exc):
                rate_limiter.note_issue("timeouts")
            else:
                rate_limiter.note_error(exc)
        err_text = sanitize_error(exc)
        detail = f"Profile creation outcome uncertain (op={op_id}): {err_text}" if op_id else err_text
        await _mark_profile_uncertain(
            s,
            uid,
            expected_topic_id=expected_topic_id,
            error=detail,
            op_id=op_id,
        )
        log.warning(
            "profile_creation_uncertain user_id=%s topic_id=%s op_id=%s error=%s",
            uid,
            expected_topic_id,
            op_id,
            err_text,
        )
        return None

    created_msg_id = int(msg.message_id)
    try:
        saved = await _save_profile_id(
            s,
            uid,
            created_msg_id,
            content_hash=body_hash,
            expected_topic_id=expected_topic_id,
            expected_op_id=op_id,
            pin_pending=True,
        )
    except asyncio.CancelledError:
        detail = (
            f"Profile message {created_msg_id} created in Telegram (op={op_id}) but DB save was cancelled; "
            f"reply to message {created_msg_id} with /reconcileprofile {op_id or ''}".strip()
        )
        await _mark_profile_uncertain(
            s,
            uid,
            expected_topic_id=expected_topic_id,
            error=detail,
            op_id=op_id,
            bounded=True,
        )
        log.warning(
            "profile_creation_uncertain user_id=%s topic_id=%s message_id=%s op_id=%s reason=save_cancelled",
            uid,
            expected_topic_id,
            created_msg_id,
            op_id,
        )
        raise
    except Exception as exc:
        err_text = sanitize_error(exc)
        detail = (
            f"Profile message {created_msg_id} created in Telegram (op={op_id}) but DB save failed/uncertain: "
            f"{err_text}; reply to message {created_msg_id} with /reconcileprofile {op_id or ''}".strip()
        )
        # Durable creation intent remains in DB (even if this diagnostic update also fails),
        # preventing future worker executions from blindly sending duplicate profile messages.
        await _mark_profile_uncertain(
            s,
            uid,
            expected_topic_id=expected_topic_id,
            error=detail,
            op_id=op_id,
        )
        log.warning(
            "profile_creation_uncertain user_id=%s topic_id=%s message_id=%s op_id=%s error=%s",
            uid,
            expected_topic_id,
            created_msg_id,
            op_id,
            err_text,
        )
        return None

    if saved is False:
        # Topic mapping changed (or intent was reconciled) concurrently during send_message:
        # do not pin or overwrite the current mapping.
        log.info(
            "Discarded stale profile creation result user=%s old_topic_id=%s message_id=%s op_id=%s",
            uid,
            expected_topic_id,
            created_msg_id,
            op_id,
        )
        return None

    return await _pin_profile_message(
        s, bot, uid, created_msg_id, expected_topic_id=expected_topic_id
    )


async def refresh_profile(s, bot, uid):
    """Serialize per-customer profile maintenance independently from support topic locks."""
    async with s.profile_lock(uid):
        async with s.lock(uid):
            row = await s.db.user(uid)
            if not row or not row.get("topic_id"):
                return None
            parts = await s.db.profile_parts(uid)
        return await _update_profile_locked(s, bot, uid, row=row, parts=parts)


async def _create_topic_locked(s, bot, uid, row):
    """Create and persist a new customer forum topic under s.lock(uid).

    Persists a durable creation intent with a unique op_id BEFORE calling Telegram
    create_forum_topic(). Intent is cleared ONLY after successful transactional
    topic assignment or a definitive Telegram API rejection. Newly created topics
    are never automatically deleted when the database commit outcome is uncertain.
    """
    api_timeout = float(getattr(s.cfg, "telegram_api_call_timeout", 30.0))
    rate_limiter = getattr(s, "rate_limiter", None)
    title = topic_title(row)

    op_id = None
    if hasattr(s.db, "begin_topic_creation_intent"):
        intent = await s.db.begin_topic_creation_intent(
            uid,
            expected_topic_id=row.get("topic_id"),
        )
        status = intent.get("status") if isinstance(intent, dict) else None
        if status == "already_assigned" and intent.get("topic_id"):
            return int(intent["topic_id"])
        if status != "created" or not intent.get("op_id"):
            existing_op = intent.get("op_id") if isinstance(intent, dict) else None
            raise AmbiguousTopicCreationError(
                f"Forum topic creation for customer {uid} already has an unresolved intent"
                + (f" (op={existing_op})" if existing_op else "")
                + f"; reconcile with /reconciletopic {uid} <topic_id|recreate>"
            )
        op_id = str(intent["op_id"])

    try:
        topic = await asyncio.wait_for(
            bot.create_forum_topic(chat_id=s.cfg.group_id, name=title),
            timeout=api_timeout,
        )
    except asyncio.CancelledError:
        err_text = (
            f"Topic creation interrupted/cancelled (op={op_id})"
            if op_id
            else "Topic creation interrupted/cancelled"
        )
        await _mark_topic_uncertain_best_effort(s, uid, err_text, op_id=op_id, bounded=True)
        log.warning("topic_recovery_failed topic_id=uncertain reason=cancelled op_id=%s", op_id)
        raise
    except RetryAfter as exc:
        delay = retry_after_seconds(exc.retry_after)
        if rate_limiter:
            rate_limiter.note_retry_after(delay, scope="group")
        await _abort_topic_creation_intent_best_effort(s, uid, op_id)
        log.warning("telegram_rate_limited worker=support op=create_topic retry_seconds=%d", delay)
        raise
    except Exception as exc:
        if is_definitive_api_rejection(exc):
            if rate_limiter:
                rate_limiter.note_error(exc)
            await _abort_topic_creation_intent_best_effort(s, uid, op_id)
            raise
        if rate_limiter:
            if is_ambiguous_send_error(exc) or is_transient_network_error(exc):
                rate_limiter.note_issue("timeouts")
            else:
                rate_limiter.note_error(exc)
        err_text = sanitize_error(exc)
        detail = f"Topic creation outcome uncertain (op={op_id}): {err_text}" if op_id else err_text
        await _mark_topic_uncertain_best_effort(s, uid, detail, op_id=op_id)
        log.warning(
            "topic_recovery_failed topic_id=uncertain reason=ambiguous_create op_id=%s error=%s",
            op_id,
            err_text,
        )
        raise AmbiguousTopicCreationError(
            f"Forum topic creation outcome uncertain for customer {uid}"
            + (f" (op={op_id})" if op_id else "")
            + f"; reconcile with /reconciletopic {uid} <topic_id|recreate> ({err_text})",
            cause=exc,
        ) from exc

    topic_id = int(topic.message_thread_id)
    try:
        saved = await _assign_topic_with_intent(
            s,
            uid,
            topic_id,
            title_cached=title,
            expected_op_id=op_id,
        )
    except asyncio.CancelledError:
        detail = (
            f"Topic {topic_id} created in Telegram (op={op_id}) but DB assignment was cancelled; "
            f"reconcile with /reconciletopic {uid} {topic_id}"
        )
        # Never automatically delete a newly created topic when DB commit outcome is uncertain.
        await _mark_topic_uncertain_best_effort(s, uid, detail, op_id=op_id, bounded=True)
        log.warning(
            "topic_assignment_uncertain user_id=%s topic_id=%s op_id=%s reason=cancelled",
            uid,
            topic_id,
            op_id,
        )
        raise
    except Exception as exc:
        err_text = sanitize_error(exc)
        detail = (
            f"Topic {topic_id} created in Telegram (op={op_id}) but DB commit failed/uncertain: {err_text}; "
            f"reconcile with /reconciletopic {uid} {topic_id}"
        )
        # Do NOT call bot.delete_forum_topic(): the DB transaction may have committed before
        # the connection broke, and deleting the topic would destroy a valid customer mapping.
        await _mark_topic_uncertain_best_effort(s, uid, detail, op_id=op_id)
        log.warning(
            "topic_assignment_uncertain user_id=%s topic_id=%s op_id=%s error=%s",
            uid,
            topic_id,
            op_id,
            err_text,
        )
        raise AmbiguousTopicCreationError(detail, cause=exc) from exc

    if saved is False:
        detail = (
            f"Topic {topic_id} created in Telegram (op={op_id}) after intent was already reconciled or changed; "
            f"verify customer {uid} mapping with /reconciletopic"
        )
        log.warning(
            "topic_assignment_fenced user_id=%s topic_id=%s op_id=%s",
            uid,
            topic_id,
            op_id,
        )
        raise AmbiguousTopicCreationError(detail)

    await schedule_profile_refresh(s, uid)
    log.info("Created support topic topic_id=%s op_id=%s", topic_id, op_id)
    return topic_id


async def _recover_topic_locked(s, bot, uid, row):
    """Reopen a closed topic or recreate ONLY when definitively missing, under s.lock(uid)."""
    api_timeout = float(getattr(s.cfg, "telegram_api_call_timeout", 30.0))
    rate_limiter = getattr(s, "rate_limiter", None)
    tid = int(row["topic_id"])
    log.info("topic_recovery_started topic_id=%s", tid)
    try:
        await asyncio.wait_for(
            bot.reopen_forum_topic(chat_id=s.cfg.group_id, message_thread_id=tid),
            timeout=api_timeout,
        )
    except RetryAfter as exc:
        delay = retry_after_seconds(exc.retry_after)
        if rate_limiter:
            rate_limiter.note_retry_after(delay, scope="group")
        log.warning("telegram_rate_limited worker=support op=reopen_topic retry_seconds=%d", delay)
        log.warning("topic_recovery_failed topic_id=%s reason=rate_limited", tid)
        raise
    except TelegramError as exc:
        if is_not_modified(exc) or is_not_closed(exc):
            pass
        elif is_topic_definitively_missing(exc):
            if row.get("topic_creation_uncertain") or row.get("topic_creation_op_id"):
                raise AmbiguousTopicCreationError(
                    f"Replacement topic creation for customer {uid} is uncertain; "
                    f"reconcile with /reconciletopic {uid} <topic_id|recreate>"
                )
            new_tid = await _create_topic_locked(s, bot, uid, row)
            log.info("topic_recovery_completed old_topic_id=%s new_topic_id=%s action=recreated", tid, new_tid)
            return new_tid
        else:
            # Rate limits, timeouts, permissions, or unknown Telegram errors MUST NOT recreate topics.
            if rate_limiter:
                rate_limiter.note_error(exc)
            log.warning("topic_recovery_failed topic_id=%s error=%s", tid, sanitize_error(exc))
            raise
    except (asyncio.TimeoutError, TimeoutError) as exc:
        if rate_limiter:
            rate_limiter.note_issue("timeouts")
        log.warning("topic_recovery_failed topic_id=%s error=%s", tid, sanitize_error(exc))
        raise

    await s.db.mark_topic(uid, "open")
    log.info("topic_recovery_completed topic_id=%s action=reopened", tid)
    return tid


async def ensure_support_topic(s, bot, uid, *, force_recover=False):
    """Dedicated support topic resolver; never nests non-reentrant State.lock()."""
    async with s.lock(uid):
        row = await s.db.user(uid)
        if not row:
            return None
        if row.get("is_blocked"):
            raise BlockedCustomer(f"Customer {uid} is blocked")
        if row.get("topic_creation_uncertain") or row.get("topic_creation_op_id"):
            op_id = row.get("topic_creation_op_id")
            raise AmbiguousTopicCreationError(
                f"Forum topic creation for customer {uid} is uncertain"
                + (f" (op={op_id})" if op_id else "")
                + f"; reconcile with /reconciletopic {uid} <topic_id|recreate>"
            )
        if row.get("topic_id"):
            if force_recover or row.get("topic_status") == "closed":
                return await _recover_topic_locked(s, bot, uid, row)
            return int(row["topic_id"])
        log.info("topic_recovery_started topic_id=none action=create")
        try:
            new_tid = await _create_topic_locked(s, bot, uid, row)
        except Exception as exc:
            log.warning("topic_recovery_failed topic_id=none error=%s", sanitize_error(exc))
            raise
        log.info("topic_recovery_completed topic_id=%s action=created", new_tid)
        return new_tid


async def recover_after_delivery(s, bot, uid):
    """Recover a closed or definitively deleted customer support topic during delivery."""
    return await ensure_support_topic(s, bot, uid, force_recover=True)


async def get_topic(user, context, game=None, source=None, bonus=None):
    """Upsert customer metadata, resolve support topic, and schedule background profile sync."""
    s = state(context)
    try:
        row = await s.db.upsert_user(
            user,
            game=game,
            source=source,
            bonus=bonus,
            clear_bot_blocked=True,
        )
    except TypeError:
        row = await s.db.upsert_user(user, game=game, source=source, bonus=bonus)
    if row.get("is_blocked"):
        raise BlockedCustomer(f"Customer {user.id} is blocked")
    tid = await ensure_support_topic(s, context.bot, user.id)
    if game or source or bonus or not row.get("profile_message_id") or row.get("profile_pin_pending"):
        await schedule_profile_refresh(s, user.id)
    return tid


async def deliver_job(application, s, job) -> DeliveryResult:
    """Deliver a single outbox job using the dedicated support topic resolver."""
    return await _worker_deliver_job(
        application,
        s,
        job,
        ensure_topic_fn=ensure_support_topic,
    )


async def retention_worker(application, s):
    if not s.cfg.retention_days:
        return
    tracker = getattr(s, "worker_tracker", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    if tracker:
        tracker.mark_state("retention", "running")
    try:
        while not (shutdown_event and shutdown_event.is_set()):
            try:
                for row in await s.db.old_customers(s.cfg.retention_days):
                    if shutdown_event and shutdown_event.is_set():
                        break
                    try:
                        if row["topic_id"]:
                            await application.bot.delete_forum_topic(
                                chat_id=s.cfg.group_id,
                                message_thread_id=int(row["topic_id"]),
                            )
                        await s.db.delete_user(row["user_id"])
                    except TelegramError as exc:
                        if is_topic_definitively_missing(exc):
                            await s.db.delete_user(row["user_id"])
                        else:
                            # Fail closed: don't delete DB customer metadata while forum copies remain.
                            log.warning("Retention topic deletion failed: %s", sanitize_error(exc))
                    except Exception as exc:
                        log.warning("Retention DB cleanup failed: %s", sanitize_error(exc))
                if shutdown_event:
                    try:
                        await asyncio.wait_for(shutdown_event.wait(), timeout=24 * 3600)
                        break
                    except asyncio.TimeoutError:
                        pass
                else:
                    await asyncio.sleep(24 * 3600)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Retention cycle error: %s", sanitize_error(exc))
                if shutdown_event:
                    try:
                        await asyncio.wait_for(shutdown_event.wait(), timeout=3600)
                        break
                    except asyncio.TimeoutError:
                        pass
                else:
                    await asyncio.sleep(3600)
    finally:
        if tracker:
            tracker.mark_state("retention", "stopped")


async def enqueue_incoming(s, uid, direction, message):
    jid = await s.db.outbox_enqueue(uid, direction, message.chat.id, message.message_id)
    if jid:
        if direction in SUPPORT_DIRECTIONS:
            s.support_wakeup.set()
            log.info("support_message_queued job_id=%s direction=%s", jid, direction)
        elif direction in NOTIFICATION_DIRECTIONS:
            s.broadcast_wakeup.set()
    return jid


async def _reject_blocked(update, context):
    user = update.effective_user
    if not user:
        return False
    customer = await state(context).db.user(user.id)
    if customer and customer.get("is_blocked"):
        notice = "⛔ Your support access is currently blocked. Contact the support team to request a review."
        if update.callback_query:
            await update.callback_query.answer(notice, show_alert=True)
        elif update.effective_message:
            await update.effective_message.reply_text(notice)
        return True
    return False


async def customer_start(update, context):
    """Register customer for support without auto-enrolling promotional consent."""
    if not in_private(update):
        return
    if await _reject_blocked(update, context):
        return
    user = update.effective_user
    game = parse_game(context.args or [])
    source = parse_source(context.args or [])
    s = state(context)
    try:
        try:
            row = await s.db.upsert_user(
                user,
                game=game,
                source=source,
                clear_bot_blocked=True,
            )
        except TypeError:
            row = await s.db.upsert_user(user, game=game, source=source)
        if row.get("is_blocked"):
            await update.message.reply_text(
                "⛔ Your support access is currently blocked. Contact the support team to request a review."
            )
            return
    except Exception as exc:
        log.error("Customer start persistence failed: %s", sanitize_error(exc))
        await update.message.reply_text("⚠️ Support is temporarily unavailable. Please try again shortly.")
        return

    # Best-effort topic preparation; support delivery worker will recover/create if Telegram is busy.
    try:
        await ensure_support_topic(s, context.bot, user.id)
        if game or source or not row.get("profile_message_id"):
            await schedule_profile_refresh(s, user.id)
    except BlockedCustomer:
        return
    except Exception as exc:
        log.warning("Deferred topic creation on /start: %s", sanitize_error(exc))

    if game:
        await update.message.reply_text(
            f"👋 Welcome to {BRAND} Support!\n🎮 Game selected: {game}\nSend your message below."
        )
    else:
        await update.message.reply_text(
            f"👋 Welcome to {BRAND} Support!\n🎁 Choose your bonus:",
            reply_markup=bonus_keyboard(),
        )


async def help_command(update, context):
    if not in_private(update):
        return
    await update.message.reply_text(
        f"{BRAND} SUPPORT\n"
        "/start — Begin support\n"
        "/games — Choose a game\n"
        "/support — Contact staff\n"
        "/optin — Turn on optional updates\n"
        "/optout — Turn off optional updates (keeps support active)\n"
        "/privacy — Privacy policy\n"
        "/delete_data — Request account deletion\n"
        "Or simply send a message here."
    )


async def game_list(update, context):
    if not in_private(update):
        return
    if await _reject_blocked(update, context):
        return
    s = state(context)
    try:
        await s.db.upsert_user(update.effective_user, clear_bot_blocked=True)
    except TypeError:
        await s.db.upsert_user(update.effective_user)
    await update.message.reply_text("🎮 Choose your game:", reply_markup=game_keyboard())


async def support(update, context):
    if not in_private(update):
        return
    if await _reject_blocked(update, context):
        return
    s = state(context)
    try:
        await s.db.upsert_user(update.effective_user, clear_bot_blocked=True)
    except TypeError:
        await s.db.upsert_user(update.effective_user)
    await update.message.reply_text(
        "💬 Send your message here. You can also choose a game:",
        reply_markup=game_keyboard(),
    )


async def customer_choice(update, context):
    query = update.callback_query
    if not query or not in_private(update):
        return
    if await _reject_blocked(update, context):
        return
    await query.answer()
    s = state(context)
    u = update.effective_user
    if query.data.startswith("bonus:"):
        bonus = BONUS_OPTIONS.get(query.data[6:])
        if not bonus:
            await query.message.reply_text("Invalid bonus selection.")
            return
        try:
            row = await s.db.upsert_user(u, bonus=bonus, clear_bot_blocked=True)
        except TypeError:
            row = await s.db.upsert_user(u, bonus=bonus)
        if row.get("topic_id"):
            await schedule_profile_refresh(s, u.id)
        await query.message.reply_text(f"✅ {bonus} selected. Choose a game:", reply_markup=game_keyboard())
    elif query.data.startswith("game:"):
        game = parse_game([query.data[5:]])
        if not game:
            await query.message.reply_text("Invalid game selection.")
            return
        try:
            row = await s.db.upsert_user(u, game=game, clear_bot_blocked=True)
        except TypeError:
            row = await s.db.upsert_user(u, game=game)
        if row.get("topic_id"):
            await schedule_profile_refresh(s, u.id)
        await query.message.reply_text(f"✅ {game} selected. Send your message here.")


async def customer_message(update, context):
    """Durably persist incoming customer message reference BEFORE any Telegram topic API calls."""
    if not in_private(update) or not update.message:
        return
    if await _reject_blocked(update, context):
        return
    s = state(context)
    user = update.effective_user
    message = update.message
    try:
        result = await s.db.register_and_enqueue_incoming(
            user=user,
            source_chat_id=message.chat.id,
            source_message_id=message.message_id,
        )
        status = result["status"] if isinstance(result, dict) else result
        if status == "blocked":
            await message.reply_text(
                "⛔ Your support access is currently blocked. Contact the support team to request a review."
            )
            return
        if status == "duplicate":
            log.info("Duplicate customer update ignored msg_id=%s", message.message_id)
            return
        job_id = result.get("job_id") if isinstance(result, dict) else None
        s.support_wakeup.set()
        log.info("support_message_queued job_id=%s direction=customer", job_id)
    except Exception as exc:
        log.error("Customer message persistence failed: %s", sanitize_error(exc))
        await message.reply_text("⚠️ Your message could not be saved. Please try again.")


async def group_message(update, context):
    s = state(context)
    msg = update.message
    if not msg or not in_group(update, s) or not msg.from_user or msg.from_user.is_bot:
        return
    if not await staff_access(update, context):
        log.warning("Ignored unauthorized group message from id=%s", msg.from_user.id)
        return
    tid = msg.message_thread_id
    if not tid or tid == 1:
        return
    row = await s.db.by_topic(tid)
    if not row:
        return
    uid = int(row["user_id"])
    try:
        await enqueue_incoming(s, uid, "staff", msg)
    except Exception as exc:
        log.error("Could not queue staff message id=%s: %s", msg.message_id, sanitize_error(exc))
        await msg.reply_text("⚠️ Message NOT queued; please retry.")
        return

    # Capture game account username from outbound staff templates.
    # Never write plaintext passwords; encrypt only when explicitly enabled and keyed.
    account = parse_account_template(msg.text or msg.caption or "")
    if account:
        try:
            password_encrypted = None
            secret_note = "password not stored (persistent credential storage disabled)"
            vault = getattr(s, "vault", None)
            if account.password and vault and vault.storage_enabled:
                if vault.can_store_secrets:
                    password_encrypted = vault.encrypt(account.password)
                    secret_note = "credential encrypted at rest"
                else:
                    secret_note = "password NOT stored (encryption key missing; failed closed)"

            duplicates = await s.db.set_account(
                uid,
                account.game,
                account.username,
                msg.from_user.id,
                password_encrypted=password_encrypted,
                source_chat=msg.chat.id,
                source_message=msg.message_id,
            )
            if duplicates is not None:
                await schedule_profile_refresh(s, uid)
                acknowledgement = f"✅ Auto-saved {account.game}: {account.username} ({secret_note})"
                if duplicates:
                    acknowledgement += "\n⚠️ Another customer has the same game account."
                await msg.reply_text(acknowledgement)
        except Exception as exc:
            log.error("Account auto-save failed group_message_id=%s: %s", msg.message_id, sanitize_error(exc))
            await msg.reply_text(
                "⚠️ Account message queued, but automatic account saving failed. You can retry with /setaccount."
            )


async def show_profile(update, context):
    row = await topic_customer(update, context)
    if not row:
        return
    s = state(context)
    parts = await s.db.profile_parts(row["user_id"])
    await update.message.reply_text(profile_text(row, *parts))


async def edit_profile(update, context, action):
    row = await topic_customer(update, context, owner_only=(action == "deposit"))
    if not row:
        return
    s = state(context)
    args = context.args or []
    uid = int(row["user_id"])
    actor = update.effective_user.id
    try:
        if action == "setaccount":
            raw = " ".join(args).strip()
            fields = [v.strip() for v in raw.split("|")] if "|" in raw else args
            if len(fields) not in (2, 3) or not all(fields):
                raise ValueError(
                    "Usage: /setaccount <Game> <username> OR /setaccount <Game Name> | <username>"
                )
            game = normalize_game(fields[0])
            account = safe_username(fields[1])
            supplied_password = fields[2] if len(fields) == 3 else None
            password_encrypted = None
            secret_suffix = ""
            if supplied_password is not None:
                if len(supplied_password) > 256 or any(ord(c) < 32 for c in supplied_password):
                    raise ValueError("Password must contain 1-256 printable characters")
                vault = getattr(s, "vault", None)
                if vault and vault.storage_enabled:
                    if not vault.can_store_secrets:
                        await update.message.reply_text(
                            "⛔ Credential encryption key is not configured. Refusing plaintext password storage. "
                            "Save username only with /setaccount <Game> <username>."
                        )
                        return
                    password_encrypted = vault.encrypt(supplied_password)
                    secret_suffix = " (credential stored encrypted)"
                else:
                    secret_suffix = " (password not stored; persistent credential storage is disabled)"

            duplicates = await s.db.set_account(
                uid,
                game,
                account,
                actor,
                password_encrypted=password_encrypted,
            )
            message = f"✅ Saved {game} account: {account}{secret_suffix}"
            if duplicates:
                message += f"\n⚠️ Same game account is linked to customer IDs: {', '.join(map(str, duplicates))}"
        elif action == "delaccount":
            if not args:
                raise ValueError("Usage: /delaccount <Game Name>")
            game = normalize_game(" ".join(args))
            if not await s.db.delete_account(uid, game, actor):
                await update.message.reply_text("Account was not found.")
                return
            message = f"✅ Removed saved {game} account."
        elif action in ("label", "unlabel"):
            if not args:
                raise ValueError(f"Usage: /{action} <any label text> — e.g. /label High Roller")
            custom = " ".join(args)
            label = normalize_label(custom)
            await s.db.set_label(uid, label, actor, remove=(action == "unlabel"), display=custom)
            message = f'✅ Label {custom.strip()} {"removed" if action == "unlabel" else "saved"}.'
        elif action == "note":
            body = " ".join(args).strip()
            if not body or len(body) > 500:
                raise ValueError("Usage: /note <text> (maximum 500 characters)")
            await s.db.note(uid, body, actor)
            message = "✅ Staff note saved (visible only to authorized staff)."
        elif action == "status":
            if not args:
                raise ValueError("Usage: /status <any status name>")
            value = normalize_workflow(" ".join(args))
            await s.db.workflow(uid, value, actor)
            message = f"✅ Workflow status updated: {value}"
        elif action == "assign":
            if len(args) != 1 or (args[0].lower() != "none" and not args[0].isdigit()):
                raise ValueError("Usage: /assign <authorized_staff_id|none>")
            staff_id = None if args[0].lower() == "none" else int(args[0])
            if staff_id and staff_id not in s.roles and staff_id not in s.cfg.owner_ids:
                raise ValueError("That ID is not an active authorized staff member.")
            await s.db.assign(uid, staff_id, actor)
            message = f'✅ Assigned to {staff_id or "nobody"}.'
        elif action == "deposit":
            if len(args) != 2:
                raise ValueError("Usage: /deposit <amount> <unique_reference>")
            amount = Decimal(args[0])
            ref = short(args[1], 100)
            if not amount.is_finite() or amount <= 0 or amount > 100000000 or len(ref) < 3:
                raise ValueError("Enter positive amount and a reference (at least 3 characters).")
            await s.db.deposit(uid, amount, ref, actor)
            message = (
                f"✅ Staff-entered payment record saved: ${amount:.2f}, ref {ref}.\n"
                "💰 Depositor label added automatically. This is not automatic payment verification."
            )
        else:
            raise ValueError("Unknown edit command")
    except (ValueError, InvalidOperation) as exc:
        await update.message.reply_text(f"⚠️ {exc}")
        return
    except IntegrityError:
        await update.message.reply_text("⚠️ Database rejected this value (possibly duplicate payment reference).")
        return
    await schedule_profile_refresh(s, uid)
    await update.message.reply_text(message)


async def cmd_setaccount(u, c):
    await edit_profile(u, c, "setaccount")


async def cmd_delaccount(u, c):
    await edit_profile(u, c, "delaccount")


async def cmd_label(u, c):
    await edit_profile(u, c, "label")


async def cmd_unlabel(u, c):
    await edit_profile(u, c, "unlabel")


async def cmd_note(u, c):
    await edit_profile(u, c, "note")


async def cmd_status(u, c):
    await edit_profile(u, c, "status")


async def cmd_assign(u, c):
    await edit_profile(u, c, "assign")


async def cmd_deposit(u, c):
    await edit_profile(u, c, "deposit")


async def set_customer_block(update, context, blocked):
    """Block or unblock an existing customer from their topic or by Telegram ID."""
    if not await authorize(update, context):
        return
    s = state(context)
    args = list(context.args or [])
    uid = None
    if args and args[0].isdigit() and int(args[0]) > 0:
        uid = int(args.pop(0))
    else:
        mid = update.effective_message.message_thread_id
        if mid and mid != 1:
            mapped = await s.db.by_topic(mid)
            if mapped:
                uid = int(mapped["user_id"])
    if not uid:
        await update.message.reply_text(
            "Usage in a customer topic: /block [reason] or /unblock\n"
            "Anywhere in support group: /block <telegram_id> [reason]"
        )
        return
    row = await s.db.user(uid)
    if not row:
        await update.message.reply_text(f"Customer {uid} not found in this bot.")
        return
    reason = " ".join(args).strip()[:250]
    if bool(row.get("is_blocked")) == blocked:
        await update.message.reply_text(f'ℹ️ Customer {uid} is already {"blocked" if blocked else "unblocked"}.')
        return
    ok = await s.db.set_blocked(uid, blocked, update.effective_user.id, reason)
    if not ok:
        await update.message.reply_text("Could not update the customer. Please retry.")
        return
    await schedule_profile_refresh(s, uid)
    await update.message.reply_text(
        f'{"⛔ Blocked" if blocked else "✅ Unblocked"} customer {uid}. '
        + (
            "New inbound messages and queued outgoing deliveries are disabled."
            if blocked
            else "Support messaging can resume."
        )
        + (f"\nReason: {reason}" if reason else "")
    )


async def block_customer(update, context):
    await set_customer_block(update, context, True)


async def unblock_customer(update, context):
    await set_customer_block(update, context, False)


async def show_accounts(update, context):
    """Display saved game account usernames only; never disclose passwords in shared topics."""
    row = await topic_customer(update, context)
    if not row:
        return
    accounts = await state(context).db.account_details(int(row["user_id"]))
    if not accounts:
        await update.message.reply_text("No game accounts saved yet.")
        return
    lines = ["🔐 SAVED GAME ACCOUNTS — " + short(row["name"], 60)]
    for a in accounts:
        if a.get("has_encrypted_secret"):
            secret_state = "Protected (encrypted; not displayed in shared topic)"
        elif a.get("has_legacy_plaintext"):
            secret_state = "Legacy record (hidden in shared topic; migration required)"
        else:
            secret_state = "Not stored"
        lines += [
            f"\n🎮 {a['game']}",
            f"👤 Username: {a['account_username']}",
            f"🔑 Credential status: {secret_state}",
        ]
    lines.append("\nℹ️ Use /resetsecret <Game> to clear stored credentials and issue a password reset.")
    await update.message.reply_text("\n".join(lines)[:3950])


async def reset_account_secret_cmd(update, context):
    """Clear stored credential metadata for a game account while preserving the username."""
    row = await topic_customer(update, context)
    if not row:
        return
    args = context.args or []
    if not args:
        await update.message.reply_text("Usage: /resetsecret <Game Name>")
        return
    try:
        game = normalize_game(" ".join(args))
    except ValueError as exc:
        await update.message.reply_text(f"⚠️ {exc}")
        return
    cleared = await state(context).db.reset_account_secret(
        int(row["user_id"]),
        game,
        update.effective_user.id,
    )
    if not cleared:
        await update.message.reply_text("Account was not found.")
        return
    await update.message.reply_text(
        f"✅ Cleared stored credential for {cleared['game']} ({cleared['account_username']}). "
        "Please issue a fresh password reset directly with the customer."
    )


async def recover_secret_cmd(update, context):
    """Audited private-chat-only legacy credential recovery for separately authorized admins."""
    if not in_private(update) or not update.effective_message:
        return
    s = state(context)
    if not is_credential_admin(update, s):
        await update.effective_message.reply_text(
            "⛔ Not authorized for credential recovery. Requires explicit CREDENTIAL_ADMIN_IDS or credential_admin role."
        )
        return
    vault = getattr(s, "vault", None)
    if not vault or not vault.has_valid_key:
        await update.effective_message.reply_text(
            "⛔ Credential encryption key is not configured. Recovery failed closed."
        )
        return
    args = context.args or []
    if len(args) < 2 or not args[0].isdigit():
        await update.effective_message.reply_text("Usage (private chat only): /recoversecret <customer_id> <Game Name>")
        return
    uid = int(args[0])
    try:
        game = normalize_game(" ".join(args[1:]))
    except ValueError as exc:
        await update.effective_message.reply_text(f"⚠️ {exc}")
        return
    record = await s.db.account_secret_for_recovery(uid, game, update.effective_user.id)
    if not record:
        await update.effective_message.reply_text("No matching game account found.")
        return
    encrypted = record.get("account_password_encrypted")
    if not encrypted:
        await update.effective_message.reply_text(
            f"ℹ️ {record['game']} ({record['account_username']}) has no encrypted credential stored. "
            "Run the authorized legacy migration procedure or perform a password reset."
        )
        return
    try:
        decrypted = vault.decrypt(encrypted)
    except SecretStorageError as exc:
        await update.effective_message.reply_text(f"⛔ Decryption failed closed: {exc}")
        return
    await update.effective_message.reply_text(
        f"🔐 AUDITED CREDENTIAL RECOVERY\n"
        f"🆔 Customer: {uid}\n"
        f"🎮 Game: {record['game']}\n"
        f"👤 Username: {record['account_username']}\n"
        f"🔑 Credential: {decrypted}\n"
        "⚠️ Do not paste credentials into shared staff topics. Rotate/reset after use."
    )


async def find_account(update, context):
    if not await authorize(update, context):
        return
    if not (context.args or []):
        await update.message.reply_text("Usage: /findaccount <game_username>")
        return
    term = " ".join(context.args).strip().lstrip("@")
    matches = await state(context).db.find_account(term)
    if not matches:
        await update.message.reply_text("No saved account matches.")
        return
    lines = [f"🔎 {short(term, 80)} — saved account matches:"]
    for r in matches:
        lines.append(
            f'{r["game"]}: {r["account_username"]} | {short(r["name"], 50)} (ID {r["user_id"]}, topic {r["topic_id"]})'
        )
    await update.message.reply_text("\n".join(lines)[:3950])


async def show_history(update, context):
    row = await topic_customer(update, context)
    if not row:
        return
    records = await state(context).db.history(row["user_id"])
    content = "\n".join(
        f'{x["created_at"]:%Y-%m-%d %H:%M} | {x["action"]} | staff {x["actor_id"]}: {short(x["detail"], 80)}'
        for x in records
    )
    await update.message.reply_text("📜 CUSTOMER CHANGES\n" + (content or "No changes recorded yet."))


async def close_topic(update, context):
    row = await topic_customer(update, context)
    if not row:
        return
    s = state(context)
    uid = int(row["user_id"])
    tid = int(row["topic_id"])
    async with s.lock(uid):
        await update.message.reply_text("✅ Closing topic. New customer messages will reopen it.")
        try:
            await context.bot.close_forum_topic(chat_id=s.cfg.group_id, message_thread_id=tid)
        except TelegramError as exc:
            if not is_not_modified(exc):
                await update.message.reply_text(f"⚠️ Could not close Telegram topic: {sanitize_error(exc, 150)}")
                return
        await s.db.mark_topic(uid, "closed")
    try:
        await context.bot.send_message(
            chat_id=uid,
            text=f"✅ Your {BRAND} support chat has been closed. Send a message anytime to reopen it.",
        )
    except TelegramError:
        pass


async def stats(update, context):
    if not await authorize(update, context):
        return
    main, games, labels = await state(context).db.stats()
    lines = (
        [
            f"📊 {BRAND} Statistics",
            f'Total: {main["total"]} | New today: {main["today"]} | Open topics: {main["open"]}',
            "\nGames:",
        ]
        + [f'{x["game"]}: {x["c"]}' for x in games]
        + ["\nPrimary labels:"]
        + [f'{x["primary_label"]}: {x["c"]}' for x in labels]
    )
    await update.message.reply_text("\n".join(lines))


def _fmt_age(seconds) -> str:
    if seconds is None:
        return "0s (none pending)"
    sec = max(0, int(round(float(seconds))))
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        return f"{sec // 60}m {sec % 60}s"
    return f"{sec // 3600}h {(sec % 3600) // 60}m"


def _fmt_seconds(val) -> str:
    if val is None:
        return "n/a"
    return f"{float(val):.2f}s"


def _fmt_ts(ts) -> str:
    if ts is None:
        return "n/a"
    if isinstance(ts, datetime):
        return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    return str(ts)


def _fmt_worker_state(workers: dict, key: str) -> str:
    entry = workers.get(key)
    if not entry:
        return "not started"
    st = entry.get("state", "unknown")
    hb = entry.get("last_heartbeat")
    if isinstance(hb, datetime):
        age = max(0, int((datetime.now(timezone.utc) - hb).total_seconds()))
        return f"{st} (heartbeat {age}s ago)"
    return st


async def health(update, context):
    """Operational diagnostics for support queues, worker health, DB status, and transport latency."""
    if not await authorize(update, context, owner_only=True):
        return
    s = state(context)
    metrics = await s.db.queue_health_metrics()
    db_status = await s.db.ping() if hasattr(s.db, "ping") else {"ok": True, "latency_ms": None}
    tracker_snap = s.worker_tracker.snapshot() if getattr(s, "worker_tracker", None) else {"workers": {}}
    workers = tracker_snap.get("workers", {})
    issues = s.rate_limiter.recent_issues() if getattr(s, "rate_limiter", None) else {}

    cs = metrics["customer_support"]
    sr = metrics["staff_reply"]
    nq = metrics["notification"]
    mq = metrics["mirror"]
    warn_threshold = float(getattr(s.cfg, "support_queue_warn_seconds", 30.0))
    cs_warn = (
        " ⚠️ EXCEEDS THRESHOLD"
        if cs["oldest_pending_seconds"] is not None and cs["oldest_pending_seconds"] >= warn_threshold
        else ""
    )
    sr_warn = (
        " ⚠️ EXCEEDS THRESHOLD"
        if sr["oldest_pending_seconds"] is not None and sr["oldest_pending_seconds"] >= warn_threshold
        else ""
    )

    db_line = (
        f"Connected ({db_status['latency_ms']}ms)"
        if db_status.get("ok") and db_status.get("latency_ms") is not None
        else ("Connected" if db_status.get("ok") else f"ERROR: {db_status.get('error', 'unreachable')}")
    )

    lines = [
        "SUPPORT SYSTEM HEALTH",
        "",
        "Customer support queue:",
        f"Pending: {cs['pending']}",
        f"Processing: {cs['processing']}",
        f"Failed: {cs['failed']}",
        f"Uncertain: {cs['uncertain']}",
        f"Oldest pending age: {_fmt_age(cs['oldest_pending_seconds'])}{cs_warn}",
        "",
        "Staff reply queue:",
        f"Pending: {sr['pending']}",
        f"Oldest pending age: {_fmt_age(sr['oldest_pending_seconds'])}{sr_warn}",
        "",
        "Notification queue:",
        f"Pending: {nq['pending']}",
        f"Processing: {nq['processing']}",
        "",
        "Staff copy queue:",
        f"Pending: {mq['pending']}",
        f"Failed: {mq['failed']}",
        f"Skipped: {mq['skipped']}",
        "",
        "Workers:",
        f"Support worker: {_fmt_worker_state(workers, 'support')}",
        f"Notification worker: {_fmt_worker_state(workers, 'notification')}",
        f"Mirror worker: {_fmt_worker_state(workers, 'mirror')}",
        f"Profile worker: {_fmt_worker_state(workers, 'profile')} (queued: {metrics.get('profile_queue', 0)})",
        f"Last successful support delivery: {_fmt_ts(tracker_snap.get('last_successful_support_delivery'))}",
        "",
        "Database:",
        f"Connection status: {db_line}",
        "",
        "Recent Telegram API issues (last 1h):",
        f"Timeouts: {issues.get('timeouts', 0)}",
        f"Rate limits: {issues.get('rate_limits', 0)}",
        f"Permission errors: {issues.get('permission_errors', 0)}",
    ]

    unc_topics = int(metrics.get("uncertain_topic_creations") or 0)
    unc_profiles = int(metrics.get("uncertain_profile_creations") or 0)
    if unc_topics or unc_profiles:
        lines.extend([
            "",
            "Pending creation reconciliations:",
            f"Uncertain topic creations: {unc_topics} (use /uncertain & /reconciletopic)",
            f"Uncertain profile creations: {unc_profiles} (use /uncertain & /reconcileprofile)",
        ])

    latency_rows = metrics.get("transport_latency_24h") or []
    lines.append("")
    lines.append("Support Telegram transport latency (24h, excludes human response time):")
    if not latency_rows:
        lines.append("No verified support deliveries in the last 24 hours.")
    else:
        for row in latency_rows:
            legacy_note = (
                f" | legacy unverified: {row['legacy_jobs']}"
                if int(row.get("legacy_jobs") or 0) > 0
                else ""
            )
            lines.append(
                f"• {row['direction']}: verified={row.get('verified_jobs', 0)}, "
                f"queue_wait_med={_fmt_seconds(row.get('median_queue_wait_seconds'))}, "
                f"e2e_med={_fmt_seconds(row.get('median_seconds'))}, "
                f"p95={_fmt_seconds(row.get('p95_seconds'))}, "
                f"max={_fmt_seconds(row.get('max_seconds'))}{legacy_note}"
            )

    await update.message.reply_text("\n".join(lines)[:3950])


async def uncertain_jobs_cmd(update, context):
    """List uncertain/failed support jobs and pending topic/profile creation reconciliations."""
    if not await authorize(update, context):
        return
    s = state(context)
    try:
        jobs = await s.db.uncertain_support_jobs(limit=15, include_failed=True)
    except TypeError:
        jobs = await s.db.uncertain_support_jobs(limit=15)
    creations = await s.db.uncertain_creations(limit=10) if hasattr(s.db, "uncertain_creations") else []

    if not jobs and not creations:
        await update.message.reply_text("✅ No uncertain/failed support jobs or creation reconciliations pending.")
        return
    lines = []
    if jobs:
        lines.append("⚠️ UNRESOLVED SUPPORT DELIVERIES (review before retrying):")
        for j in jobs:
            st = j.get("state", "uncertain")
            lines.append(
                f"• Job #{j['id']} [{st}] | {j['direction']} | user {j['user_id']} | "
                f"attempts={j['attempts']} | {short(j.get('last_error') or '-', 90)}"
            )
        lines.append("Resolve with: /resolvejob <job_id> retry OR /resolvejob <job_id> dismiss")
    if creations:
        if lines:
            lines.append("")
        lines.append("⚠️ AMBIGUOUS TOPIC / PROFILE CREATIONS:")
        for c in creations:
            flags = []
            if c.get("topic_creation_uncertain") or c.get("topic_creation_op_id"):
                op_part = f" op={short(c['topic_creation_op_id'], 48)}" if c.get("topic_creation_op_id") else ""
                flags.append(f"topic{op_part} ({short(c.get('topic_creation_error') or 'interrupted/timeout', 60)})")
            if c.get("profile_creation_uncertain") or c.get("profile_creation_op_id"):
                op_part = f" op={short(c['profile_creation_op_id'], 48)}" if c.get("profile_creation_op_id") else ""
                flags.append(f"profile{op_part} ({short(c.get('profile_creation_error') or 'interrupted/timeout', 60)})")
            lines.append(
                f"• Customer {c['user_id']} (topic {c.get('topic_id') or 'none'}): {', '.join(flags)}"
            )
        lines.append(
            "Reconcile with: /reconciletopic <user_id> <topic_id|recreate> [op_id] OR reply to the "
            "bot's profile card with /reconcileprofile [op_id] (or /reconcileprofile recreate [op_id])"
        )
    await update.message.reply_text("\n".join(lines)[:3950])


def _normalize_op_id_arg(raw):
    text = str(raw or "").strip()
    if text.lower().startswith("op="):
        text = text[3:].strip()
    return text or None


def _validate_reconcile_profile_reply(
    reply_msg,
    *,
    expected_chat_id,
    expected_topic_id,
    expected_user_id,
    expected_bot_id=None,
):
    """Verify that a replied message is this bot's profile card for the target customer and topic."""
    if reply_msg is None or not getattr(reply_msg, "message_id", None):
        return False, "No replied message found."
    try:
        reply_mid = int(reply_msg.message_id)
    except (TypeError, ValueError):
        return False, "Replied message ID is invalid."
    if reply_mid <= 0 or reply_mid == int(expected_topic_id):
        return False, "Forum topic header or invalid message cannot be linked as a customer profile."

    reply_chat = getattr(reply_msg, "chat", None)
    reply_chat_id = (
        getattr(reply_chat, "id", None)
        if reply_chat is not None
        else getattr(reply_msg, "chat_id", None)
    )
    if reply_chat_id is None or int(reply_chat_id) != int(expected_chat_id):
        return False, "Replied message does not belong to the support group chat."

    reply_tid = getattr(reply_msg, "message_thread_id", None)
    if reply_tid is None or int(reply_tid) != int(expected_topic_id):
        return False, "Replied message does not belong to this customer's forum topic."

    if (
        getattr(reply_msg, "forward_origin", None) is not None
        or getattr(reply_msg, "forward_from", None) is not None
        or getattr(reply_msg, "forward_date", None) is not None
    ):
        return False, "Forwarded messages cannot be linked as a customer profile."

    sender = getattr(reply_msg, "from_user", None)
    if sender is None or not getattr(sender, "is_bot", False):
        return False, "Replied message was not authored by the bot."
    if isinstance(expected_bot_id, int):
        sender_id = getattr(sender, "id", None)
        if sender_id is None or int(sender_id) != expected_bot_id:
            return False, "Replied message was not authored by this bot."

    text = getattr(reply_msg, "text", None) or ""
    if "📌 CUSTOMER PROFILE" not in text:
        return False, "Replied message is not a bot-generated customer profile card."
    if not re.search(rf"🆔\s+{int(expected_user_id)}(?!\d)", text):
        return False, "Replied profile card does not match this customer's ID."

    return True, None


async def reconcile_topic_cmd(update, context):
    """Authorized reconciliation for unresolved forum topic creation intents with ownership & op-ID fencing."""
    if not await authorize(update, context):
        return
    s = state(context)
    args = context.args or []
    msg = update.effective_message
    if not args or not args[0].isdigit():
        await msg.reply_text(
            "Usage:\n"
            "• Inside the already-created forum topic: /reconciletopic <customer_id> [op_id]\n"
            "• Anywhere in support group: /reconciletopic <customer_id> <topic_id|recreate> [op_id]"
        )
        return
    uid = int(args[0])
    actor = update.effective_user.id

    supplied_op_id = None
    if len(args) == 1:
        mid = getattr(msg, "message_thread_id", None)
        if not mid or mid == 1:
            await msg.reply_text(
                "Provide <topic_id> or 'recreate' (and optional [op_id]), or run inside the customer's forum topic."
            )
            return
        action = str(mid)
    else:
        second = args[1]
        if second.lower() == "recreate" or second.isdigit():
            action = second.lower()
            if len(args) >= 3:
                supplied_op_id = _normalize_op_id_arg(args[2])
        else:
            mid = getattr(msg, "message_thread_id", None)
            if not mid or mid == 1:
                await msg.reply_text(
                    "Second argument must be a valid forum topic ID (> 1) or 'recreate' "
                    "(or pass [op_id] when running inside the customer's forum topic)."
                )
                return
            action = str(mid)
            supplied_op_id = _normalize_op_id_arg(second)

    if action != "recreate" and (not action.isdigit() or int(action) <= 1):
        await msg.reply_text("Second argument must be a valid forum topic ID (> 1) or 'recreate'.")
        return

    async with s.lock(uid):
        row = await s.db.user(uid)
        if not row:
            await msg.reply_text(f"Customer {uid} not found.")
            return

        current_op_id = row.get("topic_creation_op_id")
        has_unresolved_intent = bool(row.get("topic_creation_uncertain") or current_op_id is not None)
        if not has_unresolved_intent:
            await msg.reply_text(
                f"⚠️ Reconciliation rejected: customer {uid} has no unresolved topic creation intent."
            )
            return

        if supplied_op_id is not None:
            if current_op_id is None or str(supplied_op_id) != str(current_op_id):
                await msg.reply_text(
                    f"⚠️ Reconciliation rejected: stale or mismatched operation ID for customer {uid}. "
                    "Run /uncertain to view the current pending intent."
                )
                return
            fence_op_id = str(supplied_op_id)
        else:
            fence_op_id = str(current_op_id) if current_op_id is not None else None

        if action == "recreate":
            try:
                res = await s.db.clear_topic_creation_uncertain(
                    uid,
                    actor,
                    expected_op_id=fence_op_id,
                    require_unresolved_intent=True,
                    return_result=True,
                )
            except TypeError:
                ok = await s.db.clear_topic_creation_uncertain(uid, actor)
                res = {"status": "cleared" if ok else "not_found"}

            status = res.get("status") if isinstance(res, dict) else ("cleared" if res else "stale_op_id")
            if status != "cleared":
                detail = (
                    sanitize_error(res.get("detail") or "Reconciliation rejected.", 200)
                    if isinstance(res, dict)
                    else "Topic creation operation ID is stale or no unresolved intent exists."
                )
                await msg.reply_text(f"⚠️ Reconciliation rejected: {detail}")
                return
            s.support_wakeup.set()
            await msg.reply_text(
                f"✅ Cleared uncertain topic creation for customer {uid}. "
                "Support worker may now create a topic (retry unresolved jobs via /resolvejob if needed)."
            )
            return

        target_tid = int(action)
        try:
            try:
                res = await s.db.assign_topic(
                    uid,
                    target_tid,
                    title_cached=topic_title(row),
                    expected_op_id=fence_op_id,
                    require_unresolved_intent=True,
                    actor_id=actor,
                    audit_action="topic_reconciled_linked",
                    return_result=True,
                )
            except TypeError:
                ok = await s.db.assign_topic(
                    uid,
                    target_tid,
                    title_cached=topic_title(row),
                    expected_op_id=fence_op_id,
                    actor_id=actor,
                    audit_action="topic_reconciled_linked",
                )
                res = {"status": "assigned" if (ok is None or ok) else "stale_op_id"}
        except TopicOwnershipConflictError as exc:
            res = {"status": "conflict", "detail": sanitize_error(exc, 200)}

        status = res.get("status") if isinstance(res, dict) else ("assigned" if (res is None or res) else "stale_op_id")
        if status == "conflict":
            detail = sanitize_error(
                (res.get("detail") if isinstance(res, dict) else None)
                or f"Forum topic {target_tid} is already mapped to another customer.",
                200,
            )
            await msg.reply_text(
                f"⛔ Reconciliation rejected: {detail} Existing mappings were preserved."
            )
            return
        if status == "stale_op_id":
            await msg.reply_text(
                f"⚠️ Reconciliation rejected: stale or mismatched operation ID for customer {uid}. "
                "Run /uncertain to view the current pending intent."
            )
            return
        if status == "no_unresolved_intent":
            await msg.reply_text(
                f"⚠️ Reconciliation rejected: customer {uid} has no unresolved topic creation intent."
            )
            return
        if status != "assigned":
            detail = sanitize_error(
                (res.get("detail") if isinstance(res, dict) else None) or "Topic reconciliation failed.",
                200,
            )
            await msg.reply_text(f"⚠️ Reconciliation rejected: {detail}")
            return

    await schedule_profile_refresh(s, uid)
    s.support_wakeup.set()
    await msg.reply_text(
        f"✅ Reconciled customer {uid} to existing forum topic {target_tid} (audited)."
    )


async def reconcile_profile_cmd(update, context):
    """Authorized reconciliation for unresolved pinned profile intents with verified reply validation."""
    row = await topic_customer(update, context)
    if not row:
        return
    s = state(context)
    uid = int(row["user_id"])
    tid = int(row["topic_id"])
    actor = update.effective_user.id
    args = context.args or []
    msg = update.effective_message
    reply_msg = getattr(msg, "reply_to_message", None)

    is_recreate = False
    supplied_op_id = None
    if args and args[0].lower() == "recreate":
        is_recreate = True
        if len(args) >= 2:
            supplied_op_id = _normalize_op_id_arg(args[1])
    else:
        if reply_msg is None or not getattr(reply_msg, "message_id", None):
            await msg.reply_text(
                "⚠️ Cannot verify an arbitrary message ID without inspecting the message.\n"
                "Reply directly to the bot-generated customer profile card inside this topic with "
                "/reconcileprofile [op_id], or run /reconcileprofile recreate [op_id]."
            )
            return
        if args:
            if args[0].isdigit():
                if int(args[0]) != int(reply_msg.message_id):
                    await msg.reply_text(
                        "⛔ Profile reconciliation rejected: supplied message ID does not match the replied message."
                    )
                    return
                if len(args) >= 2:
                    supplied_op_id = _normalize_op_id_arg(args[1])
            else:
                supplied_op_id = _normalize_op_id_arg(args[0])

    async with s.profile_lock(uid):
        current_row = await s.db.user(uid) if hasattr(s.db, "user") else row
        if not current_row or current_row.get("topic_id") is None or int(current_row["topic_id"]) != tid:
            await msg.reply_text("⚠️ Topic mapping changed before reconciliation could apply.")
            return

        current_op_id = current_row.get("profile_creation_op_id")
        has_unresolved = bool(current_row.get("profile_creation_uncertain") or current_op_id is not None)
        if not has_unresolved:
            await msg.reply_text(
                f"⚠️ Reconciliation rejected: customer {uid} has no unresolved profile creation intent."
            )
            return

        intent_tid = current_row.get("profile_creation_topic_id")
        if intent_tid is not None and int(intent_tid) != tid:
            await msg.reply_text(
                "⚠️ Reconciliation rejected: pending profile creation intent belongs to a different topic."
            )
            return

        if supplied_op_id is not None:
            if current_op_id is None or str(supplied_op_id) != str(current_op_id):
                await msg.reply_text(
                    f"⚠️ Reconciliation rejected: stale or mismatched profile operation ID for customer {uid}. "
                    "Run /uncertain to view the current pending intent."
                )
                return
            fence_op_id = str(supplied_op_id)
        else:
            fence_op_id = str(current_op_id) if current_op_id is not None else None

        if is_recreate:
            try:
                res = await s.db.clear_profile_creation_uncertain(
                    uid,
                    actor,
                    expected_topic_id=tid,
                    expected_op_id=fence_op_id,
                    require_unresolved_intent=True,
                    return_result=True,
                )
            except TypeError:
                ok = await s.db.clear_profile_creation_uncertain(uid, actor, expected_topic_id=tid)
                res = {"status": "cleared" if ok else "stale_topic"}

            status = res.get("status") if isinstance(res, dict) else ("cleared" if res else "stale_topic")
            if status != "cleared":
                detail = sanitize_error(
                    (res.get("detail") if isinstance(res, dict) else None)
                    or "Topic mapping or operation ID changed before reconciliation could apply.",
                    200,
                )
                await msg.reply_text(f"⚠️ Reconciliation rejected: {detail}")
                return
            await schedule_profile_refresh(s, uid)
            await msg.reply_text(f"✅ Cleared uncertain profile creation for customer {uid} and queued refresh.")
            return

        bot_obj = getattr(context, "bot", None)
        bot_id = getattr(bot_obj, "id", None) if bot_obj is not None else None
        if not isinstance(bot_id, int):
            bot_id = None
        valid, err_reason = _validate_reconcile_profile_reply(
            reply_msg,
            expected_chat_id=s.cfg.group_id,
            expected_topic_id=tid,
            expected_user_id=uid,
            expected_bot_id=bot_id,
        )
        if not valid:
            await msg.reply_text(
                f"⛔ Profile reconciliation rejected: {err_reason} "
                "Reply directly to this customer's bot-generated profile card, or use /reconcileprofile recreate."
            )
            return

        target_pid = int(reply_msg.message_id)
        try:
            try:
                res = await s.db.profile_id(
                    uid,
                    target_pid,
                    content_hash=None,
                    expected_topic_id=tid,
                    expected_op_id=fence_op_id,
                    require_unresolved_intent=True,
                    pin_pending=True,
                    actor_id=actor,
                    audit_action="profile_reconciled_linked",
                    return_result=True,
                )
            except TypeError:
                saved = await _save_profile_id(
                    s,
                    uid,
                    target_pid,
                    content_hash=None,
                    expected_topic_id=tid,
                    expected_op_id=fence_op_id,
                    pin_pending=True,
                    actor_id=actor,
                    audit_action="profile_reconciled_linked",
                )
                res = {"status": "assigned" if saved else "stale_topic"}
        except ProfileOwnershipConflictError as exc:
            res = {"status": "conflict", "detail": sanitize_error(exc, 200)}

        status = res.get("status") if isinstance(res, dict) else ("assigned" if res else "stale_topic")
        if status == "conflict":
            detail = sanitize_error(
                (res.get("detail") if isinstance(res, dict) else None)
                or f"Message {target_pid} conflicts with another customer's profile.",
                200,
            )
            await msg.reply_text(f"⛔ Profile reconciliation rejected: {detail}")
            return
        if status == "stale_op_id":
            await msg.reply_text(
                f"⚠️ Reconciliation rejected: stale or mismatched profile operation ID for customer {uid}. "
                "Run /uncertain to view the current pending intent."
            )
            return
        if status == "no_unresolved_intent":
            await msg.reply_text(
                f"⚠️ Reconciliation rejected: customer {uid} has no unresolved profile creation intent."
            )
            return
        if status != "assigned":
            detail = sanitize_error(
                (res.get("detail") if isinstance(res, dict) else None)
                or "Topic mapping changed before profile ID could be linked.",
                200,
            )
            await msg.reply_text(f"⚠️ Reconciliation rejected: {detail}")
            return

    await schedule_profile_refresh(s, uid)
    await msg.reply_text(
        f"✅ Linked verified profile message {target_pid} for customer {uid} and scheduled profile sync."
    )


async def resolve_job_cmd(update, context):
    """Controlled manual review for unresolved uncertain support jobs (never resends broadcasts)."""
    if not await authorize(update, context):
        return
    args = context.args or []
    if len(args) != 2 or not args[0].isdigit() or args[1].lower() not in ("retry", "dismiss"):
        await update.message.reply_text("Usage: /resolvejob <job_id> <retry|dismiss>")
        return
    s = state(context)
    job_id = int(args[0])
    action = args[1].lower()
    outcome = await s.db.resolve_uncertain_support_job(job_id, action, update.effective_user.id)
    status = outcome.get("status")
    if status == "not_found":
        await update.message.reply_text(f"Job #{job_id} was not found.")
    elif status == "broadcast_forbidden":
        await update.message.reply_text(
            "⛔ Broadcast jobs cannot be automatically or manually resent from uncertain state."
        )
    elif status == "not_uncertain":
        await update.message.reply_text(f"ℹ️ Job #{job_id} is currently '{outcome.get('state')}', not uncertain.")
    elif status == "retried":
        s.support_wakeup.set()
        await update.message.reply_text(f"✅ Support job #{job_id} re-queued for delivery (audited).")
    else:
        await update.message.reply_text(f"✅ Support job #{job_id} dismissed as resolved (audited).")


async def staff_list(update, context):
    if not await authorize(update, context):
        return
    s = state(context)
    await update.message.reply_text(
        "👥 Active staff\n" + "\n".join(f"{uid}: {role}" for uid, role in sorted(s.roles.items()))
    )


async def staff_modify(update, context, remove=False):
    if not await authorize(update, context, owner_only=True):
        return
    args = context.args or []
    if not args or not args[0].isdigit() or int(args[0]) <= 0:
        await update.message.reply_text("Usage: /addstaff <telegram_id> [name] or /removestaff <telegram_id>")
        return
    uid = int(args[0])
    s = state(context)
    if uid in s.cfg.owner_ids:
        await update.message.reply_text("Owner IDs must be managed in environment variables.")
        return
    if not remove and uid in s.cfg.seed_staff and uid not in getattr(s, "revoked_roles", ()):
        await update.message.reply_text("Railway-configured IDs must be managed in environment variables.")
        return
    name = " ".join(args[1:])[:100] or "Staff"
    await s.db.staff_set(uid, name, "staff", not remove)
    await _refresh_roles_cache(s)
    await update.message.reply_text(
        f'✅ ID {uid} {"deactivated" if remove else "activated"}. Change persists across restarts.'
    )


async def addstaff(update, context):
    await staff_modify(update, context, False)


async def removestaff(update, context):
    await staff_modify(update, context, True)


async def shortcut_list(update, context):
    if not await authorize(update, context):
        return
    data = await state(context).db.shortcuts()
    await update.message.reply_text(
        "⚡ Shortcuts\n"
        + ("\n".join(f'/use {x["shortcut_key"]}: {short(x["body"], 100)}' for x in data) or "No shortcuts.")
    )


async def shortcut_change(update, context, remove=False):
    if not await authorize(update, context, owner_only=True):
        return
    args = context.args or []
    if not args or not re.fullmatch("[a-z0-9_]{1,25}", args[0].lower()):
        await update.message.reply_text("Usage: /addshortcut <key> <message> or /delshortcut <key>")
        return
    s = state(context)
    key = args[0].lower()
    if remove:
        found = await s.db.shortcut_delete(key)
        await update.message.reply_text("✅ Deleted." if found else "Not found.")
        return
    raw_text = getattr(update.effective_message, "text", None)
    if raw_text:
        try:
            after_cmd = extract_raw_command_body(raw_text, "addshortcut")
            m = re.match(r"^\S+(?:[ \t]*\r?\n|[ \t]+)", after_cmd)
            body = after_cmd[m.end():].rstrip() if m else ""
        except ValueError:
            body = " ".join(args[1:]).strip()
    else:
        body = " ".join(args[1:]).strip()
    if not body or len(body) > 3000:
        await update.message.reply_text("Shortcuts must contain 1-3000 characters.")
        return
    await s.db.shortcut_set(key, body, update.effective_user.id)
    await update.message.reply_text("✅ Saved shortcut " + key)


async def addshortcut(update, context):
    await shortcut_change(update, context, False)


async def delshortcut(update, context):
    await shortcut_change(update, context, True)


async def use_shortcut(update, context):
    row = await topic_customer(update, context)
    if not row:
        return
    args = context.args or []
    if len(args) != 1:
        await update.message.reply_text("Usage: /use <shortcut_key>")
        return
    s = state(context)
    text = await s.db.shortcut_get(args[0].lower())
    if not text:
        await update.message.reply_text("Shortcut not found. Try /shortcuts.")
        return
    text = text.replace("{name}", (row["name"] or "there").split(" ")[0])
    key = f"shortcut:{s.cfg.group_id}:{update.message.message_id}"
    jid = await s.db.outbox_enqueue(row["user_id"], "shortcut", body=text, key=key)
    if jid:
        s.support_wakeup.set()
        log.info("support_message_queued job_id=%s direction=shortcut", jid)
    await update.message.reply_text("✅ Shortcut queued for delivery.")


async def privacy(update, context):
    if not in_private(update):
        return
    url = state(context).cfg.privacy_url
    if url:
        await update.message.reply_text(
            f"🔒 Privacy policy: {url}\n"
            "Use /optout to disable optional updates without affecting support, or /delete_data to request deletion."
        )
    else:
        await update.message.reply_text(
            "🔒 Our support bot retains your messages in a private support group and stores your Telegram ID, "
            "support choices and optional game-account usernames. Optional updates require affirmative /optin and "
            "can be disabled anytime with /optout without affecting support. Use /delete_data to request deletion. "
            "Staff topic copies may require separate removal."
        )


async def delete_data(update, context):
    if not in_private(update):
        return
    await update.message.reply_text(
        "⚠️ Delete your customer profile, game accounts, notes, and payment records from this bot? "
        "This cannot be undone. The bot will attempt to delete its forum topic. Human-held copies may remain.",
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("Delete my records", callback_data=f"delete:yes:{update.effective_user.id}"),
            InlineKeyboardButton("Cancel", callback_data=f"delete:no:{update.effective_user.id}"),
        ]]),
    )


async def delete_callback(update, context):
    q = update.callback_query
    if not q or not in_private(update):
        return
    parts = (q.data or "").split(":")
    if len(parts) != 3 or not parts[2].isdigit() or int(parts[2]) != update.effective_user.id:
        await q.answer("This confirmation belongs to a different customer.", show_alert=True)
        return
    await q.answer()
    if parts[1] == "no":
        await q.edit_message_text("✅ Deletion cancelled.")
        return
    s = state(context)
    uid = update.effective_user.id
    async with s.lock(uid):
        row = await s.db.user(uid)
        if not row:
            await q.edit_message_text("No active customer record found.")
            return
        if row["topic_id"]:
            try:
                await context.bot.delete_forum_topic(
                    chat_id=s.cfg.group_id,
                    message_thread_id=int(row["topic_id"]),
                )
            except TelegramError as exc:
                if not is_topic_definitively_missing(exc):
                    log.warning("Customer deletion topic cleanup failed: %s", sanitize_error(exc))
                    await q.edit_message_text(
                        "⚠️ Could not delete support topic. Staff must resolve this first. "
                        "Your database record has NOT been deleted."
                    )
                    return
        await s.db.delete_user(uid)
    await q.edit_message_text(
        "✅ Customer records were removed from the bot database and its support topic was deleted (if present). "
        "Other copies held outside this bot may remain."
    )


async def optin(update, context):
    """Affirmative customer consent for optional updates (separate from support registration)."""
    if not in_private(update):
        return
    if await _reject_blocked(update, context):
        return
    s = state(context)
    try:
        await s.db.upsert_user(update.effective_user, clear_bot_blocked=True)
    except TypeError:
        await s.db.upsert_user(update.effective_user)
    await s.db.opt_in(update.effective_user.id, True)
    await update.message.reply_text("✅ Optional updates enabled. Use /optout anytime to turn them off.")


async def optout(update, context):
    """Withdraw consent for optional messages without disabling customer support."""
    if not in_private(update):
        return
    s = state(context)
    try:
        await s.db.upsert_user(update.effective_user, clear_bot_blocked=True)
    except TypeError:
        await s.db.upsert_user(update.effective_user)
    await s.db.opt_in(update.effective_user.id, False)
    await update.message.reply_text("✅ Optional messages turned off. Your support chat still works.")


async def broadcast(update, context):
    """Create an idempotent broadcast draft preserving raw formatting and requiring explicit confirmation."""
    if not await authorize(update, context):
        return
    msg = update.effective_message
    raw_text = getattr(msg, "text", None)
    label = None
    body = ""
    try:
        if raw_text is not None:
            label, body = parse_broadcast_command(raw_text, command="broadcast")
        else:
            args = list(context.args or [])
            if args and args[0].startswith("--label="):
                label = normalize_label(args.pop(0).split("=", 1)[1])
            body = " ".join(args).strip()
    except ValueError as exc:
        await msg.reply_text(f"⚠️ {exc}")
        return

    if not body or len(body) > 3000:
        await msg.reply_text("Usage: /broadcast [--label=VIP] <message>")
        return

    s = state(context)
    chat_id = getattr(getattr(msg, "chat", None), "id", None) or update.effective_chat.id
    msg_id = getattr(msg, "message_id", None)
    request_key = f"broadcast-command:{chat_id}:{msg_id}" if msg_id is not None else None
    ttl = int(getattr(s.cfg, "broadcast_draft_ttl_seconds", 900))

    draft = await s.db.broadcast_draft(
        update.effective_user.id,
        body,
        label,
        request_key=request_key,
        ttl_seconds=ttl,
    )
    if isinstance(draft, tuple):
        bid, eligible = draft
        duplicate = False
        existing_state = "draft"
    else:
        bid = draft["id"]
        eligible = int(draft.get("eligible_count", 0))
        duplicate = bool(draft.get("duplicate"))
        existing_state = draft.get("state", "draft")

    if duplicate:
        await msg.reply_text(
            f"ℹ️ Duplicate command ignored: already recorded as Broadcast #{bid} ({existing_state})."
        )
        return

    audience = f"Label '{label}' (opted-in only)" if label else "All opted-in customers"
    ttl_mins = max(1, ttl // 60)
    preview = (
        f"📝 BROADCAST DRAFT #{bid}\n"
        f"🎯 Audience: {audience}\n"
        f"👥 Eligible opted-in recipients: {eligible}\n"
        f"⏳ Draft expires in: {ttl_mins} minutes\n"
        f"🔐 Confirmation locked to sender ID: {update.effective_user.id}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{body}"
    )[:3950]

    await msg.reply_text(
        preview,
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton(f"✅ Confirm & Queue (#{bid})", callback_data=f"bc:yes:{bid}"),
            InlineKeyboardButton("❌ Cancel", callback_data=f"bc:no:{bid}"),
        ]]),
    )


async def broadcast_status(update, context):
    if not await authorize(update, context):
        return
    args = context.args or []
    if args and not args[0].isdigit():
        await update.message.reply_text("Usage: /bstatus [broadcast_id]")
        return
    report = await state(context).db.broadcast_report(int(args[0]) if args else None)
    if not report:
        await update.message.reply_text("No broadcast record found.")
        return

    counts = report["delivery"]
    mirrors = report["mirror"]
    status_code = report["status"]
    status_label = BROADCAST_STATUS_LABELS.get(status_code, status_code)
    default_total = (
        int(counts.get("api_confirmed", 0))
        + int(counts.get("legacy_sent", 0))
        + int(counts.get("pending", 0))
        + int(counts.get("processing", 0))
        + int(counts.get("skipped", 0))
        + int(counts.get("dead", 0))
        + int(counts.get("uncertain", 0))
    )

    count_source = report.get("queued_count_source", COUNT_SOURCE_RECONSTRUCTED)
    queued_val = report.get("originally_queued", default_total)
    if count_source == COUNT_SOURCE_ORIGINAL:
        queued_line = f"Originally queued (original_recorded): {queued_val}"
    else:
        queued_line = (
            f"Reconstructed queued rows (reconstructed_from_legacy_rows; "
            f"original total unverified): {queued_val}"
        )

    lines = [
        f"BROADCAST #{report['id']}",
        "",
        f"Status: {status_label}",
        "",
        queued_line,
        "",
        "Customer delivery:",
        f"API confirmed: {counts.get('api_confirmed', 0)}",
        f"Legacy recorded sent: {counts.get('legacy_sent', 0)}",
        f"Pending: {counts.get('pending', 0)}",
        f"Processing: {counts.get('processing', 0)}",
        f"Skipped: {counts.get('skipped', 0)}",
        f"Failed: {counts.get('dead', 0)}",
        f"Uncertain: {counts.get('uncertain', 0)}",
        "",
        "Staff copies:",
        f"Sent: {mirrors.get('sent', 0)}",
        f"Pending: {mirrors.get('pending', 0)}",
        f"Processing: {mirrors.get('processing', 0)}",
        f"Skipped: {mirrors.get('skipped', 0)}",
        f"Failed: {mirrors.get('dead', 0)}",
        f"Uncertain: {mirrors.get('uncertain', 0)}",
        "",
        f"Created: {_fmt_ts(report.get('created_at'))}",
        f"Completed: {_fmt_ts(report.get('completed_at'))}",
    ]

    skip_reasons = report.get("skip_reasons") or {}
    if skip_reasons:
        lines.append("")
        lines.append("Customer skip reasons: " + ", ".join(f"{k}={v}" for k, v in skip_reasons.items()))

    mirror_skip_reasons = report.get("mirror_skip_reasons") or {}
    if mirror_skip_reasons:
        lines.append("Staff copy skip reasons: " + ", ".join(f"{k}={v}" for k, v in mirror_skip_reasons.items()))

    discrepancy = int(report.get("discrepancy") or 0)
    if count_source == COUNT_SOURCE_ORIGINAL and discrepancy != 0:
        lines.append(
            f"\n⚠️ Reconciliation discrepancy: {discrepancy} originally queued record(s) no longer present "
            "(e.g., customer privacy deletion)."
        )

    total_sent = int(counts.get("api_confirmed", 0)) + int(counts.get("legacy_sent", 0))
    mirror_total = int(report.get("mirror_total", sum(mirrors.values())))
    if status_code not in ("draft", "cancelled") and mirror_total != total_sent:
        lines.append(
            f"ℹ️ Mirror accounting note: {mirror_total} mirror record(s) for {total_sent} sent customer message(s)."
        )

    errors = report.get("errors") or []
    if errors:
        lines.append("\nSample errors / uncertain:")
        for e in errors:
            lines.append(
                f" • {e['user_id']} ({e.get('state', 'dead')}): {short(e.get('last_error') or 'Unknown', 100)}"
            )

    await update.message.reply_text("\n".join(lines)[:3950])


async def broadcast_check(update, context):
    if not await authorize(update, context):
        return
    args = context.args or []
    if not args or not args[0].isdigit() or (len(args) > 1 and not args[1].isdigit()):
        await update.message.reply_text("Usage: /bcheck <telegram_id> [broadcast_id]")
        return
    uid = int(args[0])
    bid = int(args[1]) if len(args) > 1 else None
    report = await state(context).db.broadcast_check(uid, bid)
    if not report:
        await update.message.reply_text("That player is not registered in this bot.")
        return

    player = report["user"]
    delivery = report["delivery"]
    lines = [
        f"🔎 PLAYER {uid}",
        f"👤 {short(player.get('name') or 'Unknown', 75)}",
        f"🚫 Staff block: {bool(player.get('is_blocked'))}",
        f"🚫 Telegram unreachable: {bool(player.get('bot_blocked'))}",
        f"✅ Optional updates opt-in: {bool(player.get('marketing_opt_in'))}",
        f"🔕 Opted out: {bool(player.get('marketing_opted_out'))}",
    ]
    if delivery:
        verified = delivery.get("delivery_verified")
        if delivery["state"] == "sent":
            verified_text = "Yes (API confirmed)" if verified is True else "No (legacy recorded sent)"
        else:
            verified_text = "No"
        ts = delivery.get("delivered_at") or delivery.get("finished_at")
        lines.extend([
            f"📨 Delivery state: {delivery['state']}",
            f"🧾 Verified delivery: {verified_text}",
            f"🔁 Attempts: {delivery.get('attempts', 0)}",
            f"⏭️ Skip reason: {delivery.get('skip_reason') or '-'}",
            f"🆔 Telegram message ID: {delivery.get('telegram_message_id') or '-'}",
            f"🕒 Timestamp: {_fmt_ts(ts)}",
            f"⚠️ Last error: {short(delivery.get('last_error') or '-', 200)}",
            f"💬 Staff mirror state: {delivery.get('mirror_state') or 'none'}",
            f"💬 Staff mirror skip reason: {delivery.get('mirror_skip_reason') or '-'}",
        ])
        if delivery.get("mirror_error"):
            lines.append(f"💬 Staff mirror error: {short(delivery.get('mirror_error'), 150)}")
    else:
        lines.append("📨 No matching broadcast was queued for this player.")
    await update.message.reply_text("\n".join(lines)[:3950])


async def broadcast_callback(update, context):
    q = update.callback_query
    if not q or not in_group(update, state(context)):
        return
    s = state(context)
    if not await staff_access(update, context):
        await q.answer("Only authorized staff can confirm. Use /staffcheck.", show_alert=True)
        return
    parts = (q.data or "").split(":")
    if len(parts) != 3 or not parts[2].isdigit():
        return
    bid = int(parts[2])
    ok = parts[1] == "yes"
    count = await s.db.broadcast_confirm(bid, update.effective_user.id, ok)
    await q.answer()
    if count is None:
        await q.edit_message_text("Draft expired, was already handled, or belongs to another staff member.")
    elif not ok:
        await q.edit_message_text(f"Broadcast #{bid} cancelled.")
    elif count == 0:
        await q.edit_message_text(
            f"✅ Broadcast #{bid} completed with 0 eligible opted-in recipients.\nCheck: /bstatus {bid}"
        )
    else:
        s.broadcast_wakeup.set()
        await q.edit_message_text(
            f"✅ Broadcast #{bid} queued for {count} opted-in customers.\n"
            f"Progress: /bstatus {bid}\n"
            f"Check a player: /bcheck <telegram_id> {bid}"
        )


async def group_id_command(update, context):
    if not update.effective_message or not update.effective_chat:
        return
    if not in_group(update, state(context)) or not await authorize(update, context):
        return
    await update.effective_message.reply_text(f"Support group ID: {update.effective_chat.id}")


async def error_handler(update, context):
    err = getattr(context, "error", None)
    if err is None:
        return
    if is_not_modified(err):
        return
    if isinstance(err, RetryAfter):
        log.warning("telegram_rate_limited worker=handler retry_seconds=%d", retry_after_seconds(err.retry_after))
        return
    if is_transient_network_error(err):
        log.warning("Transient Telegram handler error: %s", sanitize_error(err))
        return
    log.error("Unhandled Telegram update error type=%s error=%s", type(err).__name__, sanitize_error(err))


async def post_init(app):
    s = app.bot_data["state"]
    await _refresh_roles_cache(s)
    public = [
        BotCommand("start", "Start customer support"),
        BotCommand("help", "Show commands"),
        BotCommand("games", "Choose a game"),
        BotCommand("support", "Reach staff"),
        BotCommand("optin", "Turn on optional updates"),
        BotCommand("optout", "Turn off optional updates"),
        BotCommand("privacy", "Privacy policy"),
        BotCommand("delete_data", "Delete customer records"),
    ]
    await app.bot.set_my_commands(public)
    commands = [
        BotCommand("profile", "Customer profile"),
        BotCommand("id", "Customer profile"),
        BotCommand("setaccount", "Save game account"),
        BotCommand("delaccount", "Remove game account"),
        BotCommand("resetsecret", "Clear stored account secret"),
        BotCommand("findaccount", "Find saved username"),
        BotCommand("accounts", "View saved game accounts"),
        BotCommand("label", "Add any custom label"),
        BotCommand("unlabel", "Remove a label"),
        BotCommand("note", "Add staff note"),
        BotCommand("history", "Customer audit log"),
        BotCommand("status", "Change workflow status"),
        BotCommand("assign", "Assign employee"),
        BotCommand("use", "Send saved reply"),
        BotCommand("shortcuts", "List saved replies"),
        BotCommand("close", "Close topic"),
        BotCommand("stats", "Statistics"),
        BotCommand("staff", "Staff list"),
        BotCommand("block", "Block customer"),
        BotCommand("unblock", "Unblock customer"),
        BotCommand("deposit", "Staff: record a deposit"),
        BotCommand("broadcast", "Staff: draft opted-in broadcast"),
        BotCommand("staffcheck", "Check your staff access"),
        BotCommand("bstatus", "Broadcast delivery status"),
        BotCommand("bcheck", "Check player broadcast"),
        BotCommand("uncertain", "List unresolved support jobs"),
        BotCommand("resolvejob", "Retry or dismiss support job"),
        BotCommand("reconciletopic", "Reconcile uncertain topic"),
        BotCommand("reconcileprofile", "Reconcile uncertain profile"),
        BotCommand("health", "Staff: system health"),
        BotCommand("groupid", "Show group ID"),
        BotCommand("addstaff", "Staff: add staff"),
        BotCommand("removestaff", "Staff: remove staff"),
        BotCommand("addshortcut", "Staff: create reply"),
        BotCommand("delshortcut", "Staff: remove reply"),
    ]
    try:
        await app.bot.set_my_commands(commands, scope=BotCommandScopeChat(chat_id=s.cfg.group_id))
    except TelegramError as exc:
        log.warning("Could not publish group command menu: %s", sanitize_error(exc))

    s.tasks.extend([
        asyncio.create_task(
            support_worker(app, s, ensure_topic_fn=ensure_support_topic),
            name="support-outbox",
        ),
        asyncio.create_task(
            notification_worker(app, s),
            name="notification-outbox",
        ),
        asyncio.create_task(
            mirror_worker(app, s),
            name="staff-mirror-outbox",
        ),
        asyncio.create_task(
            profile_worker(app, s, refresh_profile_fn=refresh_profile),
            name="profile-maintenance",
        ),
    ])
    if s.cfg.retention_days:
        s.tasks.append(asyncio.create_task(retention_worker(app, s), name="retention"))

    if s.vault.storage_enabled and not s.vault.has_valid_key:
        log.warning(
            "secret_storage_misconfigured status=%s action=fail_closed_for_secrets",
            s.vault.status_reason,
        )
    log.info(
        "%s bot initialized; active_staff=%d revoked_staff=%d secret_storage=%s",
        BRAND,
        len(s.roles),
        len(s.revoked_roles),
        s.vault.status_reason,
    )


async def post_stop(app):
    """Stop accepting new claims and drain in-flight workers BEFORE Telegram HTTP client closes.

    Idempotent and safe when startup failed partially before State or tasks were initialized.
    """
    s = getattr(app, "bot_data", {}).get("state") if app is not None else None
    if s is None:
        return

    shutdown_event = getattr(s, "shutdown_event", None)
    if shutdown_event is not None:
        shutdown_event.set()
    for ev_name in ("support_wakeup", "broadcast_wakeup", "mirror_wakeup", "profile_wakeup"):
        ev = getattr(s, ev_name, None)
        if ev is not None:
            ev.set()

    tasks = list(getattr(s, "tasks", ()) or ())
    if not tasks:
        return

    timeout = float(getattr(getattr(s, "cfg", None), "worker_shutdown_timeout", 15.0))
    done, pending = await asyncio.wait(tasks, timeout=timeout)
    for task in done:
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                log.warning("Worker task ended with error during stop: %s", sanitize_error(exc))
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    if isinstance(getattr(s, "tasks", None), list):
        s.tasks.clear()


async def post_shutdown(app):
    """Final idempotent database pool cleanup AFTER workers and Telegram client have stopped."""
    s = getattr(app, "bot_data", {}).get("state") if app is not None else None
    if s is None:
        return
    # Defensive drain if post_shutdown is invoked without a prior post_stop (e.g. partial startup failure).
    if getattr(s, "tasks", None):
        await post_stop(app)
    if not getattr(s, "_db_closed", False):
        s._db_closed = True
        db = getattr(s, "db", None)
        if db is not None and hasattr(db, "close"):
            await asyncio.to_thread(db.close)


def build_app(cfg=None, db=None):
    cfg = cfg or Config()
    cfg.validate()
    db = db or Database(
        cfg.db_url,
        max_concurrency=cfg.db_concurrency_limit,
        lease_seconds=cfg.delivery_lease_seconds,
    )
    db.migrate()
    db.seed(cfg.owner_ids, cfg.seed_staff)
    app = (
        Application.builder()
        .token(cfg.token)
        .connect_timeout(cfg.telegram_connect_timeout)
        .read_timeout(cfg.telegram_read_timeout)
        .write_timeout(cfg.telegram_write_timeout)
        .post_init(post_init)
        .post_stop(post_stop)
        .post_shutdown(post_shutdown)
        .concurrent_updates(False)
        .build()
    )
    app.bot_data["state"] = State(cfg, db)
    private = filters.ChatType.PRIVATE
    group = filters.Chat(chat_id=cfg.group_id)

    for command, handler in (
        ("start", customer_start),
        ("help", help_command),
        ("games", game_list),
        ("support", support),
        ("privacy", privacy),
        ("delete_data", delete_data),
        ("optin", optin),
        ("optout", optout),
        ("recoversecret", recover_secret_cmd),
    ):
        app.add_handler(CommandHandler(command, handler, filters=private))

    app.add_handler(CallbackQueryHandler(customer_choice, pattern=r"^(game|bonus):"))
    app.add_handler(CallbackQueryHandler(delete_callback, pattern=r"^delete:(yes|no):\d+$"))
    app.add_handler(CallbackQueryHandler(broadcast_callback, pattern=r"^bc:(yes|no):\d+$"))

    staff_commands = {
        "profile": show_profile,
        "id": show_profile,
        "accounts": show_accounts,
        "setaccount": cmd_setaccount,
        "delaccount": cmd_delaccount,
        "resetsecret": reset_account_secret_cmd,
        "findaccount": find_account,
        "label": cmd_label,
        "unlabel": cmd_unlabel,
        "note": cmd_note,
        "history": show_history,
        "status": cmd_status,
        "assign": cmd_assign,
        "deposit": cmd_deposit,
        "close": close_topic,
        "stats": stats,
        "health": health,
        "groupid": group_id_command,
        "staff": staff_list,
        "addstaff": addstaff,
        "removestaff": removestaff,
        "block": block_customer,
        "unblock": unblock_customer,
        "shortcuts": shortcut_list,
        "addshortcut": addshortcut,
        "delshortcut": delshortcut,
        "use": use_shortcut,
        "broadcast": broadcast,
        "bstatus": broadcast_status,
        "bcheck": broadcast_check,
        "uncertain": uncertain_jobs_cmd,
        "resolvejob": resolve_job_cmd,
        "reconciletopic": reconcile_topic_cmd,
        "reconcileprofile": reconcile_profile_cmd,
        "staffcheck": staffcheck,
    }
    for command, handler in staff_commands.items():
        app.add_handler(CommandHandler(command, handler, filters=group))

    app.add_handler(MessageHandler(private & ~filters.COMMAND, customer_message))
    app.add_handler(MessageHandler(group & ~filters.COMMAND, group_message))
    app.add_error_handler(error_handler)
    return app


def main():
    app = build_app()
    log.info("%s starting polling...", BRAND)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=False)


if __name__ == "__main__":
    main()
