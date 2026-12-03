"""Behavioral regression tests for the second reliability and correctness remediation pass.

Covers:
1. Pre-send eligibility checks after rate-limit wait (opt-out & block after claim, before send).
2. Application lifecycle ordering (post_stop before Telegram client shutdown; idempotent post_shutdown).
3. Bounded RetryAfter enforcement across all 4 workers + rate-limiter cooldown rechecking.
4. Separate profile_lock non-interference with support topic resolution + stale topic write rejection.
5. Profile queue generation fencing preventing newer refreshes from being deleted or postponed.
6. Ambiguous topic creation timeout persistence & authorized /reconciletopic resolution.
7. Ambiguous profile creation timeout persistence & authorized /reconcileprofile resolution.
8. Historical broadcast count provenance (original_recorded vs reconstructed_from_legacy_rows).
"""
import asyncio
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from telegram.error import RetryAfter, TelegramError

import bot
from database import Database
from delivery_types import (
    AmbiguousTopicCreationError,
    BROADCAST_COMPLETED_WITH_ERRORS,
    BROADCAST_COMPLETED_WITH_SKIPS,
    BROADCAST_QUEUED,
    ClaimLostError,
    COUNT_SOURCE_ORIGINAL,
    COUNT_SOURCE_RECONSTRUCTED,
    DeliveryOutcome,
    DeliveryResult,
    NOTIFICATION_DIRECTIONS,
    PHASE_CLAIMED,
    PHASE_RECORDED,
    PHASE_SENDING,
    ProfileOwnershipConflictError,
    STATE_DEAD,
    STATE_PENDING,
    STATE_PROCESSING,
    STATE_SENT,
    STATE_SKIPPED,
    SUPPORT_DIRECTIONS,
    TopicOwnershipConflictError,
)
from delivery_workers import (
    TelegramRateLimiter,
    mirror_one_broadcast,
    notification_worker,
    profile_worker,
    support_worker,
)


class StatefulPass2DB:
    """In-memory behavioral database implementing transactional pre-send auth,
    profile generation fencing, conditional topic-fenced profile writes,
    and topic/profile creation uncertainty tracking."""

    def __init__(self):
        self.users = {}
        self.topics = {}
        self.outbox = {}
        self.mirrors = {}
        self.broadcasts = {}
        self.profile_queue = {}
        self.audit = []
        self._next_jid = 1
        self._next_bid = 1
        self.closed_count = 0

    def seed_user(self, uid, **fields):
        row = {
            "user_id": uid,
            "name": fields.get("name", f"User {uid}"),
            "username": fields.get("username", f"u{uid}"),
            "topic_id": fields.get("topic_id", None),
            "topic_status": fields.get("topic_status", "open"),
            "is_blocked": fields.get("is_blocked", False),
            "bot_blocked": fields.get("bot_blocked", False),
            "marketing_opt_in": fields.get("marketing_opt_in", False),
            "marketing_opted_out": fields.get("marketing_opted_out", False),
            "profile_message_id": fields.get("profile_message_id", None),
            "profile_content_hash": fields.get("profile_content_hash", None),
            "profile_pin_pending": fields.get("profile_pin_pending", False),
            "profile_pinned_message_id": fields.get("profile_pinned_message_id", None),
            "topic_title_cached": fields.get("topic_title_cached", None),
            "topic_creation_uncertain": fields.get("topic_creation_uncertain", False),
            "topic_creation_op_id": fields.get("topic_creation_op_id", None),
            "topic_creation_error": fields.get("topic_creation_error", ""),
            "profile_creation_uncertain": fields.get("profile_creation_uncertain", False),
            "profile_creation_op_id": fields.get("profile_creation_op_id", None),
            "profile_creation_topic_id": fields.get("profile_creation_topic_id", None),
            "profile_creation_error": fields.get("profile_creation_error", ""),
            "primary_label": fields.get("primary_label", "new"),
            "primary_label_display": fields.get("primary_label_display", None),
            "workflow_status": fields.get("workflow_status", "new"),
            "game": fields.get("game", None),
            "source": fields.get("source", None),
            "bonus": fields.get("bonus", None),
            "assigned_staff": fields.get("assigned_staff", None),
        }
        self.users[uid] = row
        if row["topic_id"] is not None:
            self.topics[int(row["topic_id"])] = uid
        return row

    async def user(self, uid):
        row = self.users.get(uid)
        return dict(row) if row else None

    async def by_topic(self, tid):
        for row in self.users.values():
            if row.get("topic_id") == tid:
                return dict(row)
        return None

    async def profile_parts(self, uid):
        return [], [], [], {"count": 0, "amount": 0}

    async def begin_topic_creation_intent(self, uid, *, expected_topic_id=None, op_id=None):
        row = self.users[uid]
        if row.get("topic_creation_uncertain") or row.get("topic_creation_op_id") is not None:
            return {
                "status": "blocked_uncertain",
                "op_id": row.get("topic_creation_op_id"),
                "topic_id": row.get("topic_id"),
            }
        cur_tid = row.get("topic_id")
        if expected_topic_id is None and cur_tid is not None:
            return {"status": "already_assigned", "op_id": None, "topic_id": int(cur_tid)}
        if expected_topic_id is not None and cur_tid is not None and int(cur_tid) != int(expected_topic_id):
            return {"status": "already_assigned", "op_id": None, "topic_id": int(cur_tid)}
        token = str(op_id or uuid.uuid4())
        row["topic_creation_uncertain"] = True
        row["topic_creation_op_id"] = token
        row["topic_creation_error"] = f"Topic creation in progress (op={token})"
        return {"status": "created", "op_id": token, "topic_id": cur_tid}

    async def abort_topic_creation_intent(self, uid, op_id):
        row = self.users[uid]
        if not op_id or row.get("topic_creation_op_id") != str(op_id):
            return False
        row["topic_creation_uncertain"] = False
        row["topic_creation_op_id"] = None
        row["topic_creation_error"] = ""
        return True

    async def assign_topic(
        self,
        uid,
        topic_id,
        *,
        title_cached=None,
        expected_op_id=None,
        require_unresolved_intent=False,
        actor_id=None,
        audit_action=None,
        return_result=False,
    ):
        target_tid = int(topic_id)
        row = self.users.get(uid)
        if not row:
            if return_result:
                return {"status": "not_found", "reason": "customer_not_found", "detail": "Customer not found."}
            raise ValueError("Customer must exist before topic assignment")
        user_conflict = any(
            int(other_uid) != int(uid) and other.get("topic_id") is not None and int(other["topic_id"]) == target_tid
            for other_uid, other in self.users.items()
        )
        topic_conflict = target_tid in self.topics and int(self.topics[target_tid]) != int(uid)
        if user_conflict or topic_conflict:
            payload = {
                "status": "conflict",
                "reason": "topic_owned_by_another_customer",
                "topic_id": target_tid,
                "detail": f"Forum topic {target_tid} is already mapped to another customer.",
            }
            if return_result:
                return payload
            raise TopicOwnershipConflictError(payload["detail"], topic_id=target_tid)
        prev_op = row.get("topic_creation_op_id")
        has_unresolved = bool(row.get("topic_creation_uncertain") or prev_op is not None)
        if require_unresolved_intent and not has_unresolved:
            payload = {
                "status": "no_unresolved_intent",
                "reason": "no_unresolved_topic_intent",
                "topic_id": target_tid,
                "detail": "Customer has no unresolved topic creation intent.",
            }
            return payload if return_result else False
        if expected_op_id is not None and prev_op != str(expected_op_id):
            payload = {
                "status": "stale_op_id",
                "reason": "stale_operation_id",
                "topic_id": target_tid,
                "detail": "Topic creation operation ID is stale or does not match the current pending intent.",
            }
            return payload if return_result else False
        old_tid = row.get("topic_id")
        if old_tid is not None and int(old_tid) != target_tid and self.topics.get(int(old_tid)) == uid:
            del self.topics[int(old_tid)]
        row["topic_id"] = target_tid
        self.topics[target_tid] = uid
        row["topic_status"] = "open"
        row["profile_message_id"] = None
        row["profile_content_hash"] = None
        row["profile_pin_pending"] = False
        row["profile_pinned_message_id"] = None
        row["topic_title_cached"] = title_cached
        row["topic_creation_uncertain"] = False
        row["topic_creation_op_id"] = None
        row["topic_creation_error"] = ""
        row["profile_creation_uncertain"] = False
        row["profile_creation_op_id"] = None
        row["profile_creation_topic_id"] = None
        row["profile_creation_error"] = ""
        if actor_id is not None and audit_action:
            self.audit.append((uid, actor_id, audit_action, f"topic_id={target_tid}"))
        return {"status": "assigned", "topic_id": target_tid, "cleared_op_id": prev_op} if return_result else True

    async def mark_topic_creation_uncertain(self, uid, error="", *, op_id=None):
        row = self.users[uid]
        if op_id is not None and row.get("topic_creation_op_id") != str(op_id):
            return False
        row["topic_creation_uncertain"] = True
        row["topic_creation_error"] = error
        return True

    async def clear_topic_creation_uncertain(
        self,
        uid,
        actor_id,
        *,
        expected_op_id=None,
        require_unresolved_intent=False,
        return_result=False,
    ):
        row = self.users.get(uid)
        if not row:
            return {"status": "not_found", "detail": "Customer not found."} if return_result else False
        prev_op = row.get("topic_creation_op_id")
        has_unresolved = bool(row.get("topic_creation_uncertain") or prev_op is not None)
        if require_unresolved_intent and not has_unresolved:
            return {"status": "no_unresolved_intent", "detail": "Customer has no unresolved topic creation intent."} if return_result else False
        if expected_op_id is not None and prev_op != str(expected_op_id):
            return {"status": "stale_op_id", "detail": "Topic creation operation ID is stale or does not match the current pending intent."} if return_result else False
        row["topic_creation_uncertain"] = False
        row["topic_creation_op_id"] = None
        row["topic_creation_error"] = ""
        self.audit.append((uid, actor_id, "topic_reconciled_clear", ""))
        return {"status": "cleared", "cleared_op_id": prev_op} if return_result else True

    async def mark_topic(self, uid, status):
        self.users[uid]["topic_status"] = status

    async def begin_profile_creation_intent(self, uid, *, expected_topic_id, op_id=None):
        row = self.users[uid]
        if row.get("topic_id") is None or int(row["topic_id"]) != int(expected_topic_id):
            return {"status": "stale_topic", "op_id": None}
        if row.get("profile_creation_uncertain") or row.get("profile_creation_op_id") is not None:
            return {"status": "blocked_uncertain", "op_id": row.get("profile_creation_op_id")}
        token = str(op_id or uuid.uuid4())
        row["profile_creation_uncertain"] = True
        row["profile_creation_op_id"] = token
        row["profile_creation_topic_id"] = int(expected_topic_id)
        row["profile_creation_error"] = f"Profile creation in progress for topic {int(expected_topic_id)} (op={token})"
        return {"status": "created", "op_id": token}

    async def abort_profile_creation_intent(self, uid, op_id, *, expected_topic_id=None):
        row = self.users[uid]
        if not op_id or row.get("profile_creation_op_id") != str(op_id):
            return False
        if expected_topic_id is not None and row.get("topic_id") != int(expected_topic_id):
            return False
        row["profile_creation_uncertain"] = False
        row["profile_creation_op_id"] = None
        row["profile_creation_topic_id"] = None
        row["profile_creation_error"] = ""
        return True

    async def profile_id(
        self,
        uid,
        message_id,
        *,
        content_hash=None,
        expected_topic_id=None,
        expected_op_id=None,
        require_unresolved_intent=False,
        pin_pending=None,
        actor_id=None,
        audit_action=None,
        return_result=False,
    ):
        target_pid = int(message_id)
        row = self.users.get(uid)
        if not row:
            return {"status": "not_found", "detail": "Customer not found."} if return_result else False
        msg_conflict = any(
            int(other_uid) != int(uid)
            and other.get("profile_message_id") is not None
            and int(other["profile_message_id"]) == target_pid
            for other_uid, other in self.users.items()
        )
        if msg_conflict:
            payload = {
                "status": "conflict",
                "reason": "profile_message_owned_by_another_customer",
                "message_id": target_pid,
                "detail": f"Message {target_pid} is already assigned as another customer's profile.",
            }
            if return_result:
                return payload
            raise ProfileOwnershipConflictError(payload["detail"], message_id=target_pid)
        if expected_topic_id is not None:
            exp_tid = int(expected_topic_id)
            if row.get("topic_id") != exp_tid:
                payload = {"status": "stale_topic", "detail": "Customer topic mapping changed."}
                return payload if return_result else False
            if exp_tid in self.topics and int(self.topics[exp_tid]) != int(uid):
                payload = {"status": "conflict", "detail": "Forum topic mapping conflicts with another customer."}
                if return_result:
                    return payload
                raise ProfileOwnershipConflictError(payload["detail"], message_id=target_pid)
        prev_op = row.get("profile_creation_op_id")
        has_unresolved = bool(row.get("profile_creation_uncertain") or prev_op is not None)
        if require_unresolved_intent and not has_unresolved:
            payload = {"status": "no_unresolved_intent", "detail": "Customer has no unresolved profile creation intent."}
            return payload if return_result else False
        if expected_op_id is not None and prev_op != str(expected_op_id):
            payload = {"status": "stale_op_id", "detail": "Profile creation operation ID is stale or does not match."}
            return payload if return_result else False
        row["profile_message_id"] = target_pid
        row["profile_content_hash"] = content_hash
        if pin_pending is not None:
            row["profile_pin_pending"] = bool(pin_pending)
            row["profile_pinned_message_id"] = None if pin_pending else target_pid
        row["profile_creation_uncertain"] = False
        row["profile_creation_op_id"] = None
        row["profile_creation_topic_id"] = None
        row["profile_creation_error"] = ""
        if actor_id is not None and audit_action:
            self.audit.append((uid, actor_id, audit_action, f"profile_message_id={target_pid}"))
        return {"status": "assigned", "profile_message_id": target_pid, "cleared_op_id": prev_op} if return_result else True

    async def mark_profile_pinned(self, uid, message_id, *, expected_topic_id=None):
        row = self.users[uid]
        if row.get("profile_message_id") != int(message_id):
            return False
        if expected_topic_id is not None and row.get("topic_id") != int(expected_topic_id):
            return False
        row["profile_pin_pending"] = False
        row["profile_pinned_message_id"] = int(message_id)
        return True

    async def update_profile_cache(self, uid, *, content_hash=None, title_cached=None, expected_topic_id=None):
        row = self.users[uid]
        if expected_topic_id is not None and row.get("topic_id") != int(expected_topic_id):
            return False
        if content_hash is not None:
            row["profile_content_hash"] = content_hash
        if title_cached is not None:
            row["topic_title_cached"] = title_cached
        return True

    async def mark_profile_creation_uncertain(self, uid, *, expected_topic_id=None, error="", op_id=None):
        row = self.users[uid]
        if expected_topic_id is not None and row.get("topic_id") != int(expected_topic_id):
            return False
        if op_id is not None and row.get("profile_creation_op_id") != str(op_id):
            return False
        row["profile_creation_uncertain"] = True
        if expected_topic_id is not None and row.get("profile_creation_topic_id") is None:
            row["profile_creation_topic_id"] = int(expected_topic_id)
        row["profile_creation_error"] = error
        return True

    async def clear_profile_creation_uncertain(
        self,
        uid,
        actor_id,
        *,
        expected_topic_id=None,
        expected_op_id=None,
        require_unresolved_intent=False,
        return_result=False,
    ):
        row = self.users.get(uid)
        if not row:
            return {"status": "not_found", "detail": "Customer not found."} if return_result else False
        if expected_topic_id is not None and row.get("topic_id") != int(expected_topic_id):
            return {"status": "stale_topic", "detail": "Topic mapping changed."} if return_result else False
        prev_op = row.get("profile_creation_op_id")
        has_unresolved = bool(row.get("profile_creation_uncertain") or prev_op is not None)
        if require_unresolved_intent and not has_unresolved:
            return {"status": "no_unresolved_intent", "detail": "Customer has no unresolved profile creation intent."} if return_result else False
        if expected_op_id is not None and prev_op != str(expected_op_id):
            return {"status": "stale_op_id", "detail": "Profile creation operation ID is stale or does not match."} if return_result else False
        row["profile_creation_uncertain"] = False
        row["profile_creation_op_id"] = None
        row["profile_creation_topic_id"] = None
        row["profile_creation_error"] = ""
        self.audit.append((uid, actor_id, "profile_reconciled_clear", ""))
        return {"status": "cleared", "cleared_op_id": prev_op} if return_result else True

    async def opt_in(self, uid, enabled):
        row = self.users[uid]
        row["marketing_opt_in"] = bool(enabled)
        row["marketing_opted_out"] = not bool(enabled)
        if not enabled:
            for j in self.outbox.values():
                if j["user_id"] == uid and j["direction"] == "broadcast":
                    if j["state"] == STATE_PENDING or (
                        j["state"] == STATE_PROCESSING and j.get("delivery_phase") != PHASE_SENDING
                    ):
                        j["state"] = STATE_SKIPPED
                        j["skip_reason"] = "customer_opted_out"
                        j["claim_token"] = None
                        j["delivery_phase"] = PHASE_RECORDED
                        if j["broadcast_id"] is not None:
                            self._reconcile(j["broadcast_id"])

    async def set_blocked(self, uid, blocked, actor=1, reason=""):
        self.users[uid]["is_blocked"] = bool(blocked)
        return True

    def create_broadcast(self, state=BROADCAST_QUEUED, queued_count=1, source=COUNT_SOURCE_ORIGINAL):
        bid = self._next_bid
        self._next_bid += 1
        self.broadcasts[bid] = {
            "id": bid,
            "state": state,
            "queued_count": queued_count,
            "queued_count_source": source,
            "completed_at": None,
        }
        return bid

    def _reconcile(self, bid):
        b = self.broadcasts.get(bid)
        if not b:
            return
        kids = [j for j in self.outbox.values() if j["broadcast_id"] == bid]
        if any(j["state"] in (STATE_PENDING, STATE_PROCESSING) for j in kids):
            return
        if any(j["state"] == STATE_DEAD for j in kids):
            b["state"] = BROADCAST_COMPLETED_WITH_ERRORS
        elif any(j["state"] == STATE_SKIPPED for j in kids):
            b["state"] = BROADCAST_COMPLETED_WITH_SKIPS
        b["completed_at"] = datetime.now(timezone.utc)

    async def outbox_enqueue(self, uid, direction, source_chat=None, source_message=None, body=None, broadcast_id=None):
        jid = self._next_jid
        self._next_jid += 1
        self.outbox[jid] = {
            "id": jid,
            "user_id": uid,
            "direction": direction,
            "source_chat_id": source_chat,
            "source_message_id": source_message,
            "body": body,
            "broadcast_id": broadcast_id,
            "state": STATE_PENDING,
            "attempts": 0,
            "claim_token": None,
            "delivery_phase": None,
            "skip_reason": None,
            "last_error": "",
            "telegram_message_id": None,
            "created_at": datetime.now(timezone.utc),
            "first_attempt_at": None,
            "next_attempt": datetime.now(timezone.utc),
        }
        return jid

    async def outbox_claim(self, directions=None, *, lease_seconds=120):
        dirs = set(directions or (SUPPORT_DIRECTIONS + NOTIFICATION_DIRECTIONS))
        now = datetime.now(timezone.utc)
        for jid in sorted(self.outbox):
            j = self.outbox[jid]
            if j["direction"] in dirs and j["state"] == STATE_PENDING and j["next_attempt"] <= now:
                j["state"] = STATE_PROCESSING
                j["claim_token"] = str(uuid.uuid4())
                j["delivery_phase"] = PHASE_CLAIMED
                j["first_attempt_at"] = j["first_attempt_at"] or now
                j["attempts"] += 1
                return dict(j)
        return None

    async def outbox_authorize_and_mark_sending(self, job_id, claim_token, *, lease_seconds=120):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return {"status": "claim_lost", "skip_reason": None, "already_recorded": False}
        u = self.users.get(j["user_id"])
        skip = None
        if not u:
            skip = "customer_not_found"
        elif u.get("is_blocked"):
            skip = "customer_blocked"
        elif j["direction"] == "broadcast":
            if u.get("marketing_opted_out"):
                skip = "customer_opted_out"
            elif u.get("bot_blocked"):
                skip = "telegram_unreachable"
            elif not u.get("marketing_opt_in"):
                skip = "consent_not_confirmed"
        if skip is not None:
            j["state"] = STATE_SKIPPED
            j["skip_reason"] = skip
            j["delivery_phase"] = PHASE_RECORDED
            if j["broadcast_id"] is not None:
                self._reconcile(j["broadcast_id"])
            return {"status": "skipped", "skip_reason": skip, "already_recorded": True}
        j["delivery_phase"] = PHASE_SENDING
        return {"status": "authorized", "skip_reason": None, "already_recorded": False}

    async def outbox_reset_phase(self, job_id, claim_token, phase=PHASE_CLAIMED):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return False
        j["delivery_phase"] = phase
        return True

    async def outbox_result(
        self, job_id, claim_token, outcome, *, error="", retry_seconds=0, skip_reason=None, telegram_message_id=None
    ):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return False
        if outcome == STATE_SENT:
            j["state"] = STATE_SENT
            j["telegram_message_id"] = telegram_message_id
        elif outcome == STATE_SKIPPED:
            j["state"] = STATE_SKIPPED
            j["skip_reason"] = skip_reason
        elif outcome == "retry":
            j["state"] = STATE_PENDING
            j["claim_token"] = None
            j["delivery_phase"] = None
            j["last_error"] = error
            j["next_attempt"] = datetime.now(timezone.utc) + timedelta(seconds=retry_seconds)
        elif outcome == STATE_DEAD:
            j["state"] = STATE_DEAD
            j["last_error"] = error
        else:
            j["state"] = outcome
            j["last_error"] = error
        if j["broadcast_id"] is not None:
            self._reconcile(j["broadcast_id"])
        return True

    async def profile_queue_enqueue(self, uid):
        entry = self.profile_queue.get(uid)
        now = datetime.now(timezone.utc)
        if entry is None:
            self.profile_queue[uid] = {
                "user_id": uid,
                "attempts": 0,
                "generation": 1,
                "next_attempt": now,
                "last_error": "",
            }
            return 1
        entry["generation"] += 1
        entry["attempts"] = 0
        entry["next_attempt"] = min(entry["next_attempt"], now)
        entry["last_error"] = ""
        return entry["generation"]

    async def profile_queue_claim(self):
        now = datetime.now(timezone.utc)
        for uid, entry in list(self.profile_queue.items()):
            if entry["next_attempt"] <= now:
                entry["attempts"] += 1
                entry["next_attempt"] = now + timedelta(minutes=2)
                return {
                    "user_id": uid,
                    "attempts": entry["attempts"],
                    "generation": entry["generation"],
                    "topic_id": self.users[uid]["topic_id"],
                }
        return None

    async def profile_queue_done(self, uid, generation=None):
        entry = self.profile_queue.get(uid)
        if not entry:
            return False
        if generation is not None and entry["generation"] != int(generation):
            return False
        del self.profile_queue[uid]
        return True

    async def profile_queue_retry(self, uid, retry_seconds, error="", generation=None):
        entry = self.profile_queue.get(uid)
        if not entry:
            return False
        if generation is not None and entry["generation"] != int(generation):
            return False
        entry["next_attempt"] = datetime.now(timezone.utc) + timedelta(seconds=retry_seconds)
        entry["last_error"] = error
        return True

    def close(self):
        self.closed_count += 1


def _cfg(**overrides):
    defaults = dict(
        group_id=-100999,
        owner_ids={1},
        seed_staff=set(),
        max_delivery_attempts=2,
        broadcast_gap=1.0,
        support_min_interval=0.0,
        mirror_gap=0.1,
        profile_gap=0.1,
        delivery_lease_seconds=120,
        telegram_api_call_timeout=5.0,
        worker_shutdown_timeout=2.0,
        reconcile_interval=60.0,
        account_encryption_key="",
        account_secret_storage_enabled=False,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# 1A. Opt-out after claim (during rate-limit wait) cancels pre-send processing job cleanly & skips send.
def test_optout_after_claim_before_external_send_skips_without_sending():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(101, topic_id=1001, marketing_opt_in=True, marketing_opted_out=False)
        bid = db.create_broadcast(queued_count=1)
        jid = await db.outbox_enqueue(101, "broadcast", body="Promo", broadcast_id=bid)

        api = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=500)))
        s = bot.State(_cfg(), db)

        # Case A: Customer updates consent flag directly while worker waits in rate limiter.
        async def wait_and_optout_flag(lane, shutdown_event=None, *, scope="global"):
            db.users[101]["marketing_opt_in"] = False
            db.users[101]["marketing_opted_out"] = True
            return True

        s.rate_limiter.acquire = wait_and_optout_flag
        claimed = await db.outbox_claim(NOTIFICATION_DIRECTIONS)
        res = await bot.deliver_job(SimpleNamespace(bot=api), s, claimed)

        assert res == DeliveryResult(DeliveryOutcome.SKIPPED, "customer_opted_out")
        assert res.already_recorded is True
        assert db.outbox[jid]["state"] == STATE_SKIPPED
        assert db.outbox[jid]["skip_reason"] == "customer_opted_out"
        assert db.broadcasts[bid]["state"] == BROADCAST_COMPLETED_WITH_SKIPS
        api.send_message.assert_not_awaited()

        # Case B: /optout runs while a broadcast job is in processing (pre-sending phase) -> cancels it immediately.
        db.users[101]["marketing_opt_in"] = True
        db.users[101]["marketing_opted_out"] = False
        bid2 = db.create_broadcast(queued_count=1)
        jid2 = await db.outbox_enqueue(101, "broadcast", body="Promo 2", broadcast_id=bid2)

        async def wait_and_invoke_optout(lane, shutdown_event=None, *, scope="global"):
            await db.opt_in(101, False)
            return True

        s.rate_limiter.acquire = wait_and_invoke_optout
        claimed2 = await db.outbox_claim(NOTIFICATION_DIRECTIONS)
        with pytest.raises(ClaimLostError):
            await bot.deliver_job(SimpleNamespace(bot=api), s, claimed2)
        assert db.outbox[jid2]["state"] == STATE_SKIPPED
        assert db.outbox[jid2]["skip_reason"] == "customer_opted_out"
        assert db.broadcasts[bid2]["state"] == BROADCAST_COMPLETED_WITH_SKIPS
        api.send_message.assert_not_awaited()

    asyncio.run(case())


# 1B. Blocking after claim (during rate-limit wait) skips atomically before external API call.
def test_blocking_after_claim_before_external_send_skips_atomically():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(102, topic_id=1002, is_blocked=False)
        jid = await db.outbox_enqueue(102, "staff", source_chat=-100999, source_message=44)

        api = SimpleNamespace(copy_message=AsyncMock(return_value=SimpleNamespace(message_id=501)))
        s = bot.State(_cfg(), db)

        async def wait_and_block(lane, shutdown_event=None, *, scope="global"):
            await db.set_blocked(102, True, actor=1, reason="blocked mid-wait")
            return True

        s.rate_limiter.acquire = wait_and_block
        claimed = await db.outbox_claim(SUPPORT_DIRECTIONS)
        res = await bot.deliver_job(SimpleNamespace(bot=api), s, claimed)

        assert res == DeliveryResult(DeliveryOutcome.SKIPPED, "customer_blocked")
        assert res.already_recorded is True
        assert db.outbox[jid]["state"] == STATE_SKIPPED
        assert db.outbox[jid]["skip_reason"] == "customer_blocked"
        api.copy_message.assert_not_awaited()

    asyncio.run(case())


# 2. Worker shutdown runs in post_stop() BEFORE Telegram client shutdown; post_shutdown() is idempotent.
def test_post_stop_drains_workers_before_telegram_client_shutdown_and_is_idempotent():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(201, topic_id=2001)
        jid = await db.outbox_enqueue(201, "customer", source_chat=201, source_message=9)

        events = []
        tg_client_open = [True]
        started = asyncio.Event()
        release = asyncio.Event()

        async def fake_copy(**kwargs):
            started.set()
            await release.wait()
            # Telegram HTTP client MUST still be open during post_stop drain!
            assert tg_client_open[0] is True
            events.append("telegram_call_finished")
            return SimpleNamespace(message_id=9101)

        s = bot.State(_cfg(worker_shutdown_timeout=3.0), db)
        app = SimpleNamespace(bot=SimpleNamespace(copy_message=AsyncMock(side_effect=fake_copy)), bot_data={"state": s})
        s.tasks.append(
            asyncio.create_task(
                support_worker(app, s, ensure_topic_fn=bot.ensure_support_topic),
                name="support-outbox",
            )
        )
        s.support_wakeup.set()
        await asyncio.wait_for(started.wait(), timeout=2.0)

        stop_task = asyncio.create_task(bot.post_stop(app))
        await asyncio.sleep(0.05)
        assert db.closed_count == 0
        release.set()
        await asyncio.wait_for(stop_task, timeout=2.0)
        events.append("post_stop_done")

        # Simulate python-telegram-bot closing Telegram HTTP client between post_stop and post_shutdown
        tg_client_open[0] = False
        events.append("telegram_client_closed")

        await bot.post_shutdown(app)
        events.append("post_shutdown_done")

        # Idempotent repeated calls & partial startup safety
        await bot.post_stop(app)
        await bot.post_shutdown(app)
        await bot.post_stop(SimpleNamespace(bot_data={}))
        await bot.post_shutdown(SimpleNamespace(bot_data={}))

        assert db.outbox[jid]["state"] == STATE_SENT
        assert db.closed_count == 1
        assert events == [
            "telegram_call_finished",
            "post_stop_done",
            "telegram_client_closed",
            "post_shutdown_done",
        ]

    asyncio.run(case())
    source = (Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8")
    assert ".post_stop(post_stop)" in source
    assert ".post_shutdown(post_shutdown)" in source


# 3. RetryAfter is strictly bounded by MAX_DELIVERY_ATTEMPTS across all 4 workers + cooldown rechecked.
def test_retry_after_bounded_across_all_workers_and_cooldown_rechecked():
    async def case():
        # A. Support worker exhausts RetryAfter limit -> marks dead, preserves job, surfaces notice.
        db = StatefulPass2DB()
        db.seed_user(301, topic_id=3001, marketing_opt_in=True)
        sjid = await db.outbox_enqueue(301, "staff", source_chat=-100999, source_message=15)
        db.outbox[sjid]["attempts"] = 1  # Next claim will be attempt #2 == max_delivery_attempts(2)

        tg_bot = SimpleNamespace(
            copy_message=AsyncMock(side_effect=RetryAfter(timedelta(seconds=2))),
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=7100)),
        )
        s = bot.State(_cfg(max_delivery_attempts=2), db)
        s.rate_limiter.support_min_interval = 0.0
        stask = asyncio.create_task(support_worker(SimpleNamespace(bot=tg_bot), s, ensure_topic_fn=bot.ensure_support_topic))
        s.support_wakeup.set()
        for _ in range(50):
            if db.outbox[sjid]["state"] == STATE_DEAD:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.support_wakeup.set()
        await asyncio.wait_for(stask, timeout=2.0)

        assert db.outbox[sjid]["state"] == STATE_DEAD
        assert "Rate limit retries exhausted" in db.outbox[sjid]["last_error"]
        tg_bot.send_message.assert_awaited()

        # B. Notification worker exhausts RetryAfter limit -> marks dead & reconciles parent.
        s.shutdown_event.clear()
        s.rate_limiter._private_flood_until = 0.0
        s.rate_limiter._global_flood_until = 0.0
        s.rate_limiter.broadcast_gap = 0.0
        bid = db.create_broadcast(queued_count=1)
        bjid = await db.outbox_enqueue(301, "broadcast", body="Hi", broadcast_id=bid)
        db.outbox[bjid]["attempts"] = 1
        tg_bot_n = SimpleNamespace(send_message=AsyncMock(side_effect=RetryAfter(1)))
        ntask = asyncio.create_task(notification_worker(SimpleNamespace(bot=tg_bot_n), s))
        s.broadcast_wakeup.set()
        for _ in range(50):
            if db.outbox[bjid]["state"] == STATE_DEAD:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.broadcast_wakeup.set()
        await asyncio.wait_for(ntask, timeout=2.0)

        assert db.outbox[bjid]["state"] == STATE_DEAD
        assert db.broadcasts[bid]["state"] == BROADCAST_COMPLETED_WITH_ERRORS

        # C. Mirror exhausts RetryAfter limit -> marks mirror dead.
        mirror_db = SimpleNamespace(
            outbox_claim_mirror=AsyncMock(
                return_value={
                    "id": 99,
                    "claim_token": "tok-99",
                    "attempts": 2,
                    "existing_user_id": 301,
                    "is_blocked": False,
                    "topic_id": 3001,
                    "topic_status": "open",
                    "body": "Hi",
                }
            ),
            outbox_mirror_mark_sending=AsyncMock(return_value=True),
            outbox_mirror_result=AsyncMock(return_value=True),
        )
        ms = bot.State(_cfg(max_delivery_attempts=2), mirror_db)
        ms.rate_limiter.mirror_gap = 0.0
        tg_bot_m = SimpleNamespace(send_message=AsyncMock(side_effect=RetryAfter(3)))
        await mirror_one_broadcast(SimpleNamespace(bot=tg_bot_m), ms)
        assert mirror_db.outbox_mirror_result.await_args.args[2] == STATE_DEAD

        # D. Profile worker exhausts RetryAfter limit -> stops retrying with generation-fenced done.
        db.profile_queue[301] = {
            "user_id": 301,
            "attempts": 1,
            "generation": 1,
            "next_attempt": datetime.now(timezone.utc),
            "last_error": "",
        }
        ps = bot.State(_cfg(max_delivery_attempts=2), db)
        ps.rate_limiter.profile_gap = 0.0

        async def always_flood(st, tg, uid):
            raise RetryAfter(2)

        ptask = asyncio.create_task(profile_worker(SimpleNamespace(bot=tg_bot_m), ps, refresh_profile_fn=always_flood))
        ps.profile_wakeup.set()
        for _ in range(50):
            if 301 not in db.profile_queue:
                break
            await asyncio.sleep(0.01)
        ps.shutdown_event.set()
        ps.profile_wakeup.set()
        await asyncio.wait_for(ptask, timeout=2.0)
        assert 301 not in db.profile_queue

        # E. Rate limiter rechecks active cooldown after waking from an earlier sleep.
        rl = TelegramRateLimiter(support_min_interval=0.0)
        rl._group_flood_until = time.monotonic() + 0.08

        async def extend_cooldown_mid_sleep():
            await asyncio.sleep(0.03)
            rl._group_flood_until = time.monotonic() + 0.14

        ext_task = asyncio.create_task(extend_cooldown_mid_sleep())
        t0 = time.monotonic()
        ok = await rl.acquire("support", scope="group")
        elapsed = time.monotonic() - t0
        await ext_task
        assert ok is True
        assert elapsed >= 0.15

    asyncio.run(case())


# 4 & 5. Profile queue generation fencing + profile maintenance never blocks support topic + stale write rejected.
def test_profile_generation_fencing_and_nonblocking_topic_and_stale_write_rejection():
    async def case():
        # Part A: New profile refresh (gen=2) arriving during gen=1 is NOT deleted or postponed.
        db = StatefulPass2DB()
        db.seed_user(401, topic_id=4001)
        await db.profile_queue_enqueue(401)
        s = bot.State(_cfg(max_delivery_attempts=3), db)
        s.rate_limiter.profile_gap = 0.0

        runs = []

        async def refresh_and_enqueue_second(st, tg, uid):
            runs.append(len(runs) + 1)
            if len(runs) == 1:
                # A newer profile change arrives while gen=1 is executing!
                gen2 = await db.profile_queue_enqueue(uid)
                assert gen2 == 2
            return None

        ptask = asyncio.create_task(
            profile_worker(SimpleNamespace(bot=MagicMock()), s, refresh_profile_fn=refresh_and_enqueue_second)
        )
        s.profile_wakeup.set()
        for _ in range(80):
            if len(runs) >= 2 and 401 not in db.profile_queue:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.profile_wakeup.set()
        await asyncio.wait_for(ptask, timeout=2.0)
        assert runs == [1, 2]
        assert 401 not in db.profile_queue

        # Part B: Slow profile send does NOT block ensure_support_topic, AND stale topic write is discarded!
        db.seed_user(402, topic_id=4100, topic_status="open", profile_message_id=None, topic_title_cached="🆕 New | User 402")
        s2 = bot.State(_cfg(), db)
        in_profile_send = asyncio.Event()
        release_profile_send = asyncio.Event()

        async def slow_profile_send(**kwargs):
            in_profile_send.set()
            await release_profile_send.wait()
            return SimpleNamespace(message_id=8880)

        tg_bot = SimpleNamespace(
            send_message=AsyncMock(side_effect=slow_profile_send),
            pin_chat_message=AsyncMock(),
            reopen_forum_topic=AsyncMock(side_effect=TelegramError("Bad Request: message thread not found")),
            create_forum_topic=AsyncMock(return_value=SimpleNamespace(message_thread_id=4200)),
        )

        profile_task = asyncio.create_task(bot.refresh_profile(s2, tg_bot, 402))
        await asyncio.wait_for(in_profile_send.wait(), timeout=2.0)

        # While refresh_profile is awaiting Telegram send_message on topic 4100,
        # ensure_support_topic MUST proceed immediately without deadlocking on s2.lock(402)!
        recovered_tid = await asyncio.wait_for(
            bot.ensure_support_topic(s2, tg_bot, 402, force_recover=True),
            timeout=1.0,
        )
        assert recovered_tid == 4200
        assert db.users[402]["topic_id"] == 4200

        # Now let the stale profile send for old topic 4100 finish: it MUST NOT overwrite topic 4200's profile_message_id!
        release_profile_send.set()
        await asyncio.wait_for(profile_task, timeout=2.0)
        assert db.users[402]["topic_id"] == 4200
        assert db.users[402]["profile_message_id"] is None
        tg_bot.pin_chat_message.assert_not_awaited()

        # Part C: Two concurrent refresh_profile calls serialize via profile_lock (never overlap).
        db.seed_user(403, topic_id=4300, profile_message_id=10, profile_content_hash="old", topic_title_cached="🆕 New | User 403")
        active = [0]
        max_active = [0]

        async def tracked_edit(*args, **kwargs):
            active[0] += 1
            max_active[0] = max(max_active[0], active[0])
            await asyncio.sleep(0.02)
            active[0] -= 1

        tg_serial = SimpleNamespace(edit_message_text=AsyncMock(side_effect=tracked_edit))
        await asyncio.gather(
            bot.refresh_profile(s2, tg_serial, 403),
            bot.refresh_profile(s2, tg_serial, 403),
        )
        assert max_active[0] == 1

    asyncio.run(case())


# 6. Ambiguous topic creation timeout persists uncertainty, blocks duplicate creation, and reconciles.
def test_ambiguous_topic_creation_timeout_and_authorized_reconciliation():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(501, topic_id=None)
        s = bot.State(_cfg(owner_ids={1}), db)
        tg_bot = SimpleNamespace(
            create_forum_topic=AsyncMock(side_effect=asyncio.TimeoutError("Read timed out")),
        )

        with pytest.raises(AmbiguousTopicCreationError):
            await bot.ensure_support_topic(s, tg_bot, 501)

        assert db.users[501]["topic_creation_uncertain"] is True
        assert tg_bot.create_forum_topic.await_count == 1

        # Second call MUST NOT call create_forum_topic again while uncertain!
        with pytest.raises(AmbiguousTopicCreationError):
            await bot.ensure_support_topic(s, tg_bot, 501)
        assert tg_bot.create_forum_topic.await_count == 1

        # Authorized staff reconciles by linking the topic Telegram actually created (5501).
        msg = SimpleNamespace(message_thread_id=1, reply_text=AsyncMock())
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100999),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(args=["501", "5501"], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_topic_cmd(upd, ctx)

        assert db.users[501]["topic_id"] == 5501
        assert db.users[501]["topic_creation_uncertain"] is False
        assert any(a[2] == "topic_reconciled_linked" for a in db.audit)

        # Also verify 'recreate' reconciliation path clears uncertainty.
        db.seed_user(502, topic_id=None, topic_creation_uncertain=True, topic_creation_error="Timed out")
        ctx2 = SimpleNamespace(args=["502", "recreate"], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_topic_cmd(upd, ctx2)
        assert db.users[502]["topic_creation_uncertain"] is False
        assert any(a[2] == "topic_reconciled_clear" for a in db.audit)

    asyncio.run(case())


# 7. Ambiguous profile creation timeout persists uncertainty, blocks duplicate pins, and reconciles.
def test_ambiguous_profile_creation_timeout_and_authorized_reconciliation():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(601, topic_id=6001, profile_message_id=None, topic_title_cached="🆕 New | User 601")
        s = bot.State(_cfg(owner_ids={1}), db)
        tg_bot = SimpleNamespace(
            send_message=AsyncMock(side_effect=TelegramError("Timed out")),
            pin_chat_message=AsyncMock(),
        )

        retry = await bot.refresh_profile(s, tg_bot, 601)
        assert retry is None
        assert db.users[601]["profile_creation_uncertain"] is True
        assert tg_bot.send_message.await_count == 1

        # Subsequent refresh MUST NOT blindly call send_message again while uncertain!
        retry2 = await bot.refresh_profile(s, tg_bot, 601)
        assert retry2 is None
        assert tg_bot.send_message.await_count == 1
        tg_bot.pin_chat_message.assert_not_awaited()

        # Authorized staff replies to the bot-generated profile message (6601) inside customer's topic.
        reply_profile = SimpleNamespace(
            message_id=6601,
            chat=SimpleNamespace(id=-100999),
            message_thread_id=6001,
            from_user=SimpleNamespace(id=999999, is_bot=True),
            text="📌 CUSTOMER PROFILE — WISHWHEEL\n🆔 601\n",
        )
        msg = SimpleNamespace(message_thread_id=6001, reply_text=AsyncMock(), reply_to_message=reply_profile)
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100999),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(
            args=[],
            bot=SimpleNamespace(id=999999),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_profile_cmd(upd, ctx)

        assert db.users[601]["profile_message_id"] == 6601
        assert db.users[601]["profile_creation_uncertain"] is False
        assert any(a[2] == "profile_reconciled_linked" for a in db.audit)

    asyncio.run(case())


# 8. Historical recipient count reconstruction provenance in migrate() and /bstatus.
def test_historical_broadcast_count_provenance_distinguishes_reconstructed_from_original():
    async def case():
        base_report = {
            "id": 148,
            "status": BROADCAST_COMPLETED_WITH_SKIPS,
            "originally_queued": 145,
            "discrepancy": 0,
            "delivery": {
                "api_confirmed": 0,
                "legacy_sent": 145,
                "sent": 145,
                "pending": 0,
                "processing": 0,
                "skipped": 0,
                "dead": 0,
                "uncertain": 0,
            },
            "mirror": {"sent": 142, "skipped": 3},
            "mirror_total": 145,
            "skip_reasons": {},
            "mirror_skip_reasons": {"topic_closed": 3},
            "errors": [],
            "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "completed_at": datetime(2026, 1, 1, 0, 5, tzinfo=timezone.utc),
        }

        reconstructed_report = dict(base_report, queued_count_source=COUNT_SOURCE_RECONSTRUCTED)
        original_report = dict(base_report, id=200, queued_count_source=COUNT_SOURCE_ORIGINAL)

        db = SimpleNamespace(broadcast_report=AsyncMock(side_effect=[reconstructed_report, original_report]))
        s = bot.State(_cfg(owner_ids={1}), db)
        msg = SimpleNamespace(reply_text=AsyncMock())
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100999),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(args=["148"], application=SimpleNamespace(bot_data={"state": s}))

        await bot.broadcast_status(upd, ctx)
        text_legacy = msg.reply_text.await_args.args[0]
        assert "reconstructed_from_legacy_rows" in text_legacy
        assert "original total unverified" in text_legacy
        assert "Originally queued (original_recorded)" not in text_legacy

        ctx.args = ["200"]
        await bot.broadcast_status(upd, ctx)
        text_orig = msg.reply_text.await_args.args[0]
        assert "Originally queued (original_recorded): 145" in text_orig

    asyncio.run(case())

    # Verify Database.migrate() adds queued_count_source and sets reconstructed_from_legacy_rows on backfill.
    db_src = (Path(__file__).resolve().parents[1] / "database.py").read_text(encoding="utf-8")
    assert '("queued_count_source", "TEXT")' in db_src
    assert "queued_count_source = %s" in db_src
    assert "COUNT_SOURCE_RECONSTRUCTED" in db_src
    assert "COUNT_SOURCE_ORIGINAL" in db_src
