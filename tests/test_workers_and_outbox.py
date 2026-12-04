"""Offline behavioral regression tests for separated workers, claim fencing,
delivery outcome accounting, topic recovery, mirrors, reconciliation, and shutdown."""
import asyncio
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from telegram.error import RetryAfter, TelegramError

import bot
from crm import retry_after_seconds
from delivery_types import (
    BROADCAST_CANCELLED,
    BROADCAST_COMPLETED,
    BROADCAST_COMPLETED_WITH_ERRORS,
    BROADCAST_COMPLETED_WITH_SKIPS,
    BROADCAST_COMPLETED_WITH_UNCERTAIN,
    BROADCAST_PROCESSING,
    BROADCAST_QUEUED,
    DeliveryOutcome,
    DeliveryResult,
    NOTIFICATION_DIRECTIONS,
    PHASE_CLAIMED,
    PHASE_RECORDED,
    PHASE_SENDING,
    PHASE_UNCERTAIN,
    STATE_DEAD,
    STATE_PENDING,
    STATE_PROCESSING,
    STATE_SENT,
    STATE_SKIPPED,
    STATE_UNCERTAIN,
    SUPPORT_DIRECTIONS,
)
from delivery_workers import (
    mirror_one_broadcast,
    mirror_worker,
    notification_worker,
    support_worker,
)


class FakeDatabase:
    """In-memory behavioral fake implementing direction lanes, UUID fencing,
    mirror tracking, and broadcast parent reconciliation."""

    def __init__(self):
        self.users = {}
        self.topics = {}
        self.outbox = {}
        self.mirrors = {}
        self.broadcasts = {}
        self.profile_queue = set()
        self.audit = []
        self._next_job_id = 1
        self._next_broadcast_id = 1
        self.closed = False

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
            "topic_title_cached": fields.get("topic_title_cached", None),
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
            self.topics[row["topic_id"]] = uid
        return row

    async def user(self, uid):
        row = self.users.get(uid)
        return dict(row) if row else None

    async def assign_topic(self, uid, topic_id, *, title_cached=None):
        row = self.users[uid]
        old = row.get("topic_id")
        if old and old != topic_id:
            self.topics.pop(old, None)
        row["topic_id"] = topic_id
        row["topic_status"] = "open"
        row["profile_message_id"] = None
        row["profile_content_hash"] = None
        row["topic_title_cached"] = title_cached
        self.topics[topic_id] = uid

    async def mark_topic(self, uid, status):
        self.users[uid]["topic_status"] = status

    async def mark_bot_blocked(self, uid, blocked=True):
        self.users[uid]["bot_blocked"] = bool(blocked)

    async def profile_queue_enqueue(self, uid):
        self.profile_queue.add(uid)
        return True

    async def register_and_enqueue_incoming(self, user, source_chat_id, source_message_id):
        existing = self.users.get(user.id)
        if existing and existing.get("is_blocked"):
            return {"status": "blocked", "job_id": None}
        if existing is None:
            self.seed_user(user.id, name=user.full_name or "User", username=user.username or "")
        else:
            existing["name"] = user.full_name or existing["name"]
            existing["username"] = user.username or ""
            existing["bot_blocked"] = False
        key = f"customer:{source_chat_id}:{source_message_id}"
        for j in self.outbox.values():
            if j["idempotency_key"] == key:
                return {"status": "duplicate", "job_id": None}
        jid = await self.outbox_enqueue(
            user.id, "customer", source_chat_id, source_message_id, key=key
        )
        return {"status": "enqueued", "job_id": jid}

    async def outbox_enqueue(
        self, uid, direction, source_chat=None, source_message=None, body=None, key=None, broadcast_id=None
    ):
        key = key or f"{direction}:{source_chat}:{source_message}:{self._next_job_id}"
        for j in self.outbox.values():
            if j["idempotency_key"] == key:
                return None
        jid = self._next_job_id
        self._next_job_id += 1
        self.outbox[jid] = {
            "id": jid,
            "user_id": uid,
            "direction": direction,
            "source_chat_id": source_chat,
            "source_message_id": source_message,
            "body": body,
            "idempotency_key": key,
            "broadcast_id": broadcast_id,
            "state": STATE_PENDING,
            "attempts": 0,
            "claim_token": None,
            "delivery_phase": None,
            "delivery_verified": None,
            "skip_reason": None,
            "telegram_message_id": None,
            "last_error": "",
            "created_at": datetime.now(timezone.utc),
            "first_attempt_at": None,
            "delivered_at": None,
            "finished_at": None,
            "next_attempt": datetime.now(timezone.utc),
            "locked_until": None,
        }
        return jid

    async def reap_expired_sending_jobs(self, directions=None):
        dirs = set(directions or (SUPPORT_DIRECTIONS + NOTIFICATION_DIRECTIONS))
        now = datetime.now(timezone.utc)
        reaped = []
        for j in self.outbox.values():
            if (
                j["direction"] in dirs
                and j["state"] == STATE_PROCESSING
                and j["locked_until"] is not None
                and j["locked_until"] < now
                and j["delivery_phase"] == PHASE_SENDING
            ):
                j["state"] = STATE_UNCERTAIN
                j["locked_until"] = None
                j["finished_at"] = now
                j["delivery_phase"] = PHASE_UNCERTAIN
                j["delivery_verified"] = False
                reaped.append(dict(j))
                if j["broadcast_id"] is not None:
                    self._reconcile_sync(j["broadcast_id"])
        return reaped

    async def outbox_claim(self, directions=None, *, lease_seconds=120):
        dirs = set(directions or (SUPPORT_DIRECTIONS + NOTIFICATION_DIRECTIONS))
        await self.reap_expired_sending_jobs(dirs)
        now = datetime.now(timezone.utc)
        for jid in sorted(self.outbox):
            j = self.outbox[jid]
            if j["direction"] not in dirs:
                continue
            ready = (j["state"] == STATE_PENDING and j["next_attempt"] <= now) or (
                j["state"] == STATE_PROCESSING
                and j["locked_until"] is not None
                and j["locked_until"] < now
                and j["delivery_phase"] != PHASE_SENDING
            )
            if not ready:
                continue
            # Per-customer FIFO check within the lane
            blocked_by_earlier = any(
                other["user_id"] == j["user_id"]
                and other["direction"] in dirs
                and other["state"] in (STATE_PENDING, STATE_PROCESSING)
                and other["id"] < j["id"]
                for other in self.outbox.values()
            )
            if blocked_by_earlier:
                continue
            j["state"] = STATE_PROCESSING
            j["claim_token"] = str(uuid.uuid4())
            j["delivery_phase"] = PHASE_CLAIMED
            j["first_attempt_at"] = j["first_attempt_at"] or now
            j["locked_until"] = now + timedelta(seconds=lease_seconds)
            j["attempts"] += 1
            if j["broadcast_id"] is not None:
                b = self.broadcasts.get(j["broadcast_id"])
                if b and b["state"] == BROADCAST_QUEUED:
                    b["state"] = BROADCAST_PROCESSING
            return dict(j)
        return None

    async def outbox_mark_sending(self, job_id, claim_token, *, lease_seconds=120):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return False
        j["delivery_phase"] = PHASE_SENDING
        j["locked_until"] = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)
        return True

    async def outbox_reset_phase(self, job_id, claim_token, phase=PHASE_CLAIMED):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return False
        j["delivery_phase"] = phase
        return True

    async def outbox_renew_lease(self, job_id, claim_token, *, lease_seconds=120):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return False
        j["locked_until"] = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)
        return True

    async def outbox_result(
        self, job_id, claim_token, outcome, *, error="", retry_seconds=0, skip_reason=None, telegram_message_id=None
    ):
        j = self.outbox.get(job_id)
        if not j or j["state"] != STATE_PROCESSING or j["claim_token"] != str(claim_token):
            return False
        now = datetime.now(timezone.utc)
        if outcome == STATE_SENT:
            j["state"] = STATE_SENT
            j["delivered_at"] = now
            j["finished_at"] = now
            j["locked_until"] = None
            j["delivery_phase"] = PHASE_RECORDED
            j["delivery_verified"] = True
            j["telegram_message_id"] = telegram_message_id
            j["skip_reason"] = None
            j["last_error"] = ""
            if j["direction"] == "broadcast" and job_id not in self.mirrors:
                self.mirrors[job_id] = {
                    "id": job_id,
                    "state": STATE_PENDING,
                    "attempts": 0,
                    "claim_token": None,
                    "delivery_phase": None,
                    "skip_reason": None,
                    "telegram_message_id": None,
                    "last_error": "",
                    "next_attempt": now,
                    "locked_until": None,
                    "finished_at": None,
                }
        elif outcome == STATE_SKIPPED:
            j["state"] = STATE_SKIPPED
            j["finished_at"] = now
            j["locked_until"] = None
            j["delivery_phase"] = PHASE_RECORDED
            j["delivery_verified"] = False
            j["skip_reason"] = skip_reason or "skipped"
            j["last_error"] = ""
        elif outcome == "retry":
            j["state"] = STATE_PENDING
            j["locked_until"] = None
            j["claim_token"] = None
            j["delivery_phase"] = None
            j["next_attempt"] = now + timedelta(seconds=max(1, int(retry_seconds or 1)))
            j["last_error"] = error
        elif outcome == STATE_UNCERTAIN:
            j["state"] = STATE_UNCERTAIN
            j["finished_at"] = now
            j["locked_until"] = None
            j["delivery_phase"] = PHASE_UNCERTAIN
            j["delivery_verified"] = False
            j["last_error"] = error
        elif outcome == STATE_DEAD:
            j["state"] = STATE_DEAD
            j["finished_at"] = now
            j["locked_until"] = None
            j["delivery_phase"] = PHASE_RECORDED
            j["delivery_verified"] = False
            j["last_error"] = error
        if j["broadcast_id"] is not None:
            self._reconcile_sync(j["broadcast_id"])
        return True

    async def outbox_claim_mirror(self, *, lease_seconds=120):
        now = datetime.now(timezone.utc)
        for jid in sorted(self.mirrors):
            m = self.mirrors[jid]
            ready = (m["state"] == STATE_PENDING and m["next_attempt"] <= now) or (
                m["state"] == STATE_PROCESSING
                and m["locked_until"] is not None
                and m["locked_until"] < now
                and m["delivery_phase"] != PHASE_SENDING
            )
            if not ready:
                continue
            o = self.outbox[jid]
            u = self.users.get(o["user_id"])
            m["state"] = STATE_PROCESSING
            m["claim_token"] = str(uuid.uuid4())
            m["delivery_phase"] = PHASE_CLAIMED
            m["attempts"] += 1
            m["locked_until"] = now + timedelta(seconds=lease_seconds)
            return {
                "id": jid,
                "attempts": m["attempts"],
                "claim_token": m["claim_token"],
                "user_id": o["user_id"],
                "body": o["body"],
                "broadcast_id": o["broadcast_id"],
                "existing_user_id": u["user_id"] if u else None,
                "topic_id": u["topic_id"] if u else None,
                "topic_status": u["topic_status"] if u else None,
                "is_blocked": u["is_blocked"] if u else False,
            }
        return None

    async def outbox_mirror_mark_sending(self, job_id, claim_token, *, lease_seconds=120):
        m = self.mirrors.get(job_id)
        if not m or m["state"] != STATE_PROCESSING or m["claim_token"] != str(claim_token):
            return False
        m["delivery_phase"] = PHASE_SENDING
        m["locked_until"] = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)
        return True

    async def outbox_mirror_result(
        self, job_id, claim_token, outcome, *, error="", retry_seconds=0, skip_reason=None, telegram_message_id=None
    ):
        m = self.mirrors.get(job_id)
        if not m or m["state"] != STATE_PROCESSING or m["claim_token"] != str(claim_token):
            return False
        now = datetime.now(timezone.utc)
        if outcome == STATE_SENT:
            m["state"] = STATE_SENT
            m["finished_at"] = now
            m["locked_until"] = None
            m["telegram_message_id"] = telegram_message_id
            m["last_error"] = ""
        elif outcome == STATE_SKIPPED:
            m["state"] = STATE_SKIPPED
            m["finished_at"] = now
            m["locked_until"] = None
            m["skip_reason"] = skip_reason
            m["last_error"] = error
        elif outcome == "retry":
            m["state"] = STATE_PENDING
            m["locked_until"] = None
            m["claim_token"] = None
            m["delivery_phase"] = None
            m["next_attempt"] = now + timedelta(seconds=max(1, int(retry_seconds or 1)))
            m["last_error"] = error
        elif outcome == STATE_UNCERTAIN:
            m["state"] = STATE_UNCERTAIN
            m["finished_at"] = now
            m["locked_until"] = None
            m["last_error"] = error
        elif outcome == STATE_DEAD:
            m["state"] = STATE_DEAD
            m["finished_at"] = now
            m["locked_until"] = None
            m["last_error"] = error
        return True

    def create_broadcast(self, author_id=1, body="Promo", state=BROADCAST_QUEUED, queued_count=0):
        bid = self._next_broadcast_id
        self._next_broadcast_id += 1
        self.broadcasts[bid] = {
            "id": bid,
            "author_id": author_id,
            "body": body,
            "label": None,
            "state": state,
            "queued_count": queued_count,
            "created_at": datetime.now(timezone.utc),
            "confirmed_at": datetime.now(timezone.utc) if state != "draft" else None,
            "completed_at": None,
        }
        return bid

    def _reconcile_sync(self, bid):
        parent = self.broadcasts.get(bid)
        if not parent or parent["state"] in ("draft", BROADCAST_CANCELLED):
            return parent["state"] if parent else None
        children = [j for j in self.outbox.values() if j["direction"] == "broadcast" and j["broadcast_id"] == bid]
        counts = {s: sum(1 for j in children if j["state"] == s) for s in (
            STATE_PENDING, STATE_PROCESSING, STATE_SENT, STATE_SKIPPED, STATE_DEAD, STATE_UNCERTAIN
        )}
        if counts[STATE_PROCESSING] > 0 or (
            counts[STATE_PENDING] > 0
            and (counts[STATE_SENT] + counts[STATE_SKIPPED] + counts[STATE_DEAD] + counts[STATE_UNCERTAIN]) > 0
        ):
            parent["state"] = BROADCAST_PROCESSING
            parent["completed_at"] = None
        elif counts[STATE_PENDING] > 0:
            parent["state"] = BROADCAST_QUEUED
            parent["completed_at"] = None
        elif counts[STATE_UNCERTAIN] > 0:
            parent["state"] = BROADCAST_COMPLETED_WITH_UNCERTAIN
            parent["completed_at"] = parent["completed_at"] or datetime.now(timezone.utc)
        elif counts[STATE_DEAD] > 0:
            parent["state"] = BROADCAST_COMPLETED_WITH_ERRORS
            parent["completed_at"] = parent["completed_at"] or datetime.now(timezone.utc)
        elif counts[STATE_SKIPPED] > 0:
            parent["state"] = BROADCAST_COMPLETED_WITH_SKIPS
            parent["completed_at"] = parent["completed_at"] or datetime.now(timezone.utc)
        else:
            parent["state"] = BROADCAST_COMPLETED
            parent["completed_at"] = parent["completed_at"] or datetime.now(timezone.utc)
        return parent["state"]

    async def reconcile_broadcast(self, bid):
        return self._reconcile_sync(bid)

    async def reconcile_open_broadcasts(self):
        return {
            bid: self._reconcile_sync(bid)
            for bid, b in self.broadcasts.items()
            if b["state"] in (BROADCAST_QUEUED, BROADCAST_PROCESSING)
        }

    def close(self):
        self.closed = True


def _make_cfg(**overrides):
    defaults = dict(
        group_id=-100555,
        owner_ids={1},
        seed_staff=set(),
        max_delivery_attempts=3,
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


# 1. Support jobs are processed independently of notification backlog.
def test_support_jobs_processed_independently_of_broadcast_backlog():
    async def case():
        db = FakeDatabase()
        for uid in range(1, 51):
            db.seed_user(uid, topic_id=1000 + uid, marketing_opt_in=True)
            await db.outbox_enqueue(uid, "broadcast", body=f"Promo {uid}", key=f"broadcast:1:{uid}", broadcast_id=1)
        db.seed_user(999, topic_id=2999)
        support_job_id = await db.outbox_enqueue(999, "customer", source_chat=999, source_message=42)

        api = SimpleNamespace(
            copy_message=AsyncMock(return_value=SimpleNamespace(message_id=8888)),
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=7777)),
        )
        app = SimpleNamespace(bot=api)
        s = bot.State(_make_cfg(), db)

        task = asyncio.create_task(support_worker(app, s, ensure_topic_fn=bot.ensure_support_topic))
        s.support_wakeup.set()
        for _ in range(50):
            if db.outbox[support_job_id]["state"] == STATE_SENT:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.support_wakeup.set()
        await asyncio.wait_for(task, timeout=2.0)

        assert db.outbox[support_job_id]["state"] == STATE_SENT
        assert db.outbox[support_job_id]["telegram_message_id"] == 8888
        # Support worker must NEVER touch broadcast backlog jobs!
        broadcast_jobs = [j for j in db.outbox.values() if j["direction"] == "broadcast"]
        assert all(j["state"] == STATE_PENDING for j in broadcast_jobs)
        api.send_message.assert_not_awaited()

    asyncio.run(case())


# 2. Staff replies are not delayed by staff mirror jobs.
def test_staff_replies_not_delayed_by_mirror_backlog():
    async def case():
        db = FakeDatabase()
        db.seed_user(10, topic_id=5010, marketing_opt_in=True)
        for idx in range(1, 20):
            bjid = await db.outbox_enqueue(10, "broadcast", body=f"B{idx}", key=f"broadcast:{idx}:10", broadcast_id=idx)
            db.outbox[bjid]["state"] = STATE_SENT
            db.mirrors[bjid] = {
                "id": bjid,
                "state": STATE_PENDING,
                "attempts": 0,
                "claim_token": None,
                "delivery_phase": None,
                "skip_reason": None,
                "telegram_message_id": None,
                "last_error": "",
                "next_attempt": datetime.now(timezone.utc),
                "locked_until": None,
                "finished_at": None,
            }
        reply_id = await db.outbox_enqueue(10, "staff", source_chat=-100555, source_message=333)

        api = SimpleNamespace(
            copy_message=AsyncMock(return_value=SimpleNamespace(message_id=9001)),
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=9002)),
        )
        s = bot.State(_make_cfg(), db)
        task = asyncio.create_task(support_worker(SimpleNamespace(bot=api), s, ensure_topic_fn=bot.ensure_support_topic))
        s.support_wakeup.set()
        for _ in range(50):
            if db.outbox[reply_id]["state"] == STATE_SENT:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.support_wakeup.set()
        await asyncio.wait_for(task, timeout=2.0)

        assert db.outbox[reply_id]["state"] == STATE_SENT
        assert db.outbox[reply_id]["telegram_message_id"] == 9001
        # Mirror backlog remained completely untouched by support worker.
        assert all(m["state"] == STATE_PENDING for m in db.mirrors.values())

    asyncio.run(case())


# 3 & 6. Incoming messages persist before Telegram topic operations; duplicate ignored without error reply.
def test_incoming_customer_message_persists_before_topic_ops_and_deduplicates():
    async def case():
        db = FakeDatabase()
        s = bot.State(_make_cfg(), db)
        tg_bot = SimpleNamespace(
            create_forum_topic=AsyncMock(side_effect=AssertionError("Must not create topic in handler")),
            edit_forum_topic=AsyncMock(side_effect=AssertionError("Must not edit topic in handler")),
            send_message=AsyncMock(side_effect=AssertionError("Must not send profile in handler")),
        )
        msg = SimpleNamespace(
            chat=SimpleNamespace(id=700),
            message_id=1234,
            reply_text=AsyncMock(),
        )
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=700, type="private"),
            effective_user=SimpleNamespace(id=700, full_name="Alice", first_name="Alice", username="alice"),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(bot=tg_bot, application=SimpleNamespace(bot_data={"state": s}))

        await bot.customer_message(update, ctx)
        assert len(db.outbox) == 1
        assert s.support_wakeup.is_set()
        tg_bot.create_forum_topic.assert_not_awaited()
        msg.reply_text.assert_not_awaited()

        # Duplicate Telegram update must NOT create a second job or send an error reply.
        s.support_wakeup.clear()
        await bot.customer_message(update, ctx)
        assert len(db.outbox) == 1
        assert not s.support_wakeup.is_set()
        msg.reply_text.assert_not_awaited()

    asyncio.run(case())


# 4. Missing topics resolve/create and definitively deleted topics recover correctly.
def test_missing_and_deleted_topics_recover_during_support_delivery():
    async def case():
        db = FakeDatabase()
        db.seed_user(801, topic_id=None)
        s = bot.State(_make_cfg(), db)

        # Case A: Brand-new customer with no mapped topic -> ensure_support_topic creates one.
        tg_bot = SimpleNamespace(
            create_forum_topic=AsyncMock(return_value=SimpleNamespace(message_thread_id=4100)),
            copy_message=AsyncMock(return_value=SimpleNamespace(message_id=5001)),
            reopen_forum_topic=AsyncMock(),
        )
        res = await bot.deliver_job(
            SimpleNamespace(bot=tg_bot),
            s,
            {"user_id": 801, "direction": "customer", "source_chat_id": 801, "source_message_id": 11},
        )
        assert res == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=5001)
        assert db.users[801]["topic_id"] == 4100
        assert 801 in db.profile_queue

        # Case B: Existing topic was definitively deleted -> copy fails with thread not found,
        # reopen fails with thread not found, replacement topic is created and message delivered.
        tg_bot2 = SimpleNamespace(
            copy_message=AsyncMock(
                side_effect=[
                    TelegramError("Bad Request: message thread not found"),
                    SimpleNamespace(message_id=5002),
                ]
            ),
            reopen_forum_topic=AsyncMock(side_effect=TelegramError("Bad Request: message thread not found")),
            create_forum_topic=AsyncMock(return_value=SimpleNamespace(message_thread_id=4200)),
        )
        res2 = await bot.deliver_job(
            SimpleNamespace(bot=tg_bot2),
            s,
            {"user_id": 801, "direction": "customer", "source_chat_id": 801, "source_message_id": 12},
        )
        assert res2 == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=5002)
        assert db.users[801]["topic_id"] == 4200
        assert 4100 not in db.topics
        assert db.topics[4200] == 801

    asyncio.run(case())


# 5. Temporary Telegram errors do NOT recreate topics.
def test_temporary_telegram_error_does_not_recreate_topic():
    async def case():
        db = FakeDatabase()
        db.seed_user(802, topic_id=4300, topic_status="closed")
        s = bot.State(_make_cfg(), db)
        tg_bot = SimpleNamespace(
            reopen_forum_topic=AsyncMock(side_effect=TelegramError("Timed out")),
            create_forum_topic=AsyncMock(),
        )
        with pytest.raises(TelegramError):
            await bot.ensure_support_topic(s, tg_bot, 802)
        tg_bot.create_forum_topic.assert_not_awaited()
        assert db.users[802]["topic_id"] == 4300

    asyncio.run(case())


# 7, 8, 9, 10, 11, 12, 13. Skipped/failed/sent accounting and mirror creation discipline.
def test_delivery_outcomes_never_falsely_mark_sent_or_mirror_skips_and_failures():
    async def case():
        db = FakeDatabase()
        bid = db.create_broadcast(queued_count=6)
        db.seed_user(1, topic_id=101, is_blocked=True, marketing_opt_in=True)
        db.seed_user(2, topic_id=102, marketing_opt_in=True, marketing_opted_out=True)
        db.seed_user(3, topic_id=103, marketing_opt_in=False, marketing_opted_out=False)
        db.seed_user(4, topic_id=104, marketing_opt_in=True, marketing_opted_out=False)
        db.seed_user(5, topic_id=105, marketing_opt_in=True, marketing_opted_out=False)
        db.seed_user(6, topic_id=106, bot_blocked=True, marketing_opt_in=True)

        j_blocked = await db.outbox_enqueue(1, "broadcast", body="Hi", key=f"broadcast:{bid}:1", broadcast_id=bid)
        j_optout = await db.outbox_enqueue(2, "broadcast", body="Hi", key=f"broadcast:{bid}:2", broadcast_id=bid)
        j_legacy_ok = await db.outbox_enqueue(3, "broadcast", body="Hi", key=f"broadcast:{bid}:3", broadcast_id=bid)
        j_failed = await db.outbox_enqueue(4, "broadcast", body="Hi", key=f"broadcast:{bid}:4", broadcast_id=bid)
        j_sent = await db.outbox_enqueue(5, "broadcast", body="Hi", key=f"broadcast:{bid}:5", broadcast_id=bid)
        j_unreachable = await db.outbox_enqueue(6, "broadcast", body="Hi", key=f"broadcast:{bid}:6", broadcast_id=bid)

        async def fake_send(chat_id, text):
            if chat_id == 4:
                raise TelegramError("Forbidden: bot was blocked by the user")
            return SimpleNamespace(message_id=6000 + chat_id)

        api = SimpleNamespace(send_message=AsyncMock(side_effect=fake_send))
        s = bot.State(_make_cfg(broadcast_gap=1.0), db)
        s.rate_limiter.broadcast_gap = 0.0  # Keep test instant while exercising full worker

        task = asyncio.create_task(notification_worker(SimpleNamespace(bot=api), s))
        s.broadcast_wakeup.set()
        for _ in range(100):
            if db.broadcasts[bid]["state"] == BROADCAST_COMPLETED_WITH_ERRORS:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.broadcast_wakeup.set()
        await asyncio.wait_for(task, timeout=2.0)

        assert db.outbox[j_blocked]["state"] == STATE_SKIPPED
        assert db.outbox[j_blocked]["skip_reason"] == "customer_blocked"
        assert db.outbox[j_optout]["state"] == STATE_SKIPPED
        assert db.outbox[j_optout]["skip_reason"] == "customer_opted_out"
        assert db.outbox[j_unreachable]["state"] == STATE_SKIPPED
        assert db.outbox[j_unreachable]["skip_reason"] == "telegram_unreachable"
        # Existing Facebook-onboarded customer (opt_in=False, opted_out=False) delivers without /optin.
        assert db.outbox[j_legacy_ok]["state"] == STATE_SENT
        assert db.outbox[j_legacy_ok]["delivery_verified"] is True
        assert db.outbox[j_legacy_ok]["telegram_message_id"] == 6003
        assert db.outbox[j_failed]["state"] == STATE_DEAD
        assert db.users[4]["bot_blocked"] is True
        assert db.outbox[j_sent]["state"] == STATE_SENT
        assert db.outbox[j_sent]["delivery_verified"] is True
        assert db.outbox[j_sent]["telegram_message_id"] == 6005

        # Mirror jobs exist ONLY for the confirmed SENT deliveries!
        assert sorted(db.mirrors.keys()) == sorted([j_legacy_ok, j_sent])
        assert j_blocked not in db.mirrors
        assert j_optout not in db.mirrors
        assert j_unreachable not in db.mirrors
        assert j_failed not in db.mirrors
        assert db.broadcasts[bid]["state"] == BROADCAST_COMPLETED_WITH_ERRORS

    asyncio.run(case())


# 14. Mirror failures or missing/closed topics NEVER resend customer messages.
def test_mirror_failure_and_closed_topic_never_resend_customer_message():
    async def case():
        db = FakeDatabase()
        db.seed_user(21, topic_id=210, topic_status="closed", marketing_opt_in=True)
        db.seed_user(22, topic_id=220, topic_status="open", marketing_opt_in=True)
        j1 = await db.outbox_enqueue(21, "broadcast", body="Offer", key="broadcast:9:21", broadcast_id=9)
        j2 = await db.outbox_enqueue(22, "broadcast", body="Offer", key="broadcast:9:22", broadcast_id=9)
        for jid in (j1, j2):
            db.outbox[jid]["state"] = STATE_SENT
            db.outbox[jid]["delivery_verified"] = True
            db.mirrors[jid] = {
                "id": jid,
                "state": STATE_PENDING,
                "attempts": 0,
                "claim_token": None,
                "delivery_phase": None,
                "skip_reason": None,
                "telegram_message_id": None,
                "last_error": "",
                "next_attempt": datetime.now(timezone.utc),
                "locked_until": None,
                "finished_at": None,
            }

        tg_bot = SimpleNamespace(
            send_message=AsyncMock(side_effect=TelegramError("Forbidden: not enough rights")),
            reopen_forum_topic=AsyncMock(side_effect=AssertionError("Mirror must NEVER reopen closed topics")),
        )
        s = bot.State(_make_cfg(), db)
        s.rate_limiter.mirror_gap = 0.0

        assert await mirror_one_broadcast(SimpleNamespace(bot=tg_bot), s) is True
        assert db.mirrors[j1]["state"] == STATE_SKIPPED
        assert db.mirrors[j1]["skip_reason"] == "topic_closed"

        assert await mirror_one_broadcast(SimpleNamespace(bot=tg_bot), s) is True
        assert db.mirrors[j2]["state"] == STATE_DEAD

        # Customer outbox jobs remain SENT and are never re-queued; no private chat send occurred.
        assert db.outbox[j1]["state"] == STATE_SENT
        assert db.outbox[j2]["state"] == STATE_SENT
        for call in tg_bot.send_message.await_args_list:
            assert call.kwargs["chat_id"] == -100555

    asyncio.run(case())


# 15, 16, 17. Broadcast parent completion reconciliation (including zero-recipient and historical).
def test_broadcast_reconciliation_states_and_zero_recipient_and_no_historical_resend():
    async def case():
        db = FakeDatabase()
        db.seed_user(1, marketing_opt_in=True)

        # Zero-recipient batch
        b_zero = db.create_broadcast(state=BROADCAST_QUEUED, queued_count=0)
        assert await db.reconcile_broadcast(b_zero) == BROADCAST_COMPLETED
        assert db.broadcasts[b_zero]["completed_at"] is not None

        # Completed with skips
        b_skips = db.create_broadcast(state=BROADCAST_QUEUED, queued_count=2)
        j1 = await db.outbox_enqueue(1, "broadcast", body="A", key=f"broadcast:{b_skips}:1", broadcast_id=b_skips)
        j2 = await db.outbox_enqueue(1, "broadcast", body="A", key=f"broadcast:{b_skips}:2", broadcast_id=b_skips)
        db.outbox[j1]["state"] = STATE_SENT
        db.outbox[j2]["state"] = STATE_SKIPPED
        assert await db.reconcile_broadcast(b_skips) == BROADCAST_COMPLETED_WITH_SKIPS

        # Completed with uncertain
        b_unc = db.create_broadcast(state=BROADCAST_QUEUED, queued_count=1)
        j3 = await db.outbox_enqueue(1, "broadcast", body="A", key=f"broadcast:{b_unc}:1", broadcast_id=b_unc)
        db.outbox[j3]["state"] = STATE_UNCERTAIN
        assert await db.reconcile_broadcast(b_unc) == BROADCAST_COMPLETED_WITH_UNCERTAIN

        # Historical stuck parent with all sent children reconciles without changing jobs back to pending
        b_hist = db.create_broadcast(state=BROADCAST_QUEUED, queued_count=1)
        j4 = await db.outbox_enqueue(1, "broadcast", body="Old", key=f"broadcast:{b_hist}:1", broadcast_id=b_hist)
        db.outbox[j4]["state"] = STATE_SENT
        db.outbox[j4]["delivery_verified"] = None  # Legacy sent
        await db.reconcile_open_broadcasts()
        assert db.broadcasts[b_hist]["state"] == BROADCAST_COMPLETED
        assert db.outbox[j4]["state"] == STATE_SENT
        assert db.outbox[j4]["delivery_verified"] is None  # Never fabricated as verified!

    asyncio.run(case())


# 18. Legacy recorded sent results are NOT misrepresented as verified deliveries in /bstatus & /bcheck.
def test_legacy_sent_distinguished_from_api_confirmed_in_bstatus_and_bcheck():
    async def case():
        report = {
            "id": 148,
            "status": BROADCAST_COMPLETED_WITH_SKIPS,
            "originally_queued": 145,
            "discrepancy": 0,
            "delivery": {
                "api_confirmed": 10,
                "legacy_sent": 135,
                "sent": 145,
                "pending": 0,
                "processing": 0,
                "skipped": 0,
                "dead": 0,
                "uncertain": 0,
            },
            "mirror": {"sent": 142, "pending": 0, "processing": 0, "skipped": 3, "dead": 0, "uncertain": 0},
            "mirror_total": 145,
            "skip_reasons": {},
            "mirror_skip_reasons": {"topic_closed": 2, "topic_missing": 1},
            "errors": [],
            "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "completed_at": datetime(2026, 1, 1, 0, 5, tzinfo=timezone.utc),
        }
        check_data = {
            "user": {
                "user_id": 55,
                "name": "Legacy Player",
                "is_blocked": False,
                "bot_blocked": False,
                "marketing_opt_in": True,
                "marketing_opted_out": False,
            },
            "delivery": {
                "id": 900,
                "state": STATE_SENT,
                "delivery_verified": None,
                "attempts": 1,
                "skip_reason": None,
                "telegram_message_id": None,
                "delivered_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
                "finished_at": None,
                "last_error": "",
                "mirror_state": STATE_SKIPPED,
                "mirror_skip_reason": "topic_closed",
                "mirror_error": "",
            },
        }
        db = SimpleNamespace(
            broadcast_report=AsyncMock(return_value=report),
            broadcast_check=AsyncMock(return_value=check_data),
        )
        s = bot.State(_make_cfg(owner_ids={1}), db)
        msg = SimpleNamespace(reply_text=AsyncMock())
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100555),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(args=["148"], application=SimpleNamespace(bot_data={"state": s}))
        await bot.broadcast_status(update, ctx)
        status_text = msg.reply_text.await_args.args[0]
        assert "BROADCAST #148" in status_text
        assert "Status: Completed with skips" in status_text
        assert "API confirmed: 10" in status_text
        assert "Legacy recorded sent: 135" in status_text
        assert "Skipped: 3" in status_text

        msg.reply_text.reset_mock()
        ctx.args = ["55", "148"]
        await bot.broadcast_check(update, ctx)
        check_text = msg.reply_text.await_args.args[0]
        assert "No (legacy recorded sent)" in check_text
        assert "Staff mirror state: skipped" in check_text
        assert "Staff mirror skip reason: topic_closed" in check_text

    asyncio.run(case())


# 19. Expired claim token cannot overwrite newer result.
def test_expired_claim_token_cannot_overwrite_newer_result():
    async def case():
        db = FakeDatabase()
        db.seed_user(31, topic_id=310)
        jid = await db.outbox_enqueue(31, "customer", source_chat=31, source_message=9)

        claim1 = await db.outbox_claim(SUPPORT_DIRECTIONS)
        token1 = claim1["claim_token"]
        # Simulate lease expiry BEFORE send initiated
        db.outbox[jid]["locked_until"] = datetime.now(timezone.utc) - timedelta(seconds=10)

        claim2 = await db.outbox_claim(SUPPORT_DIRECTIONS)
        token2 = claim2["claim_token"]
        assert token2 != token1

        # Worker 2 finishes and records SENT
        assert await db.outbox_result(jid, token2, STATE_SENT, telegram_message_id=4444) is True
        # Stale worker 1 tries to overwrite with DEAD or RETRY -> MUST be rejected!
        assert await db.outbox_result(jid, token1, STATE_DEAD, error="stale timeout") is False
        assert db.outbox[jid]["state"] == STATE_SENT
        assert db.outbox[jid]["telegram_message_id"] == 4444

    asyncio.run(case())


# 20. Ambiguous external send recorded as uncertain, never auto-resent, surfaced to staff.
def test_ambiguous_send_recorded_uncertain_not_auto_resent_and_surfaced():
    async def case():
        db = FakeDatabase()
        db.seed_user(41, topic_id=410, marketing_opt_in=True)
        bid = db.create_broadcast(queued_count=1)
        bjid = await db.outbox_enqueue(41, "broadcast", body="Hi", key=f"broadcast:{bid}:41", broadcast_id=bid)
        sjid = await db.outbox_enqueue(41, "staff", source_chat=-100555, source_message=88)

        # Broadcast times out after send initiated -> uncertain, NEVER retried, NO mirror.
        tg_bot = SimpleNamespace(
            send_message=AsyncMock(side_effect=asyncio.TimeoutError("Read timed out")),
            copy_message=AsyncMock(side_effect=TelegramError("Bad Gateway")),
        )
        s = bot.State(_make_cfg(), db)
        s.rate_limiter.broadcast_gap = 0.0

        ntask = asyncio.create_task(notification_worker(SimpleNamespace(bot=tg_bot), s))
        s.broadcast_wakeup.set()
        for _ in range(50):
            if db.outbox[bjid]["state"] == STATE_UNCERTAIN:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.broadcast_wakeup.set()
        await asyncio.wait_for(ntask, timeout=2.0)

        assert db.outbox[bjid]["state"] == STATE_UNCERTAIN
        assert db.outbox[bjid]["attempts"] == 1
        assert bjid not in db.mirrors
        assert db.broadcasts[bid]["state"] == BROADCAST_COMPLETED_WITH_UNCERTAIN

        # Support reply hits Bad Gateway after send initiated -> uncertain & surfaced to staff topic.
        s.shutdown_event.clear()
        tg_bot.send_message = AsyncMock(return_value=SimpleNamespace(message_id=7001))
        stask = asyncio.create_task(support_worker(SimpleNamespace(bot=tg_bot), s, ensure_topic_fn=bot.ensure_support_topic))
        s.support_wakeup.set()
        for _ in range(50):
            if db.outbox[sjid]["state"] == STATE_UNCERTAIN:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.support_wakeup.set()
        await asyncio.wait_for(stask, timeout=2.0)

        assert db.outbox[sjid]["state"] == STATE_UNCERTAIN
        tg_bot.send_message.assert_awaited()
        alert_text = tg_bot.send_message.await_args.kwargs["text"]
        assert f"#{sjid}" in alert_text
        assert "/resolvejob" in alert_text

    asyncio.run(case())


# 21. RetryAfter handles both int and timedelta values (PTB 22.5).
def test_retry_after_seconds_handles_int_float_and_timedelta():
    assert retry_after_seconds(5) == 6
    assert retry_after_seconds(0) == 1
    assert retry_after_seconds(2.4) == 3
    assert retry_after_seconds(timedelta(seconds=12)) == 13
    assert retry_after_seconds(timedelta(seconds=0)) == 1
    exc_td = RetryAfter(timedelta(seconds=7))
    assert retry_after_seconds(exc_td.retry_after) == 8


# 22. Graceful worker shutdown completes in-flight job and closes DB ONLY after workers exit.
def test_graceful_shutdown_waits_for_inflight_job_before_closing_db():
    async def case():
        db = FakeDatabase()
        db.seed_user(51, topic_id=510)
        jid = await db.outbox_enqueue(51, "customer", source_chat=51, source_message=7)

        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_copy(**kwargs):
            started.set()
            await release.wait()
            return SimpleNamespace(message_id=9500)

        tg_bot = SimpleNamespace(copy_message=AsyncMock(side_effect=slow_copy))
        s = bot.State(_make_cfg(worker_shutdown_timeout=3.0), db)
        app = SimpleNamespace(bot=tg_bot, bot_data={"state": s})

        s.tasks.append(
            asyncio.create_task(
                support_worker(app, s, ensure_topic_fn=bot.ensure_support_topic),
                name="support-outbox",
            )
        )
        s.support_wakeup.set()
        await asyncio.wait_for(started.wait(), timeout=2.0)

        shutdown_task = asyncio.create_task(bot.post_shutdown(app))
        await asyncio.sleep(0.05)
        # DB must NOT be closed while worker is still finishing in-flight delivery!
        assert db.closed is False

        release.set()
        await asyncio.wait_for(shutdown_task, timeout=3.0)

        assert db.outbox[jid]["state"] == STATE_SENT
        assert db.outbox[jid]["telegram_message_id"] == 9500
        assert db.closed is True

    asyncio.run(case())


def test_mirror_worker_drains_mirror_lane_and_stops_cleanly():
    async def case():
        db = FakeDatabase()
        db.seed_user(61, topic_id=610, topic_status="open", marketing_opt_in=True)
        jid = await db.outbox_enqueue(61, "broadcast", body="Notice", key="broadcast:3:61", broadcast_id=3)
        db.outbox[jid]["state"] = STATE_SENT
        db.mirrors[jid] = {
            "id": jid,
            "state": STATE_PENDING,
            "attempts": 0,
            "claim_token": None,
            "delivery_phase": None,
            "skip_reason": None,
            "telegram_message_id": None,
            "last_error": "",
            "next_attempt": datetime.now(timezone.utc),
            "locked_until": None,
            "finished_at": None,
        }
        tg_bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=9601)))
        s = bot.State(_make_cfg(), db)
        s.rate_limiter.mirror_gap = 0.0

        task = asyncio.create_task(mirror_worker(SimpleNamespace(bot=tg_bot), s))
        s.mirror_wakeup.set()
        for _ in range(50):
            if db.mirrors[jid]["state"] == STATE_SENT:
                break
            await asyncio.sleep(0.01)
        s.shutdown_event.set()
        s.mirror_wakeup.set()
        await asyncio.wait_for(task, timeout=2.0)

        assert db.mirrors[jid]["state"] == STATE_SENT
        assert db.mirrors[jid]["telegram_message_id"] == 9601

    asyncio.run(case())
