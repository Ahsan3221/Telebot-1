"""Behavioral regression tests for reconciliation ownership safety and validation.

Covers:
1. Attempting to assign another customer's existing topic (both users and topics table checks,
   DB conflict rejection, /reconciletopic conflict rejection, and requiring unresolved intent).
2. Concurrent conflicting topic assignment and transaction rollback preserving original mappings
   (including direct verification of Database.assign_topic() + Database.run() rollback behavior
   against WishWheel's legacy unprefixed users and topics tables).
3. Stale reconciliation operation IDs rejected for both topic and profile reconciliation.
4. Profile reconciliation rejecting bare unverifiable IDs and unrelated/conflicting replied
   messages while accepting verified bot-generated customer profile cards.
"""
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

_TESTS_DIR = Path(__file__).resolve().parent
_ROOT_DIR = _TESTS_DIR.parent
for _path in (str(_ROOT_DIR), str(_TESTS_DIR)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

import pytest

import bot
from database import Database
from delivery_types import ProfileOwnershipConflictError, TopicOwnershipConflictError
from test_second_pass_remediation import StatefulPass2DB, _cfg


def _staff_update(user_id=1, thread_id=1, reply_to=None, chat_id=-100999):
    msg = SimpleNamespace(
        chat=SimpleNamespace(id=chat_id),
        message_thread_id=thread_id,
        reply_text=AsyncMock(),
        reply_to_message=reply_to,
    )
    return (
        SimpleNamespace(
            effective_chat=SimpleNamespace(id=chat_id),
            effective_user=SimpleNamespace(id=user_id),
            effective_message=msg,
            message=msg,
        ),
        msg,
    )


def _bot_profile_reply(
    message_id,
    customer_id,
    *,
    chat_id=-100999,
    thread_id=74001,
    sender_id=999999,
    is_bot=True,
    text=None,
    forward_date=None,
):
    if text is None:
        text = (
            "📌 CUSTOMER PROFILE — WISHWHEEL\n"
            "━━━━━━━━━━━━━━━━━━\n"
            f"👤 User {customer_id}\n"
            f"🆔 {customer_id}\n"
        )
    return SimpleNamespace(
        message_id=message_id,
        chat=SimpleNamespace(id=chat_id),
        message_thread_id=thread_id,
        from_user=SimpleNamespace(id=sender_id, is_bot=is_bot) if sender_id is not None else None,
        text=text,
        forward_origin=None,
        forward_from=None,
        forward_date=forward_date,
    )


# 1. Attempting to assign another customer's existing topic is rejected across DB and /reconciletopic.
def test_reject_cross_customer_topic_reassignment_in_db_and_command():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(7001, topic_id=71001)
        db.seed_user(7002, topic_id=71002)
        intent_b = await db.begin_topic_creation_intent(7002, expected_topic_id=71002)
        op_b = intent_b["op_id"]
        s = bot.State(_cfg(owner_ids={1}), db)

        # A. Direct assign_topic conflict raises TopicOwnershipConflictError and preserves both mappings.
        with pytest.raises(TopicOwnershipConflictError):
            await db.assign_topic(7002, 71001, expected_op_id=op_b)
        assert db.users[7001]["topic_id"] == 71001
        assert db.topics[71001] == 7001
        assert db.users[7002]["topic_id"] == 71002
        assert db.topics[71002] == 7002
        assert db.users[7002]["topic_creation_op_id"] == op_b

        # B. /reconciletopic returns sanitized conflict result and never removes or overwrites 7001's mapping.
        upd, msg = _staff_update(user_id=1)
        ctx = SimpleNamespace(
            args=["7002", "71001", op_b],
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_topic_cmd(upd, ctx)
        reply = msg.reply_text.await_args.args[0]
        assert "rejected" in reply.lower()
        assert "another customer" in reply.lower()
        assert db.users[7001]["topic_id"] == 71001
        assert db.topics[71001] == 7001
        assert db.users[7002]["topic_id"] == 71002
        assert db.users[7002]["topic_creation_op_id"] == op_b
        assert 7002 not in db.profile_queue

        # C. Conflict detected even if ONLY topics table has the mapping (simulated table desync).
        db.topics[71999] = 7001
        res_topics_only = await db.assign_topic(7002, 71999, expected_op_id=op_b, return_result=True)
        assert res_topics_only["status"] == "conflict"
        assert db.topics[71999] == 7001
        assert db.users[7002]["topic_id"] == 71002

        # D. Conflict detected even if ONLY users table has the mapping.
        db.seed_user(7003, topic_id=None)
        db.users[7003]["topic_id"] = 71888  # deliberately omit from db.topics
        res_users_only = await db.assign_topic(7002, 71888, expected_op_id=op_b, return_result=True)
        assert res_users_only["status"] == "conflict"
        assert db.users[7003]["topic_id"] == 71888
        assert db.users[7002]["topic_id"] == 71002

        # E. Ordinary reconciliation REQUIRES an unresolved creation intent (healthy customer rejected).
        upd_healthy, msg_healthy = _staff_update(user_id=1)
        ctx_healthy = SimpleNamespace(
            args=["7001", "79999"],
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_topic_cmd(upd_healthy, ctx_healthy)
        assert "no unresolved topic creation intent" in msg_healthy.reply_text.await_args.args[0].lower()
        assert db.users[7001]["topic_id"] == 71001
        assert db.topics[71001] == 7001

    asyncio.run(case())


# 2. Concurrent conflicting topic assignment & full transaction rollback preserving original mapping.
def test_concurrent_conflicting_topic_assignment_and_transaction_rollback():
    async def case():
        # Part A: Concurrent conflicting assignments to the same target topic_id.
        db = StatefulPass2DB()
        db.seed_user(7101, topic_id=72001)
        db.seed_user(7102, topic_id=72002)
        op1 = (await db.begin_topic_creation_intent(7101, expected_topic_id=72001))["op_id"]
        op2 = (await db.begin_topic_creation_intent(7102, expected_topic_id=72002))["op_id"]

        r1, r2 = await asyncio.gather(
            db.assign_topic(
                7101, 72999, expected_op_id=op1, require_unresolved_intent=True, return_result=True
            ),
            db.assign_topic(
                7102, 72999, expected_op_id=op2, require_unresolved_intent=True, return_result=True
            ),
        )
        statuses = sorted([r1["status"], r2["status"]])
        assert statuses == ["assigned", "conflict"]

        if r1["status"] == "assigned":
            winner, loser, loser_orig_tid, loser_op = 7101, 7102, 72002, op2
        else:
            winner, loser, loser_orig_tid, loser_op = 7102, 7101, 72001, op1

        assert db.users[winner]["topic_id"] == 72999
        assert db.topics[72999] == winner
        assert db.users[loser]["topic_id"] == loser_orig_tid
        assert db.topics[loser_orig_tid] == loser
        assert db.users[loser]["topic_creation_op_id"] == loser_op

        # Part B: Verify REAL Database.assign_topic() + Database.run() rolls back the ENTIRE
        # transaction (including an earlier DELETE/UPDATE) if a concurrent race wins INSERT INTO {T}.
        class FakeCursor:
            def __init__(self, conn):
                self.conn = conn
                self.sql_log = []
                self._result = None

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

            def execute(self, sql, params=None):
                self.sql_log.append((sql, params))
                norm = " ".join(sql.split())
                if norm.startswith("SELECT pg_advisory_xact_lock"):
                    self._result = []
                elif "FROM users WHERE user_id=%s OR topic_id=%s" in norm:
                    # Neither user shows conflict yet at initial read.
                    self._result = [{
                        "user_id": 7102,
                        "topic_id": 72002,
                        "topic_creation_uncertain": True,
                        "topic_creation_op_id": "op-race",
                    }]
                elif "FROM topics WHERE topic_id=%s FOR UPDATE" in norm:
                    self._result = None
                elif norm.startswith("DELETE FROM topics"):
                    self.conn.pending_mutations.append(("delete_old_topic", params))
                elif norm.startswith("UPDATE users"):
                    self.conn.pending_mutations.append(("update_user", params))
                elif "INSERT INTO topics" in norm:
                    # Must use conflict-safe ON CONFLICT (topic_id) DO NOTHING (never DO UPDATE).
                    assert "DO NOTHING" in norm
                    assert "DO UPDATE" not in norm
                    self.conn.pending_mutations.append(("insert_topic", params))
                elif norm.startswith("SELECT user_id FROM topics WHERE topic_id=%s"):
                    # Simulate a racing writer having won the PK insert for user 7101!
                    self._result = {"user_id": 7101}

            def fetchall(self):
                return self._result if isinstance(self._result, list) else []

            def fetchone(self):
                return self._result if isinstance(self._result, dict) else None

        class FakeConn:
            def __init__(self):
                self.closed = 0
                self.committed = False
                self.rolled_back = False
                self.pending_mutations = []

            def cursor(self):
                return FakeCursor(self)

            def commit(self):
                self.committed = True

            def rollback(self):
                self.rolled_back = True
                self.pending_mutations.clear()

        class FakePool:
            def __init__(self, conn):
                self.conn = conn

            def getconn(self):
                return self.conn

            def putconn(self, conn, close=False):
                assert close is False

        conn = FakeConn()
        real_db = Database("postgresql://offline-test", max_concurrency=2)
        real_db.pool = FakePool(conn)

        res = await real_db.assign_topic(
            7102,
            72999,
            expected_op_id="op-race",
            require_unresolved_intent=True,
            return_result=True,
        )
        assert res["status"] == "conflict"
        assert conn.rolled_back is True
        assert conn.committed is False
        assert conn.pending_mutations == []

    asyncio.run(case())


# 3. Stale reconciliation operation IDs are rejected for both topic and profile reconciliation.
def test_stale_reconciliation_operation_ids_rejected_for_topic_and_profile():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(7201, topic_id=None)
        s = bot.State(_cfg(owner_ids={1}), db)

        # Create op_v1, clear it, then create op_v2 so op_v1 is stale.
        op_v1 = (await db.begin_topic_creation_intent(7201))["op_id"]
        await db.clear_topic_creation_uncertain(7201, actor_id=1)
        op_v2 = (await db.begin_topic_creation_intent(7201))["op_id"]
        assert op_v1 != op_v2

        # Stale op_v1 MUST be rejected for both linking and recreate!
        upd1, msg1 = _staff_update(user_id=1)
        ctx1 = SimpleNamespace(args=["7201", "73001", op_v1], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_topic_cmd(upd1, ctx1)
        assert "stale" in msg1.reply_text.await_args.args[0].lower()
        assert db.users[7201]["topic_id"] is None
        assert db.users[7201]["topic_creation_op_id"] == op_v2

        upd2, msg2 = _staff_update(user_id=1)
        ctx2 = SimpleNamespace(args=["7201", "recreate", op_v1], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_topic_cmd(upd2, ctx2)
        assert "stale" in msg2.reply_text.await_args.args[0].lower()
        assert db.users[7201]["topic_creation_op_id"] == op_v2

        # Current op_v2 succeeds cleanly.
        upd3, msg3 = _staff_update(user_id=1)
        ctx3 = SimpleNamespace(args=["7201", "73001", op_v2], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_topic_cmd(upd3, ctx3)
        assert db.users[7201]["topic_id"] == 73001
        assert db.users[7201]["topic_creation_op_id"] is None

        # Profile reconciliation stale op_id rejected for both reply-link and recreate.
        pop_v1 = (await db.begin_profile_creation_intent(7201, expected_topic_id=73001))["op_id"]
        await db.clear_profile_creation_uncertain(7201, actor_id=1, expected_topic_id=73001)
        pop_v2 = (await db.begin_profile_creation_intent(7201, expected_topic_id=73001))["op_id"]
        assert pop_v1 != pop_v2

        valid_reply = _bot_profile_reply(87001, 7201, thread_id=73001)
        upd_p1, msg_p1 = _staff_update(user_id=1, thread_id=73001, reply_to=valid_reply)
        ctx_p1 = SimpleNamespace(
            args=[pop_v1],
            bot=SimpleNamespace(id=999999),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_profile_cmd(upd_p1, ctx_p1)
        assert "stale" in msg_p1.reply_text.await_args.args[0].lower()
        assert db.users[7201]["profile_message_id"] is None
        assert db.users[7201]["profile_creation_op_id"] == pop_v2

        upd_p2, msg_p2 = _staff_update(user_id=1, thread_id=73001)
        ctx_p2 = SimpleNamespace(
            args=["recreate", pop_v1],
            bot=SimpleNamespace(id=999999),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_profile_cmd(upd_p2, ctx_p2)
        assert "stale" in msg_p2.reply_text.await_args.args[0].lower()
        assert db.users[7201]["profile_creation_op_id"] == pop_v2

        # Current pop_v2 succeeds cleanly.
        upd_p3, msg_p3 = _staff_update(user_id=1, thread_id=73001, reply_to=valid_reply)
        ctx_p3 = SimpleNamespace(
            args=[pop_v2],
            bot=SimpleNamespace(id=999999),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_profile_cmd(upd_p3, ctx_p3)
        assert db.users[7201]["profile_message_id"] == 87001
        assert db.users[7201]["profile_creation_op_id"] is None
        assert db.users[7201]["profile_pin_pending"] is True

    asyncio.run(case())


# 4. Profile reconciliation rejects bare unverifiable IDs and unrelated/conflicting replied messages.
def test_profile_reconciliation_rejects_unrelated_or_unverifiable_messages():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(7301, topic_id=74001, profile_message_id=None)
        db.seed_user(7302, topic_id=74002, profile_message_id=88002)
        pop1 = (await db.begin_profile_creation_intent(7301, expected_topic_id=74001))["op_id"]
        s = bot.State(_cfg(owner_ids={1}), db)
        bot_ctx = SimpleNamespace(id=999999)

        async def attempt(args=None, reply_to=None):
            upd, msg = _staff_update(user_id=1, thread_id=74001, reply_to=reply_to)
            ctx = SimpleNamespace(
                args=list(args or []),
                bot=bot_ctx,
                application=SimpleNamespace(bot_data={"state": s}),
            )
            await bot.reconcile_profile_cmd(upd, ctx)
            return msg.reply_text.await_args.args[0]

        # A. Bare numeric ID without replying is unverifiable and rejected.
        txt_bare = await attempt(args=["88001"], reply_to=None)
        assert "cannot verify" in txt_bare.lower()
        assert db.users[7301]["profile_message_id"] is None

        # B. Replying to a human staff/customer message is rejected.
        txt_human = await attempt(
            reply_to=_bot_profile_reply(88010, 7301, thread_id=74001, sender_id=1, is_bot=False)
        )
        assert "not authored by the bot" in txt_human.lower()
        assert db.users[7301]["profile_message_id"] is None

        # C. Replying to a different bot's message is rejected.
        txt_other_bot = await attempt(
            reply_to=_bot_profile_reply(88011, 7301, thread_id=74001, sender_id=123456, is_bot=True)
        )
        assert "not authored by this bot" in txt_other_bot.lower()
        assert db.users[7301]["profile_message_id"] is None

        # D. Replying to a forwarded message is rejected.
        txt_fwd = await attempt(
            reply_to=_bot_profile_reply(88012, 7301, thread_id=74001, forward_date=1700000000)
        )
        assert "forwarded" in txt_fwd.lower()
        assert db.users[7301]["profile_message_id"] is None

        # E. Replying to an unrelated bot message (broadcast mirror / alert) is rejected.
        txt_unrelated = await attempt(
            reply_to=_bot_profile_reply(
                88013, 7301, thread_id=74001, text="📢 BROADCAST SENT\n\nHello!"
            )
        )
        assert "not a bot-generated customer profile card" in txt_unrelated.lower()
        assert db.users[7301]["profile_message_id"] is None

        # F. Replying to ANOTHER customer's profile card (or prefix-colliding ID 73010) is rejected.
        txt_other_cust = await attempt(reply_to=_bot_profile_reply(88014, 7302, thread_id=74001))
        assert "does not match this customer" in txt_other_cust.lower()
        txt_prefix = await attempt(reply_to=_bot_profile_reply(88015, 73010, thread_id=74001))
        assert "does not match this customer" in txt_prefix.lower()
        assert db.users[7301]["profile_message_id"] is None

        # G. Replying to a message from wrong chat, wrong topic thread, or topic header message is rejected.
        txt_wrong_chat = await attempt(reply_to=_bot_profile_reply(88016, 7301, chat_id=-100111, thread_id=74001))
        assert "support group chat" in txt_wrong_chat.lower()
        txt_wrong_thread = await attempt(reply_to=_bot_profile_reply(88017, 7301, thread_id=74002))
        assert "customer's forum topic" in txt_wrong_thread.lower()
        txt_header = await attempt(reply_to=_bot_profile_reply(74001, 7301, thread_id=74001))
        assert "topic header" in txt_header.lower()
        assert db.users[7301]["profile_message_id"] is None

        # H. Replying with a message_id already assigned to another customer in DB is rejected by DB conflict check!
        txt_db_conflict = await attempt(reply_to=_bot_profile_reply(88002, 7301, thread_id=74001))
        assert "rejected" in txt_db_conflict.lower()
        assert "another customer" in txt_db_conflict.lower()
        assert db.users[7301]["profile_message_id"] is None
        assert db.users[7302]["profile_message_id"] == 88002
        with pytest.raises(ProfileOwnershipConflictError):
            await db.profile_id(7301, 88002, expected_topic_id=74001, expected_op_id=pop1)

        # I. Genuine bot-generated profile card for 7301 in topic 74001 succeeds!
        txt_ok = await attempt(args=[pop1], reply_to=_bot_profile_reply(88099, 7301, thread_id=74001))
        assert "linked verified profile message 88099" in txt_ok.lower()
        assert db.users[7301]["profile_message_id"] == 88099
        assert db.users[7301]["profile_creation_uncertain"] is False
        assert db.users[7301]["profile_creation_op_id"] is None
        assert db.users[7301]["profile_pin_pending"] is True

        # J. Running /reconcileprofile again when NO unresolved profile intent exists is rejected.
        txt_no_intent = await attempt(reply_to=_bot_profile_reply(88100, 7301, thread_id=74001))
        assert "no unresolved profile creation intent" in txt_no_intent.lower()
        assert db.users[7301]["profile_message_id"] == 88099

    asyncio.run(case())
