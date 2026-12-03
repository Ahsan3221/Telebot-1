"""Behavioral regression tests for the final targeted reliability patch.

Covers:
1. Durable topic creation intent (pre-call persistence, persistence failure fail-closed,
   definitive API rejection cleanup, process interruption/cancellation during topic creation,
   and integration with /reconciletopic).
2. Successful topic creation followed by an uncertain database commit (never deletes the
   Telegram topic automatically; preserves recovery record on rollback and avoids corrupting
   a commit that actually succeeded).
3. Durable topic-fenced profile creation intent & successful profile creation followed by a
   database failure (blocks duplicate profile messages and integrates with /reconcileprofile).
4. Cancellation during profile creation (leaves durable topic-fenced intent even when DB
   cleanup fails, blocks duplicates, and respects stale topic mappings).
5. Independent profile pin tracking and recovery (failed pin retries without duplicating
   profile creation or skipping due to unchanged content hash, while respecting rate limits
   and bounded retry limits).
6. Real PTB 22.5 exception classification (BadRequest -> NetworkError -> TelegramError).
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
from telegram.error import BadRequest, RetryAfter, TelegramError

import bot
from delivery_types import AmbiguousTopicCreationError
from delivery_workers import profile_worker
from test_second_pass_remediation import StatefulPass2DB, _cfg


def _staff_update(user_id=1, thread_id=1, reply_to=None):
    msg = SimpleNamespace(
        message_thread_id=thread_id,
        reply_text=AsyncMock(),
        reply_to_message=reply_to,
    )
    return (
        SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100999),
            effective_user=SimpleNamespace(id=user_id),
            effective_message=msg,
            message=msg,
        ),
        msg,
    )


# 1. Process interruption during topic creation + fail-closed intent persistence + definitive rejection cleanup.
def test_topic_creation_intent_persistence_failure_and_process_interruption():
    async def case():
        # A. If intent persistence fails before external call, create_forum_topic MUST NOT execute.
        db_fail = StatefulPass2DB()
        db_fail.seed_user(1001, topic_id=None)

        async def fail_intent(*args, **kwargs):
            raise ConnectionError("PostgreSQL unavailable before creation")

        db_fail.begin_topic_creation_intent = fail_intent
        s_fail = bot.State(_cfg(owner_ids={1}), db_fail)
        tg_fail = SimpleNamespace(create_forum_topic=AsyncMock())

        with pytest.raises(ConnectionError):
            await bot.ensure_support_topic(s_fail, tg_fail, 1001)
        tg_fail.create_forum_topic.assert_not_awaited()

        # B. Definitive API rejections (RetryAfter & BadRequest) clear the intent so bounded retries/fixes work.
        db_rej = StatefulPass2DB()
        db_rej.seed_user(1002, topic_id=None)
        s_rej = bot.State(_cfg(owner_ids={1}), db_rej)

        tg_429 = SimpleNamespace(create_forum_topic=AsyncMock(side_effect=RetryAfter(4)))
        with pytest.raises(RetryAfter):
            await bot.ensure_support_topic(s_rej, tg_429, 1002)
        assert db_rej.users[1002]["topic_creation_uncertain"] is False
        assert db_rej.users[1002]["topic_creation_op_id"] is None

        tg_bad = SimpleNamespace(create_forum_topic=AsyncMock(side_effect=BadRequest("Not enough rights")))
        with pytest.raises(BadRequest):
            await bot.ensure_support_topic(s_rej, tg_bad, 1002)
        assert db_rej.users[1002]["topic_creation_uncertain"] is False
        assert db_rej.users[1002]["topic_creation_op_id"] is None

        # C. Process interruption (CancelledError) mid-create leaves durable intent persisted BEFORE the call,
        # even if DB is also unreachable during cancellation cleanup, and integrates with /reconciletopic.
        db_int = StatefulPass2DB()
        db_int.seed_user(1003, topic_id=None)
        s_int = bot.State(_cfg(owner_ids={1}), db_int)

        started_tg = asyncio.Event()
        observed_op_during_call = []

        async def hang_create_topic(**kwargs):
            # Durable intent MUST already be committed BEFORE create_forum_topic executes.
            assert db_int.users[1003]["topic_creation_uncertain"] is True
            assert db_int.users[1003]["topic_creation_op_id"] is not None
            observed_op_during_call.append(db_int.users[1003]["topic_creation_op_id"])
            started_tg.set()
            await asyncio.sleep(30)

        # Simulate DB also failing during cancellation cleanup to prove pre-persisted intent survives.
        orig_mark = db_int.mark_topic_creation_uncertain

        async def broken_cleanup_mark(*args, **kwargs):
            raise ConnectionError("DB lost during shutdown/crash")

        db_int.mark_topic_creation_uncertain = broken_cleanup_mark
        tg_int = SimpleNamespace(
            create_forum_topic=AsyncMock(side_effect=hang_create_topic),
            delete_forum_topic=AsyncMock(),
        )

        task = asyncio.create_task(bot.ensure_support_topic(s_int, tg_int, 1003))
        await asyncio.wait_for(started_tg.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # Durable intent + op_id survived interruption without needing cleanup DB write!
        assert db_int.users[1003]["topic_creation_uncertain"] is True
        assert db_int.users[1003]["topic_creation_op_id"] == observed_op_during_call[0]
        tg_int.delete_forum_topic.assert_not_awaited()

        # Subsequent call MUST block duplicate topic creation.
        db_int.mark_topic_creation_uncertain = orig_mark
        with pytest.raises(AmbiguousTopicCreationError):
            await bot.ensure_support_topic(s_int, tg_int, 1003)
        assert tg_int.create_forum_topic.await_count == 1

        # Reconcile via /reconciletopic clears unresolved intent and preserves/links topic mapping.
        upd, msg = _staff_update(user_id=1)
        ctx = SimpleNamespace(args=["1003", "9103"], application=SimpleNamespace(bot_data={"state": s_int}))
        await bot.reconcile_topic_cmd(upd, ctx)
        assert db_int.users[1003]["topic_id"] == 9103
        assert db_int.users[1003]["topic_creation_uncertain"] is False
        assert db_int.users[1003]["topic_creation_op_id"] is None
        assert any(a[2] == "topic_reconciled_linked" for a in db_int.audit)

    asyncio.run(case())


# 2. Successful topic creation followed by an uncertain database commit.
def test_topic_creation_success_followed_by_uncertain_db_commit():
    async def case():
        # Sub-case A: create_forum_topic succeeds, DB assign_topic fails (rolled back / connection lost).
        db = StatefulPass2DB()
        db.seed_user(2001, topic_id=None)
        s = bot.State(_cfg(owner_ids={1}), db)
        real_assign = db.assign_topic

        async def fail_assign_rollback(*args, **kwargs):
            raise ConnectionError("server closed connection unexpectedly during COMMIT")

        db.assign_topic = fail_assign_rollback
        tg_bot = SimpleNamespace(
            create_forum_topic=AsyncMock(return_value=SimpleNamespace(message_thread_id=9201)),
            delete_forum_topic=AsyncMock(),
        )

        with pytest.raises(AmbiguousTopicCreationError) as exc_info:
            await bot.ensure_support_topic(s, tg_bot, 2001)

        # Must NEVER automatically delete the newly created Telegram topic!
        tg_bot.delete_forum_topic.assert_not_awaited()
        assert "9201" in str(exc_info.value)
        assert db.users[2001]["topic_id"] is None
        assert db.users[2001]["topic_creation_uncertain"] is True
        assert db.users[2001]["topic_creation_op_id"] is not None
        assert "9201" in db.users[2001]["topic_creation_error"]

        # Next attempt MUST NOT create a duplicate topic.
        db.assign_topic = real_assign
        with pytest.raises(AmbiguousTopicCreationError):
            await bot.ensure_support_topic(s, tg_bot, 2001)
        assert tg_bot.create_forum_topic.await_count == 1

        # Authorized staff reconciles to the created topic 9201.
        upd, _ = _staff_update(user_id=1)
        ctx = SimpleNamespace(args=["2001", "9201"], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_topic_cmd(upd, ctx)
        assert db.users[2001]["topic_id"] == 9201
        assert db.users[2001]["topic_creation_uncertain"] is False
        assert db.users[2001]["topic_creation_op_id"] is None

        # Sub-case B: DB commit actually SUCCEEDED on PostgreSQL before TCP ACK dropped.
        db2 = StatefulPass2DB()
        db2.seed_user(2002, topic_id=None)
        s2 = bot.State(_cfg(owner_ids={1}), db2)
        real_assign2 = db2.assign_topic

        async def commit_then_drop(*args, **kwargs):
            await real_assign2(*args, **kwargs)
            raise ConnectionError("EOF detected after COMMIT")

        db2.assign_topic = commit_then_drop
        tg_bot2 = SimpleNamespace(
            create_forum_topic=AsyncMock(return_value=SimpleNamespace(message_thread_id=9202)),
            delete_forum_topic=AsyncMock(),
        )

        with pytest.raises(AmbiguousTopicCreationError):
            await bot.ensure_support_topic(s2, tg_bot2, 2002)

        # Topic MUST NOT be deleted, and op_id-fenced error update MUST NOT corrupt committed mapping!
        tg_bot2.delete_forum_topic.assert_not_awaited()
        assert db2.users[2002]["topic_id"] == 9202
        assert db2.users[2002]["topic_creation_uncertain"] is False
        assert db2.users[2002]["topic_creation_op_id"] is None

    asyncio.run(case())


# 3. Successful profile creation followed by a database failure.
def test_profile_creation_success_followed_by_db_failure():
    async def case():
        # A. If intent persistence fails before send_message, send_message MUST NOT execute.
        db_pre = StatefulPass2DB()
        db_pre.seed_user(3001, topic_id=3100, profile_message_id=None, topic_title_cached="🆕 New | User 3001")

        async def fail_profile_intent(*args, **kwargs):
            raise ConnectionError("DB unavailable before profile send")

        db_pre.begin_profile_creation_intent = fail_profile_intent
        s_pre = bot.State(_cfg(owner_ids={1}), db_pre)
        tg_pre = SimpleNamespace(send_message=AsyncMock(), pin_chat_message=AsyncMock())

        with pytest.raises(ConnectionError):
            await bot.refresh_profile(s_pre, tg_pre, 3001)
        tg_pre.send_message.assert_not_awaited()

        # B. Telegram send_message creates msg 8301, then DB profile_id() AND follow-up diagnostic
        # write both fail (simulated DB outage). Next worker run MUST NOT create a second message!
        db = StatefulPass2DB()
        db.seed_user(3002, topic_id=3200, profile_message_id=None, topic_title_cached="🆕 New | User 3002")
        s = bot.State(_cfg(owner_ids={1}), db)
        s.rate_limiter.profile_gap = 0.0

        real_profile_id = db.profile_id
        real_mark_uncertain = db.mark_profile_creation_uncertain

        async def fail_save_profile_id(*args, **kwargs):
            raise ConnectionError("PostgreSQL connection dropped saving profile_message_id")

        async def fail_follow_up_mark(*args, **kwargs):
            raise ConnectionError("PostgreSQL still unreachable")

        db.profile_id = fail_save_profile_id
        db.mark_profile_creation_uncertain = fail_follow_up_mark

        tg_bot = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=8301)),
            pin_chat_message=AsyncMock(),
            edit_message_text=AsyncMock(),
        )

        retry = await bot.refresh_profile(s, tg_bot, 3002)
        assert retry is None
        assert tg_bot.send_message.await_count == 1
        tg_bot.pin_chat_message.assert_not_awaited()
        # Pre-persisted topic-fenced creation intent survived DB failure!
        assert db.users[3002]["profile_creation_uncertain"] is True
        assert db.users[3002]["profile_creation_op_id"] is not None
        assert db.users[3002]["profile_creation_topic_id"] == 3200
        assert db.users[3002]["profile_message_id"] is None

        # DB recovers; subsequent refresh MUST NOT blindly send another profile message!
        db.profile_id = real_profile_id
        db.mark_profile_creation_uncertain = real_mark_uncertain
        retry2 = await bot.refresh_profile(s, tg_bot, 3002)
        assert retry2 is None
        assert tg_bot.send_message.await_count == 1

        # Authorized staff replies to the bot-generated profile message 8301 inside topic 3200 ->
        # links message, clears intent, marks pin pending, and subsequent refresh syncs & pins 8301!
        reply_profile = SimpleNamespace(
            message_id=8301,
            chat=SimpleNamespace(id=-100999),
            message_thread_id=3200,
            from_user=SimpleNamespace(id=999999, is_bot=True),
            text="📌 CUSTOMER PROFILE — WISHWHEEL\n🆔 3002\n",
        )
        upd, _ = _staff_update(user_id=1, thread_id=3200, reply_to=reply_profile)
        ctx = SimpleNamespace(
            args=[],
            bot=SimpleNamespace(id=999999),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.reconcile_profile_cmd(upd, ctx)

        assert db.users[3002]["profile_message_id"] == 8301
        assert db.users[3002]["profile_creation_uncertain"] is False
        assert db.users[3002]["profile_creation_op_id"] is None
        assert db.users[3002]["profile_pin_pending"] is True

        retry3 = await bot.refresh_profile(s, tg_bot, 3002)
        assert retry3 is None
        assert tg_bot.send_message.await_count == 1
        tg_bot.edit_message_text.assert_awaited_once()
        tg_bot.pin_chat_message.assert_awaited_once()
        assert db.users[3002]["profile_pin_pending"] is False
        assert db.users[3002]["profile_pinned_message_id"] == 8301

    asyncio.run(case())


# 4. Cancellation during profile creation + stale topic mapping safety.
def test_profile_creation_cancellation_and_stale_topic_fencing():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(4001, topic_id=4100, profile_message_id=None, topic_title_cached="🆕 New | User 4001")
        s = bot.State(_cfg(owner_ids={1}), db)
        s.rate_limiter.profile_gap = 0.0

        entered_send = asyncio.Event()
        captured_op = []

        async def slow_send(**kwargs):
            assert db.users[4001]["profile_creation_uncertain"] is True
            assert db.users[4001]["profile_creation_op_id"] is not None
            assert db.users[4001]["profile_creation_topic_id"] == 4100
            captured_op.append(db.users[4001]["profile_creation_op_id"])
            entered_send.set()
            await asyncio.sleep(30)

        tg_bot = SimpleNamespace(
            send_message=AsyncMock(side_effect=slow_send),
            pin_chat_message=AsyncMock(),
        )

        task = asyncio.create_task(bot.refresh_profile(s, tg_bot, 4001))
        await asyncio.wait_for(entered_send.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # Intent remained durably persisted and error reflects cancellation.
        assert db.users[4001]["profile_creation_uncertain"] is True
        assert db.users[4001]["profile_creation_op_id"] == captured_op[0]
        assert "cancelled" in db.users[4001]["profile_creation_error"].lower()

        # Next refresh MUST NOT blindly send another profile message.
        await bot.refresh_profile(s, tg_bot, 4001)
        assert tg_bot.send_message.await_count == 1

        # /reconcileprofile recreate clears intent cleanly and allows fresh creation.
        upd, _ = _staff_update(user_id=1, thread_id=4100)
        ctx = SimpleNamespace(args=["recreate"], application=SimpleNamespace(bot_data={"state": s}))
        await bot.reconcile_profile_cmd(upd, ctx)
        assert db.users[4001]["profile_creation_uncertain"] is False
        assert db.users[4001]["profile_creation_op_id"] is None

        tg_ok = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=8402)),
            pin_chat_message=AsyncMock(),
        )
        assert await bot.refresh_profile(s, tg_ok, 4001) is None
        assert db.users[4001]["profile_message_id"] == 8402
        assert db.users[4001]["profile_pin_pending"] is False
        assert db.users[4001]["profile_pinned_message_id"] == 8402

        # Stale topic check: if topic changed between snapshot and intent creation, send_message is skipped.
        db.seed_user(4002, topic_id=4200, profile_message_id=None, topic_title_cached="🆕 New | User 4002")
        stale_row = await db.user(4002)
        stale_parts = await db.profile_parts(4002)
        await db.assign_topic(4002, 4299)
        tg_stale = SimpleNamespace(send_message=AsyncMock(), pin_chat_message=AsyncMock())
        assert await bot._update_profile_locked(s, tg_stale, 4002, row=stale_row, parts=stale_parts) is None
        tg_stale.send_message.assert_not_awaited()
        assert db.users[4002]["profile_creation_uncertain"] is False

    asyncio.run(case())


# 5. Failed pin operation followed by successful retry without duplicate profile creation.
def test_profile_pin_failure_recovers_on_retry_without_duplicate_creation():
    async def case():
        db = StatefulPass2DB()
        db.seed_user(5001, topic_id=5100, profile_message_id=None, topic_title_cached="🆕 New | User 5001")
        s = bot.State(_cfg(max_delivery_attempts=4), db)
        s.rate_limiter.profile_gap = 0.0

        tg_bot = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=8501)),
            edit_message_text=AsyncMock(),
            pin_chat_message=AsyncMock(
                side_effect=[
                    TelegramError("Bad Gateway"),
                    RetryAfter(2),
                    None,
                ]
            ),
        )

        # Attempt 1: send_message creates 8501 & saves content hash + pin_pending=True;
        # initial pin fails transiently -> returns retry delay, preserves pin_pending=True.
        delay1 = await bot.refresh_profile(s, tg_bot, 5001)
        assert delay1 == 15
        assert tg_bot.send_message.await_count == 1
        assert tg_bot.pin_chat_message.await_count == 1
        assert db.users[5001]["profile_message_id"] == 8501
        assert db.users[5001]["profile_content_hash"] is not None
        assert db.users[5001]["profile_pin_pending"] is True
        assert db.users[5001]["profile_pinned_message_id"] is None

        # Attempt 2 (content hash UNCHANGED!): retries pin, hits RetryAfter(2) -> returns 3,
        # notes rate limit, does NOT recreate or re-edit message.
        delay2 = await bot.refresh_profile(s, tg_bot, 5001)
        assert delay2 == 3
        assert tg_bot.send_message.await_count == 1
        tg_bot.edit_message_text.assert_not_awaited()
        assert tg_bot.pin_chat_message.await_count == 2
        assert db.users[5001]["profile_pin_pending"] is True

        # Reset simulated cooldown for immediate test execution of attempt 3.
        assert s.rate_limiter._group_flood_until > 0.0
        s.rate_limiter._group_flood_until = 0.0

        # Attempt 3 (content hash STILL unchanged!): retries pin -> succeeds!
        delay3 = await bot.refresh_profile(s, tg_bot, 5001)
        assert delay3 is None
        assert tg_bot.send_message.await_count == 1
        tg_bot.edit_message_text.assert_not_awaited()
        assert tg_bot.pin_chat_message.await_count == 3
        assert db.users[5001]["profile_pin_pending"] is False
        assert db.users[5001]["profile_pinned_message_id"] == 8501

        # Attempt 4 (unchanged content, pin already completed): complete no-op.
        delay4 = await bot.refresh_profile(s, tg_bot, 5001)
        assert delay4 is None
        assert tg_bot.send_message.await_count == 1
        assert tg_bot.pin_chat_message.await_count == 3

        # Also verify profile_worker enforces bounded retry limits when pin keeps failing.
        db.seed_user(5002, topic_id=5200, profile_message_id=None, topic_title_cached="🆕 New | User 5002")
        await db.profile_queue_enqueue(5002)
        # Simulate max_delivery_attempts=2 so attempt 1 schedules retry and attempt 2 exhausts.
        s2 = bot.State(_cfg(max_delivery_attempts=2), db)
        s2.rate_limiter.profile_gap = 0.0
        tg_pin_fail = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=8502)),
            edit_message_text=AsyncMock(),
            pin_chat_message=AsyncMock(side_effect=TelegramError("Timed out")),
        )

        # Make profile_queue_retry immediately due for fast offline verification.
        orig_retry = db.profile_queue_retry

        async def fast_retry(uid, retry_seconds, error="", generation=None):
            return await orig_retry(uid, 0, error, generation=generation)

        db.profile_queue_retry = fast_retry

        ptask = asyncio.create_task(
            profile_worker(SimpleNamespace(bot=tg_pin_fail), s2, refresh_profile_fn=bot.refresh_profile)
        )
        s2.profile_wakeup.set()
        for _ in range(80):
            if 5002 not in db.profile_queue:
                break
            await asyncio.sleep(0.01)
        s2.shutdown_event.set()
        s2.profile_wakeup.set()
        await asyncio.wait_for(ptask, timeout=2.0)

        assert 5002 not in db.profile_queue
        assert tg_pin_fail.send_message.await_count == 1
        assert tg_pin_fail.pin_chat_message.await_count == 2
        assert db.users[5002]["profile_message_id"] == 8502
        assert db.users[5002]["profile_pin_pending"] is True

    asyncio.run(case())


# 6. Direct regression coverage for is_definitive_api_rejection() with real PTB 22.5 exception classes.
def test_is_definitive_api_rejection_ptb_22_5_exception_classification():
    from telegram.error import Forbidden, InvalidToken, NetworkError, TimedOut
    from telegram_errors import is_definitive_api_rejection

    # Confirm the PTB 22.5 inheritance trap that caused the regression is directly exercised.
    assert issubclass(BadRequest, NetworkError)

    assert is_definitive_api_rejection(BadRequest("Not enough rights")) is True
    assert is_definitive_api_rejection(Forbidden("Bot was kicked from the supergroup chat")) is True
    assert is_definitive_api_rejection(InvalidToken("Invalid token")) is True
    assert is_definitive_api_rejection(RetryAfter(4)) is True

    assert is_definitive_api_rejection(NetworkError("httpx.ReadError")) is False
    assert is_definitive_api_rejection(TimedOut()) is False
    assert is_definitive_api_rejection(TelegramError("Bad Gateway")) is False
    assert is_definitive_api_rejection(TelegramError("Unknown server error")) is False
    assert is_definitive_api_rejection(asyncio.CancelledError()) is False
    assert is_definitive_api_rejection(asyncio.TimeoutError("Timed out")) is False
    assert is_definitive_api_rejection(ConnectionError("Connection reset")) is False
    assert is_definitive_api_rejection(RuntimeError("Unexpected error")) is False


# 7. Verify both topic creation and profile creation intent handling across real PTB 22.5 exceptions.
def test_ptb_exception_intent_handling_for_topic_and_profile_creation():
    from telegram.error import Forbidden, InvalidToken, NetworkError, TimedOut

    async def case():
        # A. Topic creation: definitive rejections clear intent; ambiguous/unknown preserve durable intent.
        db_t = StatefulPass2DB()
        s_t = bot.State(_cfg(owner_ids={1}), db_t)

        for uid, exc_obj, exc_cls in (
            (6101, BadRequest("Not enough rights"), BadRequest),
            (6102, Forbidden("Bot is not a member"), Forbidden),
            (6103, InvalidToken("Invalid token"), InvalidToken),
            (6104, RetryAfter(3), RetryAfter),
        ):
            db_t.seed_user(uid, topic_id=None)
            tg = SimpleNamespace(create_forum_topic=AsyncMock(side_effect=exc_obj))
            with pytest.raises(exc_cls):
                await bot.ensure_support_topic(s_t, tg, uid)
            assert db_t.users[uid]["topic_creation_uncertain"] is False
            assert db_t.users[uid]["topic_creation_op_id"] is None

        for uid, exc_obj in (
            (6201, NetworkError("httpx.ReadError")),
            (6202, TimedOut()),
            (6203, TelegramError("Bad Gateway")),
            (6204, RuntimeError("Unexpected client failure")),
        ):
            db_t.seed_user(uid, topic_id=None)
            tg = SimpleNamespace(create_forum_topic=AsyncMock(side_effect=exc_obj))
            with pytest.raises(AmbiguousTopicCreationError):
                await bot.ensure_support_topic(s_t, tg, uid)
            assert db_t.users[uid]["topic_creation_uncertain"] is True
            assert db_t.users[uid]["topic_creation_op_id"] is not None
            # Follow-up call MUST remain blocked and never duplicate create_forum_topic.
            with pytest.raises(AmbiguousTopicCreationError):
                await bot.ensure_support_topic(s_t, tg, uid)
            assert tg.create_forum_topic.await_count == 1

        # B. Profile creation: definitive rejections clear intent; ambiguous/unknown preserve durable intent.
        db_p = StatefulPass2DB()
        s_p = bot.State(_cfg(owner_ids={1}), db_p)
        s_p.rate_limiter.profile_gap = 0.0

        for uid, tid, exc_obj, expected_delay in (
            (6301, 63101, BadRequest("Not enough rights"), None),
            (6302, 63102, Forbidden("Bot was kicked"), None),
            (6303, 63103, InvalidToken("Invalid token"), None),
            (6304, 63104, RetryAfter(3), 4),
        ):
            db_p.seed_user(uid, topic_id=tid, profile_message_id=None, topic_title_cached=f"🆕 New | User {uid}")
            tg = SimpleNamespace(send_message=AsyncMock(side_effect=exc_obj), pin_chat_message=AsyncMock())
            delay = await bot.refresh_profile(s_p, tg, uid)
            assert delay == expected_delay
            assert db_p.users[uid]["profile_creation_uncertain"] is False
            assert db_p.users[uid]["profile_creation_op_id"] is None

        for uid, tid, exc_obj in (
            (6401, 64101, NetworkError("httpx.ReadError")),
            (6402, 64102, TimedOut()),
            (6403, 64103, TelegramError("Bad Gateway")),
            (6404, 64104, RuntimeError("Unexpected client failure")),
        ):
            db_p.seed_user(uid, topic_id=tid, profile_message_id=None, topic_title_cached=f"🆕 New | User {uid}")
            tg = SimpleNamespace(send_message=AsyncMock(side_effect=exc_obj), pin_chat_message=AsyncMock())
            delay = await bot.refresh_profile(s_p, tg, uid)
            assert delay is None
            assert db_p.users[uid]["profile_creation_uncertain"] is True
            assert db_p.users[uid]["profile_creation_op_id"] is not None
            # Follow-up refresh MUST remain blocked and never duplicate send_message.
            delay2 = await bot.refresh_profile(s_p, tg, uid)
            assert delay2 is None
            assert tg.send_message.await_count == 1

    asyncio.run(case())
