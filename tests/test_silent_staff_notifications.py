"""Regression tests for silent staff-topic broadcast mirrors and profile maintenance.

Verifies:
1. Broadcast mirror messages and broadcast sent markers delivered to staff customer
   topics use disable_notification=True while preserving content and accounting.
2. Automatic profile maintenance messages (new/recreated cards) and profile pin
   notifications (initial pin and independent pin recovery) use disable_notification=True.
3. Genuine incoming customer messages (including topic recovery) and staff replies /
   shortcuts preserve normal notifications.
4. Operational error alerts and broadcast summaries preserve normal notifications.
5. Customer-side broadcast notification behavior is unchanged.
"""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from telegram.error import BadRequest

import bot as bot_mod
from crm import profile_content_hash, profile_text, topic_title
from delivery_types import DeliveryOutcome, DeliveryResult
from delivery_workers import (
    _notify_customer_failure_best_effort,
    _notify_staff_topic_best_effort,
    deliver_job,
    mirror_one_broadcast,
)


def _cfg():
    return SimpleNamespace(
        group_id=-100555,
        owner_ids={1},
        seed_staff=set(),
        max_delivery_attempts=5,
        delivery_lease_seconds=120,
        telegram_api_call_timeout=10.0,
        support_min_interval=0.0,
        broadcast_gap=1.0,
        mirror_gap=0.1,
        profile_gap=0.1,
    )


def _customer_row(uid=701, topic_id=3001, **overrides):
    row = {
        "user_id": uid,
        "username": "player701",
        "name": "Alex",
        "game": "Firekirin",
        "source": "🌐 Website",
        "bonus": "💰 120% Signup Bonus",
        "topic_id": topic_id,
        "topic_status": "open",
        "topic_title_cached": None,
        "profile_message_id": None,
        "profile_content_hash": None,
        "profile_pin_pending": False,
        "profile_creation_uncertain": False,
        "profile_creation_op_id": None,
        "primary_label": "new",
        "is_blocked": False,
        "bot_blocked": False,
        "marketing_opt_in": True,
        "marketing_opted_out": False,
        "first_seen": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "last_seen": datetime(2026, 1, 2, tzinfo=timezone.utc),
    }
    row.update(overrides)
    return row


def test_broadcast_mirror_sends_silently_to_staff_topic():
    async def exercise():
        db = SimpleNamespace(
            outbox_claim_mirror=AsyncMock(
                return_value={
                    "id": 91,
                    "claim_token": "tok-mirror-91",
                    "attempts": 1,
                    "existing_user_id": 701,
                    "is_blocked": False,
                    "topic_id": 3001,
                    "topic_status": "open",
                    "body": "Hi Alex, weekend reload bonus is live!",
                }
            ),
            outbox_mirror_mark_sending=AsyncMock(return_value=True),
            outbox_mirror_result=AsyncMock(return_value=True),
        )
        tg_bot = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=8801))
        )
        state = SimpleNamespace(db=db, cfg=_cfg())

        did_work = await mirror_one_broadcast(SimpleNamespace(bot=tg_bot), state)

        assert did_work is True
        tg_bot.send_message.assert_awaited_once_with(
            chat_id=-100555,
            message_thread_id=3001,
            text="📢 BROADCAST SENT\n\nHi Alex, weekend reload bonus is live!",
            disable_notification=True,
        )
        db.outbox_mirror_mark_sending.assert_awaited_once()
        db.outbox_mirror_result.assert_awaited_once_with(
            91, "tok-mirror-91", "sent", telegram_message_id=8801
        )

    asyncio.run(exercise())


def test_automatic_profile_creation_and_pin_are_silent():
    async def exercise():
        row = _customer_row()
        row["topic_title_cached"] = topic_title(row)
        parts = ([], [], [], {"count": 0, "amount": 0.0})
        expected_body = profile_text(row, *parts)
        expected_hash = profile_content_hash(expected_body)

        db = SimpleNamespace(
            user=AsyncMock(return_value=row),
            profile_parts=AsyncMock(return_value=parts),
            begin_profile_creation_intent=AsyncMock(
                return_value={"status": "created", "op_id": "op-prof-1"}
            ),
            profile_id=AsyncMock(return_value=True),
            mark_profile_pinned=AsyncMock(return_value=True),
        )
        tg_bot = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=4401)),
            pin_chat_message=AsyncMock(),
            edit_forum_topic=AsyncMock(),
            edit_message_text=AsyncMock(),
        )
        state = bot_mod.State(_cfg(), db)

        retry_after = await bot_mod.refresh_profile(state, tg_bot, 701)

        assert retry_after is None
        tg_bot.send_message.assert_awaited_once_with(
            chat_id=-100555,
            message_thread_id=3001,
            text=expected_body,
            disable_notification=True,
        )
        tg_bot.pin_chat_message.assert_awaited_once_with(
            chat_id=-100555,
            message_id=4401,
            disable_notification=True,
        )
        db.profile_id.assert_awaited_once_with(
            701,
            4401,
            content_hash=expected_hash,
            expected_topic_id=3001,
            expected_op_id="op-prof-1",
            pin_pending=True,
            actor_id=None,
            audit_action=None,
        )
        db.mark_profile_pinned.assert_awaited_once_with(
            701, 4401, expected_topic_id=3001
        )

    asyncio.run(exercise())


def test_independent_profile_pin_recovery_stays_silent():
    async def exercise():
        row = _customer_row(profile_message_id=4402, profile_pin_pending=True)
        row["topic_title_cached"] = topic_title(row)
        parts = ([], [], [], {"count": 0, "amount": 0.0})
        row["profile_content_hash"] = profile_content_hash(profile_text(row, *parts))

        db = SimpleNamespace(
            user=AsyncMock(return_value=row),
            profile_parts=AsyncMock(return_value=parts),
            mark_profile_pinned=AsyncMock(return_value=True),
        )
        tg_bot = SimpleNamespace(
            send_message=AsyncMock(),
            pin_chat_message=AsyncMock(),
            edit_message_text=AsyncMock(),
        )
        state = bot_mod.State(_cfg(), db)

        retry_after = await bot_mod.refresh_profile(state, tg_bot, 701)

        assert retry_after is None
        tg_bot.send_message.assert_not_awaited()
        tg_bot.pin_chat_message.assert_awaited_once_with(
            chat_id=-100555,
            message_id=4402,
            disable_notification=True,
        )
        db.mark_profile_pinned.assert_awaited_once_with(
            701, 4402, expected_topic_id=3001
        )

    asyncio.run(exercise())


def test_incoming_customer_support_messages_preserve_normal_notifications():
    async def exercise():
        row = _customer_row()
        db = SimpleNamespace(
            user=AsyncMock(return_value=row),
            outbox_authorize_and_mark_sending=AsyncMock(return_value={"status": "ok"}),
            outbox_reset_phase=AsyncMock(),
        )
        tg_bot = SimpleNamespace(
            copy_message=AsyncMock(
                side_effect=[
                    SimpleNamespace(message_id=5501),
                    BadRequest("Bad Request: message thread not found"),
                    SimpleNamespace(message_id=5502),
                ]
            )
        )
        state = SimpleNamespace(db=db, cfg=_cfg())
        app = SimpleNamespace(bot=tg_bot)

        # Normal incoming customer message into existing topic
        res_normal = await deliver_job(
            app,
            state,
            {
                "id": 10,
                "claim_token": "tok-10",
                "user_id": 701,
                "direction": "customer",
                "source_chat_id": 701,
                "source_message_id": 12,
            },
        )
        assert res_normal == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=5501)

        # Incoming customer message after topic recovery
        ensure_topic_fn = AsyncMock(return_value=3099)
        res_recovered = await deliver_job(
            app,
            state,
            {
                "id": 11,
                "claim_token": "tok-11",
                "user_id": 701,
                "direction": "customer",
                "source_chat_id": 701,
                "source_message_id": 13,
            },
            ensure_topic_fn=ensure_topic_fn,
        )
        assert res_recovered == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=5502)
        ensure_topic_fn.assert_awaited_once_with(state, tg_bot, 701, force_recover=True)

        assert tg_bot.copy_message.await_count == 3
        for call in tg_bot.copy_message.await_args_list:
            assert call.kwargs.get("disable_notification") is not True

    asyncio.run(exercise())


def test_staff_replies_shortcuts_and_customer_broadcasts_preserve_normal_notifications():
    async def exercise():
        row = _customer_row()
        db = SimpleNamespace(
            user=AsyncMock(return_value=row),
            outbox_authorize_and_mark_sending=AsyncMock(return_value={"status": "ok"}),
        )
        tg_bot = SimpleNamespace(
            copy_message=AsyncMock(return_value=SimpleNamespace(message_id=6101)),
            send_message=AsyncMock(
                side_effect=[
                    SimpleNamespace(message_id=6102),
                    SimpleNamespace(message_id=6103),
                ]
            ),
        )
        state = SimpleNamespace(db=db, cfg=_cfg())
        app = SimpleNamespace(bot=tg_bot)

        # 1. Staff reply to customer
        staff_res = await deliver_job(
            app,
            state,
            {
                "id": 20,
                "claim_token": "tok-20",
                "user_id": 701,
                "direction": "staff",
                "source_chat_id": -100555,
                "source_message_id": 990,
            },
        )
        assert staff_res == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=6101)
        assert tg_bot.copy_message.await_args.kwargs.get("disable_notification") is not True

        # 2. Staff shortcut to customer
        shortcut_res = await deliver_job(
            app,
            state,
            {
                "id": 21,
                "claim_token": "tok-21",
                "user_id": 701,
                "direction": "shortcut",
                "body": "Here is your quick support link.",
            },
        )
        assert shortcut_res == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=6102)

        # 3. Customer-side broadcast notification (unchanged normal notification)
        bc_res = await deliver_job(
            app,
            state,
            {
                "id": 22,
                "claim_token": "tok-22",
                "user_id": 701,
                "direction": "broadcast",
                "body": "Hi Alex, weekend reload bonus is live!",
            },
        )
        assert bc_res == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=6103)

        assert tg_bot.send_message.await_count == 2
        for call in tg_bot.send_message.await_args_list:
            assert call.kwargs.get("disable_notification") is not True

    asyncio.run(exercise())


def test_operational_alerts_and_broadcast_summaries_preserve_normal_notifications():
    async def exercise():
        row = _customer_row()
        db = SimpleNamespace(
            user=AsyncMock(return_value=row),
            broadcast_report=AsyncMock(
                return_value={
                    "id": 50,
                    "status": "completed",
                    "target_label": None,
                    "queued_count": 2,
                    "queued_count_source": "confirmed_queue_count",
                    "created_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
                    "completed_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
                    "delivery": {
                        "api_confirmed": 2,
                        "legacy_sent": 0,
                        "pending": 0,
                        "processing": 0,
                        "skipped": 0,
                        "dead": 0,
                        "uncertain": 0,
                    },
                    "mirror": {
                        "sent": 2,
                        "pending": 0,
                        "processing": 0,
                        "skipped": 0,
                        "dead": 0,
                        "uncertain": 0,
                    },
                    "top_errors": [],
                    "top_skips": [],
                }
            ),
        )
        tg_bot = SimpleNamespace(
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=7101))
        )
        state = SimpleNamespace(
            db=db,
            cfg=_cfg(),
            roles={},
            revoked_roles=set(),
        )
        app = SimpleNamespace(bot=tg_bot)

        # Operational staff-topic error alert
        await _notify_staff_topic_best_effort(
            app,
            state,
            701,
            "⚠️ Delivery outcome uncertain for support job #40 (customer).",
        )
        # Customer failure alert
        await _notify_customer_failure_best_effort(app, state, 701)

        assert tg_bot.send_message.await_count == 2
        for call in tg_bot.send_message.await_args_list:
            assert call.kwargs.get("disable_notification") is not True

        # Broadcast status / completion summary command reply
        reply_mock = AsyncMock()
        msg = SimpleNamespace(reply_text=reply_mock)
        update = SimpleNamespace(
            message=msg,
            effective_message=msg,
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=-100555),
        )
        context = SimpleNamespace(
            args=["50"],
            application=SimpleNamespace(bot_data={"state": state}),
        )
        await bot_mod.broadcast_status(update, context)
        reply_mock.assert_awaited_once()
        assert reply_mock.await_args.kwargs.get("disable_notification") is not True
        assert "BROADCAST #50" in reply_mock.await_args.args[0]

    asyncio.run(exercise())
