"""Broadcast regression checks: consistent onboarding eligibility, preview/confirm,
status diagnostics, claim fencing, and separate durable staff-topic mirrors."""
import ast
import asyncio
import importlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

ROOT = Path(__file__).resolve().parents[1]
MODULE = "crm_runtime" if (ROOT / "crm_runtime.py").exists() else "bot"
BOT = ROOT / (MODULE + ".py")
DB = (ROOT / "database.py").read_text(encoding="utf-8")
WORKERS = (ROOT / "delivery_workers.py").read_text(encoding="utf-8")
SRC = BOT.read_text(encoding="utf-8")


def test_valid_python_and_commands():
    ast.parse(SRC)
    ast.parse(DB)
    ast.parse(WORKERS)
    assert "async def broadcast_status(" in SRC
    assert "async def broadcast_check(" in SRC
    assert '"bstatus": broadcast_status' in SRC
    assert '"bcheck": broadcast_check' in SRC


def test_db_enforces_consistent_eligibility_and_oldest_first_ordering():
    assert "WHERE marketing_opt_in = TRUE" not in DB
    assert DB.count("WHERE NOT is_blocked") >= 4
    assert DB.count("AND NOT bot_blocked") >= 4
    assert DB.count("AND NOT marketing_opted_out") >= 4
    assert "ORDER BY last_seen ASC, topic_id ASC, user_id ASC" in DB
    assert "ON CONFLICT (idempotency_key) DO NOTHING" in DB


def test_group_copy_only_follows_confirmed_sent_delivery_in_separate_worker():
    assert 'row["direction"] == "broadcast"' in DB
    assert "INSERT INTO {M}(broadcast_job_id)" in DB
    assert "async def mirror_worker(" in WORKERS
    assert "async def notification_worker(" in WORKERS
    assert "async def support_worker(" in WORKERS
    assert 'message_thread_id=int(job["topic_id"])' in WORKERS
    assert "async def broadcast_report(" in DB
    assert "async def broadcast_check(" in DB


def test_unreachable_detection():
    runtime = importlib.import_module(MODULE)
    assert runtime.unreachable_player(Exception("Forbidden: bot was blocked by the user"))
    assert runtime.unreachable_player(Exception("Bad Request: chat not found"))
    assert not runtime.unreachable_player(Exception("Too Many Requests: retry after 4"))


def test_mirror_sends_only_to_staff_chat_with_claim_fencing():
    runtime = importlib.import_module(MODULE)

    async def case():
        row = {
            "id": 44,
            "claim_token": "tok-44",
            "attempts": 1,
            "existing_user_id": 100,
            "is_blocked": False,
            "topic_id": 999,
            "topic_status": "open",
            "body": "Hello",
        }
        db = SimpleNamespace(
            outbox_claim_mirror=AsyncMock(return_value=row),
            outbox_mirror_mark_sending=AsyncMock(return_value=True),
            outbox_mirror_result=AsyncMock(return_value=True),
        )
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=777)))
        state = SimpleNamespace(
            db=db,
            cfg=SimpleNamespace(
                group_id=-100909,
                max_delivery_attempts=4,
                delivery_lease_seconds=120,
                telegram_api_call_timeout=10.0,
            ),
        )
        assert await runtime.mirror_one_broadcast(SimpleNamespace(bot=bot), state) is True
        bot.send_message.assert_awaited_once()
        assert bot.send_message.await_args.kwargs["chat_id"] == -100909
        assert bot.send_message.await_args.kwargs["message_thread_id"] == 999
        assert bot.send_message.await_args.kwargs["disable_notification"] is True
        db.outbox_mirror_mark_sending.assert_awaited_once()
        db.outbox_mirror_result.assert_awaited_once_with(
            44, "tok-44", "sent", telegram_message_id=777
        )

    asyncio.run(case())


def test_broadcast_command_creates_preview_draft_and_confirm_wakes_notification_lane():
    runtime = importlib.import_module(MODULE)

    async def case():
        db = SimpleNamespace(
            broadcast_draft=AsyncMock(
                return_value={
                    "id": 22,
                    "eligible_count": 127,
                    "duplicate": False,
                    "state": "draft",
                }
            ),
            broadcast_confirm=AsyncMock(return_value=127),
        )
        state = SimpleNamespace(
            db=db,
            cfg=SimpleNamespace(
                owner_ids={12},
                seed_staff=set(),
                group_id=-10021,
                broadcast_draft_ttl_seconds=900,
            ),
            roles={},
            revoked_roles=set(),
            support_wakeup=MagicMock(),
            broadcast_wakeup=MagicMock(),
        )
        message = SimpleNamespace(
            text="/broadcast Hello {name}",
            message_id=501,
            chat=SimpleNamespace(id=-10021),
            reply_text=AsyncMock(),
        )
        update = SimpleNamespace(
            message=message,
            effective_message=message,
            effective_user=SimpleNamespace(id=12),
            effective_chat=SimpleNamespace(id=-10021),
        )
        context = SimpleNamespace(
            args=["Hello", "{name}"],
            application=SimpleNamespace(bot_data={"state": state}),
        )
        await runtime.broadcast(update, context)
        db.broadcast_draft.assert_awaited_once_with(
            12,
            "Hello {name}",
            None,
            request_key="broadcast-command:-10021:501",
            ttl_seconds=900,
        )
        # Explicit preview/confirmation required: must NOT immediately queue!
        db.broadcast_confirm.assert_not_awaited()
        state.broadcast_wakeup.set.assert_not_called()
        preview_text = message.reply_text.await_args.args[0]
        assert "BROADCAST DRAFT #22" in preview_text
        assert "Eligible recipients: 127" in preview_text
        assert "opted-in" not in preview_text.lower()

        q = SimpleNamespace(data="bc:yes:22", answer=AsyncMock(), edit_message_text=AsyncMock())
        click = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-10021),
            effective_user=SimpleNamespace(id=12),
            callback_query=q,
            effective_message=message,
        )
        await runtime.broadcast_callback(click, context)
        db.broadcast_confirm.assert_awaited_once_with(22, 12, True)
        assert "queued for 127 eligible customers" in q.edit_message_text.await_args.args[0]
        state.broadcast_wakeup.set.assert_called_once()
        state.support_wakeup.set.assert_not_called()

    asyncio.run(case())
