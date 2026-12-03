"""Regression: support registration (/start) does NOT auto-enroll promotional consent,
/optout is exposed publicly and in /help and /privacy, and existing opt-outs are preserved."""
import ast
import asyncio
import importlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]
BOT = ROOT / "bot.py"
DB = ROOT / "database.py"


def test_python_source_is_valid():
    ast.parse(BOT.read_text(encoding="utf-8"))
    ast.parse(DB.read_text(encoding="utf-8"))


def test_optout_exposed_in_public_menu_help_and_privacy():
    source = BOT.read_text(encoding="utf-8")
    assert 'BotCommand("optout"' in source
    assert '("optout", optout)' in source
    assert "/optout" in source


def test_customer_start_does_not_auto_opt_in_for_promotions():
    bot = importlib.import_module("bot")

    async def exercise():
        saved_row = {
            "user_id": 500,
            "name": "New Player",
            "username": "newplayer",
            "topic_id": 77,
            "topic_status": "open",
            "is_blocked": False,
            "profile_message_id": 99,
            "marketing_opt_in": False,
            "marketing_opted_out": False,
        }
        db = SimpleNamespace(
            user=AsyncMock(side_effect=[None, saved_row]),
            upsert_user=AsyncMock(return_value=saved_row),
            opt_in=AsyncMock(),
            profile_queue_enqueue=AsyncMock(return_value=True),
        )
        cfg = SimpleNamespace(group_id=-1001, telegram_api_call_timeout=10.0)
        s = bot.State(cfg, db)
        msg = SimpleNamespace(reply_text=AsyncMock())
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=500, type="private"),
            effective_user=SimpleNamespace(id=500, full_name="New Player", first_name="New", username="newplayer"),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(
            args=[],
            bot=SimpleNamespace(),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.customer_start(update, ctx)
        db.opt_in.assert_not_awaited()
        msg.reply_text.assert_awaited_once()

    asyncio.run(exercise())


def test_broadcast_requires_affirmative_consent_and_respects_optout():
    database = DB.read_text(encoding="utf-8")
    assert database.count("WHERE marketing_opt_in = TRUE") >= 4
    assert "AND NOT marketing_opted_out" in database
    assert "async def opt_in(" in database
    assert "marketing_opted_out=%s" in database
    # upsert_user must never unconditionally clear bot_blocked or overwrite opt-out.
    upsert_block = database[database.index("async def upsert_user("):database.index("async def register_and_enqueue_incoming(")]
    assert "clear_bot_blocked=False" in upsert_block
    assert "bot_blocked=FALSE" not in upsert_block
    assert "marketing_opted_out" not in upsert_block
