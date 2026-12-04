"""Regression: Facebook onboarding consent is recognized without duplicate Telegram /optin,
customer-facing /optin and /optout commands are removed, and manual unsubscribe / opt-out
withdrawals are strictly preserved across /start and broadcasts."""
import ast
import asyncio
import importlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]
BOT = ROOT / "bot.py"
DB = ROOT / "database.py"
WORKERS = ROOT / "delivery_workers.py"


def test_python_source_is_valid():
    ast.parse(BOT.read_text(encoding="utf-8"))
    ast.parse(DB.read_text(encoding="utf-8"))
    ast.parse(WORKERS.read_text(encoding="utf-8"))


def test_optin_and_optout_removed_from_handlers_menus_help_and_privacy():
    source = BOT.read_text(encoding="utf-8")
    assert "async def optin(" not in source
    assert "async def optout(" not in source
    assert 'BotCommand("optin"' not in source
    assert 'BotCommand("optout"' not in source
    assert '("optin",' not in source
    assert '("optout",' not in source
    assert "/optin" not in source
    assert "/optout" not in source

    bot = importlib.import_module("bot")
    assert not hasattr(bot, "optin")
    assert not hasattr(bot, "optout")

    async def exercise():
        s = bot.State(SimpleNamespace(group_id=-1001, privacy_url=""), SimpleNamespace())
        ctx = SimpleNamespace(application=SimpleNamespace(bot_data={"state": s}))

        help_msg = SimpleNamespace(reply_text=AsyncMock())
        help_upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=501, type="private"),
            message=help_msg,
        )
        await bot.help_command(help_upd, ctx)
        help_text = help_msg.reply_text.await_args.args[0]
        assert "/optin" not in help_text
        assert "/optout" not in help_text
        assert "/privacy" in help_text
        assert "/delete_data" in help_text

        priv_msg = SimpleNamespace(reply_text=AsyncMock())
        priv_upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=501, type="private"),
            message=priv_msg,
        )
        await bot.privacy(priv_upd, ctx)
        priv_text = priv_msg.reply_text.await_args.args[0]
        assert "/optin" not in priv_text
        assert "/optout" not in priv_text
        assert "/delete_data" in priv_text

    asyncio.run(exercise())


def test_customer_start_requires_no_duplicate_enrollment_and_preserves_menu():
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
        db.upsert_user.assert_awaited_once()
        db.opt_in.assert_not_awaited()
        msg.reply_text.assert_awaited_once()
        welcome_text = msg.reply_text.await_args.args[0]
        assert "/optin" not in welcome_text
        assert "/optout" not in welcome_text
        assert "WishWheel" in welcome_text

    asyncio.run(exercise())


def test_broadcast_recognizes_onboarding_consent_and_preserves_manual_optout():
    database = DB.read_text(encoding="utf-8")
    workers = WORKERS.read_text(encoding="utf-8")
    # Consistent eligibility across preview, confirm, and final pre-send checks without requiring /optin.
    assert "WHERE marketing_opt_in = TRUE" not in database
    assert "consent_not_confirmed" not in database
    assert "consent_not_confirmed" not in workers
    assert database.count("WHERE NOT is_blocked") >= 4
    assert database.count("AND NOT bot_blocked") >= 4
    assert database.count("AND NOT marketing_opted_out") >= 4
    # DB-level manual unsubscribe helper remains intact.
    assert "async def opt_in(" in database
    assert "marketing_opted_out=%s" in database
    assert "skip_reason='customer_opted_out'" in database

    # upsert_user never fabricates synthetic marketing_opt_in=TRUE / consent_updated_at=NOW()
    # timestamps, never overwrites marketing_opted_out, and never unconditionally clears bot_blocked.
    upsert_block = database[database.index("async def upsert_user("):database.index("async def register_and_enqueue_incoming(")]
    assert "clear_bot_blocked=False" in upsert_block
    assert "INSERT INTO {U}(user_id,name,username,game,source,bonus)" in upsert_block
    upsert_sql = upsert_block[upsert_block.index("INSERT INTO {U}"):]
    assert "bot_blocked=FALSE" not in upsert_sql
    assert "marketing_opt_in" not in upsert_sql
    assert "marketing_opted_out" not in upsert_sql
    assert "consent_updated_at" not in upsert_sql

    # register_and_enqueue_incoming likewise leaves consent columns unmodified (no fabricated opt-in).
    reg_block = database[database.index("async def register_and_enqueue_incoming("):database.index("async def user(")]
    reg_sql = reg_block[reg_block.index("INSERT INTO {U}"):]
    assert "marketing_opt_in" not in reg_sql
    assert "marketing_opted_out" not in reg_sql
    assert "consent_updated_at" not in reg_sql
