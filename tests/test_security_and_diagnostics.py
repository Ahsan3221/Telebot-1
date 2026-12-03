"""Offline behavioral tests for formatting, deduplication, staff revocation,
profile error handling, consent isolation, credential encryption, migrations,
privacy deletion, authorization on diagnostics, and support transport latency."""
import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from telegram.error import RetryAfter, TelegramError

import bot
from crm import (
    compute_support_latency_summary,
    is_not_modified,
    normalized_telegram_error,
    parse_broadcast_command,
    redact_account_credentials,
)
from database import Database
from delivery_types import DeliveryOutcome, DeliveryResult
from security import (
    AccountSecretVault,
    SecretKeyUnavailableError,
    SecretStorageDisabledError,
    generate_encryption_key,
    migrate_legacy_account_passwords,
)


def _cfg(**overrides):
    defaults = dict(
        group_id=-100900,
        owner_ids={1},
        seed_staff={2},
        credential_admin_ids={99},
        max_delivery_attempts=5,
        broadcast_gap=1.0,
        support_min_interval=0.0,
        mirror_gap=0.1,
        profile_gap=0.1,
        delivery_lease_seconds=120,
        telegram_api_call_timeout=10.0,
        support_queue_warn_seconds=30.0,
        broadcast_draft_ttl_seconds=900,
        account_encryption_key="",
        account_secret_storage_enabled=False,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# 23. Raw multiline formatting is preserved in /broadcast.
def test_raw_multiline_formatting_preserved_in_broadcast_draft():
    raw = (
        '/broadcast@WishWheelBot --label="High Roller"\n'
        "Hey {name} 🎉\n\n"
        "Line 1:   keep spaces\n"
        "Line 2: 💎 Unicode & punctuation! — ok"
    )
    label, body = parse_broadcast_command(raw)
    assert label == "high roller"
    assert body == "Hey {name} 🎉\n\nLine 1:   keep spaces\nLine 2: 💎 Unicode & punctuation! — ok"

    async def case():
        captured = {}

        async def fake_draft(author, text, lbl, *, request_key=None, ttl_seconds=900):
            captured.update(author=author, body=text, label=lbl, request_key=request_key)
            return {"id": 88, "eligible_count": 5, "duplicate": False, "state": "draft"}

        db = SimpleNamespace(broadcast_draft=fake_draft)
        s = bot.State(_cfg(), db)
        msg = SimpleNamespace(
            text=raw,
            message_id=404,
            chat=SimpleNamespace(id=-100900),
            reply_text=AsyncMock(),
        )
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100900),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(args=[], application=SimpleNamespace(bot_data={"state": s}))
        await bot.broadcast(upd, ctx)
        assert captured["body"] == body
        assert captured["label"] == "high roller"
        assert captured["request_key"] == "broadcast-command:-100900:404"

    asyncio.run(case())


# 24. Repeated processing of one staff command does not create duplicate broadcasts.
def test_duplicate_broadcast_command_deduplicated_by_request_key():
    async def case():
        seen_keys = {}

        async def fake_draft(author, text, lbl, *, request_key=None, ttl_seconds=900):
            if request_key in seen_keys:
                return {"id": seen_keys[request_key], "eligible_count": 0, "duplicate": True, "state": "draft"}
            bid = len(seen_keys) + 1
            seen_keys[request_key] = bid
            return {"id": bid, "eligible_count": 10, "duplicate": False, "state": "draft"}

        db = SimpleNamespace(broadcast_draft=fake_draft)
        s = bot.State(_cfg(), db)
        msg = SimpleNamespace(
            text="/broadcast Weekly update\nLine 2",
            message_id=777,
            chat=SimpleNamespace(id=-100900),
            reply_text=AsyncMock(),
        )
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100900),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(args=[], application=SimpleNamespace(bot_data={"state": s}))

        await bot.broadcast(upd, ctx)
        await bot.broadcast(upd, ctx)

        assert len(seen_keys) == 1
        assert "Duplicate command ignored" in msg.reply_text.await_args.args[0]

    asyncio.run(case())


# 25 & 26. Existing staff permissions stay functional; revoked staff cannot regain access through restart.
def test_staff_permissions_and_revoked_staff_blocked_across_restart():
    async def case():
        # Staff ID 2 was in seed_staff, then explicitly revoked (active=FALSE in DB).
        db = SimpleNamespace(
            roles=AsyncMock(return_value={3: "staff"}),
            revoked_staff=AsyncMock(return_value={2}),
        )
        s = bot.State(_cfg(owner_ids={1}, seed_staff={2}), db)
        # Simulate startup loading roles & revoked_roles
        await bot._refresh_roles_cache(s)

        def make_update(uid):
            msg = SimpleNamespace(reply_text=AsyncMock(), sender_chat=None)
            return SimpleNamespace(
                effective_chat=SimpleNamespace(id=-100900),
                effective_user=SimpleNamespace(id=uid),
                effective_message=msg,
                message=msg,
            ), msg

        tg_bot = SimpleNamespace(
            get_chat_member=AsyncMock(return_value=SimpleNamespace(status="administrator"))
        )
        ctx = SimpleNamespace(bot=tg_bot, application=SimpleNamespace(bot_data={"state": s}))

        # Owner (1) and active DB staff (3) remain authorized.
        u1, _ = make_update(1)
        u3, _ = make_update(3)
        assert await bot.authorize(u1, ctx) is True
        assert await bot.authorize(u3, ctx) is True

        # Revoked staff (2) stays denied even though 2 is still in seed_staff and group admin!
        u2, msg2 = make_update(2)
        assert await bot.authorize(u2, ctx) is False
        msg2.reply_text.assert_awaited_once()

    asyncio.run(case())


# 27. Topic_not_modified and Message is not modified are treated as harmless no-ops.
def test_topic_not_modified_and_message_not_modified_harmless_noop():
    assert is_not_modified(TelegramError("Bad Request: Topic_not_modified"))
    assert is_not_modified(TelegramError("Bad Request: message is not modified"))
    assert normalized_telegram_error("Topic_not_modified") == "topic not modified"

    async def case():
        user_row = {
            "user_id": 60,
            "name": "Sam",
            "username": "sam",
            "topic_id": 600,
            "topic_status": "open",
            "profile_message_id": 601,
            "profile_content_hash": "old-hash",
            "topic_title_cached": "old-title",
            "primary_label": "new",
            "workflow_status": "new",
        }
        db = SimpleNamespace(
            user=AsyncMock(return_value=user_row),
            profile_parts=AsyncMock(return_value=([], [], [], {"count": 0, "amount": 0})),
            update_profile_cache=AsyncMock(),
            profile_id=AsyncMock(),
        )
        tg_bot = SimpleNamespace(
            edit_forum_topic=AsyncMock(side_effect=TelegramError("Bad Request: Topic_not_modified")),
            edit_message_text=AsyncMock(side_effect=TelegramError("Bad Request: message is not modified")),
            send_message=AsyncMock(),
            pin_chat_message=AsyncMock(),
        )
        s = bot.State(_cfg(), db)
        retry = await bot.refresh_profile(s, tg_bot, 60)
        assert retry is None
        tg_bot.send_message.assert_not_awaited()
        tg_bot.pin_chat_message.assert_not_awaited()
        assert db.update_profile_cache.await_count == 2

    asyncio.run(case())


# 28. Profile timeouts and rate limits do NOT create duplicate pinned profiles.
def test_profile_timeout_and_rate_limit_do_not_create_duplicate_pins():
    async def case():
        user_row = {
            "user_id": 61,
            "name": "Pat",
            "username": "pat",
            "topic_id": 610,
            "topic_status": "open",
            "profile_message_id": 611,
            "profile_content_hash": "stale-hash",
            "topic_title_cached": "🆕 New | Pat",
            "primary_label": "new",
            "workflow_status": "new",
        }
        db = SimpleNamespace(
            user=AsyncMock(return_value=user_row),
            profile_parts=AsyncMock(return_value=([], [], [], {"count": 0, "amount": 0})),
            update_profile_cache=AsyncMock(),
            profile_id=AsyncMock(),
        )
        s = bot.State(_cfg(), db)

        # Transient timeout during edit_message_text -> defer retry, do NOT send new profile/pin!
        tg_timeout = SimpleNamespace(
            edit_forum_topic=AsyncMock(),
            edit_message_text=AsyncMock(side_effect=TelegramError("Timed out")),
            send_message=AsyncMock(),
            pin_chat_message=AsyncMock(),
        )
        delay = await bot.refresh_profile(s, tg_timeout, 61)
        assert delay == 15
        tg_timeout.send_message.assert_not_awaited()
        tg_timeout.pin_chat_message.assert_not_awaited()
        db.profile_id.assert_not_awaited()

        # RetryAfter during edit_message_text -> defer retry with retry_after, do NOT duplicate pin!
        tg_flood = SimpleNamespace(
            edit_forum_topic=AsyncMock(),
            edit_message_text=AsyncMock(side_effect=RetryAfter(timedelta(seconds=9))),
            send_message=AsyncMock(),
            pin_chat_message=AsyncMock(),
        )
        delay2 = await bot.refresh_profile(s, tg_flood, 61)
        assert delay2 == 10
        tg_flood.send_message.assert_not_awaited()
        tg_flood.pin_chat_message.assert_not_awaited()

    asyncio.run(case())


# 29. Customer opt-out turns off optional broadcasts without disabling legitimate support.
def test_customer_optout_preserves_legitimate_support_delivery():
    async def case():
        user_row = {
            "user_id": 71,
            "name": "Chris",
            "topic_id": 710,
            "topic_status": "open",
            "is_blocked": False,
            "bot_blocked": False,
            "marketing_opt_in": False,
            "marketing_opted_out": True,
        }
        db = SimpleNamespace(user=AsyncMock(return_value=user_row))
        tg_bot = SimpleNamespace(
            copy_message=AsyncMock(return_value=SimpleNamespace(message_id=8111)),
            send_message=AsyncMock(),
        )
        s = bot.State(_cfg(), db)
        app = SimpleNamespace(bot=tg_bot)

        # Broadcast is skipped.
        b_res = await bot.deliver_job(app, s, {"user_id": 71, "direction": "broadcast", "body": "Promo"})
        assert b_res == DeliveryResult(DeliveryOutcome.SKIPPED, "customer_opted_out")
        tg_bot.send_message.assert_not_awaited()

        # Legitimate support message STILL delivers cleanly!
        c_res = await bot.deliver_job(
            app, s, {"user_id": 71, "direction": "customer", "source_chat_id": 71, "source_message_id": 5}
        )
        assert c_res == DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=8111)
        tg_bot.copy_message.assert_awaited_once()

    asyncio.run(case())


# 30. Passwords are NEVER disclosed in ordinary staff /accounts responses or logs.
def test_accounts_response_never_discloses_plaintext_passwords():
    async def case():
        db = SimpleNamespace(
            by_topic=AsyncMock(return_value={"user_id": 81, "name": "Jordan"}),
            account_details=AsyncMock(
                return_value=[
                    {
                        "game": "Firekirin",
                        "account_username": "Jordan333fk",
                        "has_encrypted_secret": True,
                        "has_legacy_plaintext": False,
                    },
                    {
                        "game": "Juwa",
                        "account_username": "Jordan333j",
                        "has_encrypted_secret": False,
                        "has_legacy_plaintext": True,
                    },
                ]
            ),
        )
        s = bot.State(_cfg(), db)
        msg = SimpleNamespace(message_thread_id=810, reply_text=AsyncMock())
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100900),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(args=[], application=SimpleNamespace(bot_data={"state": s}))
        await bot.show_accounts(upd, ctx)
        text = msg.reply_text.await_args.args[0]
        assert "Jordan333fk" in text
        assert "Jordan333j" in text
        assert "not displayed in shared topic" in text
        assert "hidden in shared topic" in text

    asyncio.run(case())
    redacted = redact_account_credentials("Username: Sarah333fk\nPassword: SuperSecret99\nToken 1234567:ABCDEFGHIJKLMNOPQRSTUVWX")
    assert "SuperSecret99" not in redacted
    assert "ABCDEFGHIJKLMNOPQRSTUVWX" not in redacted


# 31. Missing encryption configuration fails closed; encrypted migration round-trip works.
def test_missing_encryption_key_fails_closed_while_support_stays_operational():
    disabled_vault = AccountSecretVault("", storage_enabled=False)
    assert disabled_vault.can_store_secrets is False
    with pytest.raises(SecretStorageDisabledError):
        disabled_vault.encrypt("s3cr3t")

    unkeyed_vault = AccountSecretVault("", storage_enabled=True)
    assert unkeyed_vault.can_store_secrets is False
    with pytest.raises(SecretKeyUnavailableError):
        unkeyed_vault.encrypt("s3cr3t")
    with pytest.raises(SecretKeyUnavailableError):
        unkeyed_vault.decrypt("fernet:v1:abc")

    # In /setaccount, missing key with storage enabled refuses plaintext fallback;
    # username-only saves still succeed!
    async def case():
        db = SimpleNamespace(
            by_topic=AsyncMock(return_value={"user_id": 82, "name": "Taylor"}),
            set_account=AsyncMock(return_value=[]),
            profile_queue_enqueue=AsyncMock(return_value=True),
        )
        s = bot.State(_cfg(account_secret_storage_enabled=True, account_encryption_key=""), db)
        msg = SimpleNamespace(message_thread_id=820, reply_text=AsyncMock())
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100900),
            effective_user=SimpleNamespace(id=1),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(
            args=["Juwa", "taylor333j", "plainpass"],
            bot=MagicMock(),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.cmd_setaccount(upd, ctx)
        db.set_account.assert_not_awaited()
        assert "Refusing plaintext password storage" in msg.reply_text.await_args.args[0]

        # Non-secret username-only save STILL works cleanly!
        ctx.args = ["Juwa", "taylor333j"]
        await bot.cmd_setaccount(upd, ctx)
        db.set_account.assert_awaited_once_with(82, "Juwa", "taylor333j", 1, password_encrypted=None)

    asyncio.run(case())


def test_encrypted_storage_and_resumable_legacy_migration_roundtrip():
    key = generate_encryption_key()
    vault = AccountSecretVault(key, storage_enabled=True)
    assert vault.can_store_secrets is True
    ct = vault.encrypt("my-secret-pass")
    assert ct != "my-secret-pass"
    assert vault.decrypt(ct) == "my-secret-pass"

    rows = [
        {"id": 1, "account_password": "legacy-1", "account_password_encrypted": None},
        {"id": 2, "account_password": "legacy-2", "account_password_encrypted": None},
    ]

    class FakeMigDB:
        async def legacy_plaintext_accounts_batch(self, *, limit=100, unencrypted_only=True, after_id=0):
            if unencrypted_only:
                return [dict(r) for r in rows if r["account_password"] and not r["account_password_encrypted"]][:limit]
            return [dict(r) for r in rows if r["account_password"] and r["id"] > after_id][:limit]

        async def store_encrypted_account_batch(self, updates):
            count = 0
            for rid, enc in updates:
                for r in rows:
                    if r["id"] == rid and r["account_password_encrypted"] is None:
                        r["account_password_encrypted"] = enc
                        count += 1
            return count

        async def clear_verified_plaintext_accounts(self, row_ids, *, actor_id):
            count = 0
            for r in rows:
                if r["id"] in row_ids and r["account_password"] and r["account_password_encrypted"]:
                    r["account_password"] = None
                    count += 1
            return count

        async def count_legacy_plaintext_accounts(self):
            return sum(1 for r in rows if r["account_password"] is not None)

    async def exercise():
        fdb = FakeMigDB()
        # Step 1: Encrypt and verify WITHOUT clearing plaintext yet
        res1 = await migrate_legacy_account_passwords(fdb, vault, clear_plaintext=False)
        assert res1["encrypted"] == 2
        assert res1["verified"] == 2
        assert res1["mismatched_ids"] == []
        assert res1["cleared"] == 0
        assert res1["remaining_plaintext"] == 2

        # Step 2: Re-run with authorized approval to clear verified plaintext
        res2 = await migrate_legacy_account_passwords(fdb, vault, clear_plaintext=True, approved_by=99)
        assert res2["encrypted"] == 0  # Resumable / idempotent
        assert res2["verified"] == 2
        assert res2["cleared"] == 2
        assert res2["remaining_plaintext"] == 0
        assert vault.decrypt(rows[0]["account_password_encrypted"]) == "legacy-1"

    asyncio.run(exercise())


# 32. Database migrations are additive, serialized, non-destructive, repeatable, and preserve legacy tables.
def test_database_migrate_is_additive_serialized_and_repeatable():
    executed = []

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=None):
            executed.append(sql)

        def fetchone(self):
            return {"c": 0, "legacy_staff_table": None}

        def fetchall(self):
            return []

    class FakeConn:
        closed = 0

        def cursor(self):
            return FakeCursor()

        def commit(self):
            pass

        def rollback(self):
            pass

    class FakePool:
        def getconn(self):
            return FakeConn()

        def putconn(self, conn, close=False):
            pass

        def closeall(self):
            pass

    db = Database("postgresql://user:pass@localhost/test")
    db.pool = FakePool()
    db.migrate()
    first_count = len(executed)
    db.migrate()
    assert len(executed) == first_count * 2
    joined_raw = "\n".join(executed)
    joined = joined_raw.upper()
    assert "PG_ADVISORY_XACT_LOCK" in joined
    assert "DROP TABLE" not in joined
    assert "TRUNCATE" not in joined
    assert "DROP COLUMN" not in joined
    # Verify legacy unprefixed tables and WishWheel tables are targeted directly.
    assert "CREATE TABLE IF NOT EXISTS users " in joined_raw
    assert "CREATE TABLE IF NOT EXISTS topics " in joined_raw
    assert "CREATE TABLE IF NOT EXISTS staff " in joined_raw
    assert "CREATE TABLE IF NOT EXISTS wishwheel_outbox " in joined_raw
    assert "CREATE TABLE IF NOT EXISTS wishwheel_broadcasts " in joined_raw
    assert "CREATE TABLE IF NOT EXISTS wishwheel_profile_queue " in joined_raw
    assert "winners_paradise_hub" not in joined_raw.lower()


def test_delete_user_scoped_to_requesting_customer_and_handles_legacy_topics():
    executed = []

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=None):
            executed.append((sql, params))

        def fetchone(self):
            return {"topic_id": 910}

    class FakeConn:
        closed = 0

        def cursor(self):
            return FakeCursor()

        def commit(self):
            pass

        def rollback(self):
            pass

    class FakePool:
        def getconn(self):
            return FakeConn()

        def putconn(self, conn, close=False):
            pass

    db = Database("postgresql://user:pass@localhost/test")
    db.pool = FakePool()
    res = asyncio.run(db.delete_user(91))
    assert res == {"topic_id": 910}
    assert executed == [
        ("DELETE FROM topics WHERE user_id=%s", (91,)),
        ("DELETE FROM users WHERE user_id=%s RETURNING topic_id", (91,)),
    ]


# 33. Privacy deletion removes topic & DB records, scopes strictly to requester, and fails closed if topic delete fails.
def test_privacy_deletion_removes_topic_and_db_record_and_fails_closed():
    async def case():
        db = SimpleNamespace(
            user=AsyncMock(return_value={"user_id": 91, "topic_id": 910}),
            delete_user=AsyncMock(return_value={"topic_id": 910}),
        )
        s = bot.State(_cfg(), db)

        # Cross-customer deletion confirmation button MUST be rejected!
        q_other = SimpleNamespace(data="delete:yes:91", answer=AsyncMock(), edit_message_text=AsyncMock())
        upd_other = SimpleNamespace(
            effective_chat=SimpleNamespace(id=92, type="private"),
            effective_user=SimpleNamespace(id=92),
            callback_query=q_other,
        )
        ctx_other = SimpleNamespace(
            bot=SimpleNamespace(delete_forum_topic=AsyncMock()),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.delete_callback(upd_other, ctx_other)
        db.delete_user.assert_not_awaited()
        ctx_other.bot.delete_forum_topic.assert_not_awaited()

        # Topic deletion fails with transient/permission error -> DB record MUST NOT be deleted.
        q_fail = SimpleNamespace(data="delete:yes:91", answer=AsyncMock(), edit_message_text=AsyncMock())
        upd_fail = SimpleNamespace(
            effective_chat=SimpleNamespace(id=91, type="private"),
            effective_user=SimpleNamespace(id=91),
            callback_query=q_fail,
        )
        ctx_fail = SimpleNamespace(
            bot=SimpleNamespace(delete_forum_topic=AsyncMock(side_effect=TelegramError("Forbidden: not enough rights"))),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.delete_callback(upd_fail, ctx_fail)
        db.delete_user.assert_not_awaited()
        assert "NOT been deleted" in q_fail.edit_message_text.await_args.args[0]

        # Topic deletion succeeds -> DB record IS deleted.
        q_ok = SimpleNamespace(data="delete:yes:91", answer=AsyncMock(), edit_message_text=AsyncMock())
        upd_ok = SimpleNamespace(
            effective_chat=SimpleNamespace(id=91, type="private"),
            effective_user=SimpleNamespace(id=91),
            callback_query=q_ok,
        )
        ctx_ok = SimpleNamespace(
            bot=SimpleNamespace(delete_forum_topic=AsyncMock()),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.delete_callback(upd_ok, ctx_ok)
        db.delete_user.assert_awaited_once_with(91)

    asyncio.run(case())


# 34. Unauthorized users cannot access delivery diagnostics (/health, /bstatus, /bcheck, /uncertain).
def test_unauthorized_users_blocked_from_health_and_diagnostics():
    async def case():
        db = SimpleNamespace(
            roles=AsyncMock(return_value={}),
            revoked_staff=AsyncMock(return_value=set()),
            queue_health_metrics=AsyncMock(),
            broadcast_report=AsyncMock(),
            broadcast_check=AsyncMock(),
            uncertain_support_jobs=AsyncMock(),
        )
        s = bot.State(_cfg(owner_ids={1}, seed_staff=set()), db)
        msg = SimpleNamespace(reply_text=AsyncMock(), sender_chat=None)
        upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id=-100900),
            effective_user=SimpleNamespace(id=55555),
            effective_message=msg,
            message=msg,
        )
        ctx = SimpleNamespace(
            args=["1"],
            bot=SimpleNamespace(get_chat_member=AsyncMock(return_value=SimpleNamespace(status="member"))),
            application=SimpleNamespace(bot_data={"state": s}),
        )
        await bot.health(upd, ctx)
        await bot.broadcast_status(upd, ctx)
        await bot.broadcast_check(upd, ctx)
        await bot.uncertain_jobs_cmd(upd, ctx)

        db.queue_health_metrics.assert_not_awaited()
        db.broadcast_report.assert_not_awaited()
        db.broadcast_check.assert_not_awaited()
        db.uncertain_support_jobs.assert_not_awaited()

    asyncio.run(case())


# 35. Support latency metrics distinguish transport queue wait/delivery from human response time
#     and exclude legacy unverified records from verified transport percentiles.
def test_support_latency_distinguishes_transport_queue_delay_from_human_response_time():
    t0 = datetime(2026, 5, 1, 12, 0, 0, tzinfo=timezone.utc)
    records = [
        # Verified fast customer message: 0.2s queue wait, 0.5s total transport
        {
            "direction": "customer",
            "state": "sent",
            "created_at": t0,
            "first_attempt_at": t0 + timedelta(milliseconds=200),
            "delivered_at": t0 + timedelta(milliseconds=500),
            "delivery_verified": True,
        },
        # Verified slower staff reply: 1.0s queue wait, 1.8s total transport
        {
            "direction": "staff",
            "state": "sent",
            "created_at": t0 + timedelta(minutes=15),  # 15m human staff reply time is NOT included!
            "first_attempt_at": t0 + timedelta(minutes=15, seconds=1),
            "delivered_at": t0 + timedelta(minutes=15, seconds=1, milliseconds=800),
            "delivery_verified": True,
        },
        # Legacy unverified 'sent' row (must NOT pollute verified percentiles)
        {
            "direction": "customer",
            "state": "sent",
            "created_at": t0,
            "first_attempt_at": None,
            "delivered_at": t0 + timedelta(seconds=999),
            "delivery_verified": None,
        },
        {"direction": "customer", "state": "dead", "created_at": t0, "delivered_at": None, "delivery_verified": False},
        {"direction": "staff", "state": "uncertain", "created_at": t0, "delivered_at": None, "delivery_verified": False},
    ]
    summary = compute_support_latency_summary(records)
    assert summary["metric_scope"] == "telegram_transport_latency_only"
    assert summary["includes_human_response_time"] is False
    assert summary["verified_delivered_jobs"] == 2
    assert summary["legacy_unverified_jobs"] == 1
    assert summary["failed_jobs"] == 1
    assert summary["uncertain_jobs"] == 1
    assert summary["max_transport_seconds"] == pytest.approx(1.8, abs=1e-6)
    assert summary["median_transport_seconds"] == pytest.approx(1.15, abs=1e-6)
    assert summary["median_queue_wait_seconds"] == pytest.approx(0.6, abs=1e-6)
