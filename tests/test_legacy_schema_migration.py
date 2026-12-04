"""WishWheel legacy-schema compatibility & migration regression tests.

Initializes a disposable PostgreSQL database with the exact baseline WishWheel
schema from commit 266786f46efc3bb7e679f2bd3765da72351ac6b1 using synthetic
records only, then runs the upgraded additive migrations and verifies full
backward compatibility.

Safety guardrail:
- NEVER reads DATABASE_URL (production).
- Executes ONLY when an explicit isolated TEST_DATABASE_URL is configured.
"""
import asyncio
import os
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg2
from psycopg2.extras import RealDictCursor
import pytest
from telegram.constants import ChatType

import bot
from database import Database, A, B, C, D, H, L, M, N, O, P, PROFILE_QUEUE, Q, S, T, U
from delivery_types import (
    BROADCAST_COMPLETED,
    BROADCAST_COMPLETED_WITH_ERRORS,
    COUNT_SOURCE_ORIGINAL,
    COUNT_SOURCE_RECONSTRUCTED,
    NOTIFICATION_DIRECTIONS,
    SUPPORT_DIRECTIONS,
)

TEST_DB_URL = os.getenv("TEST_DATABASE_URL", "").strip()

pytestmark = pytest.mark.skipif(
    not TEST_DB_URL,
    reason="Set isolated TEST_DATABASE_URL (never production DATABASE_URL) to run WishWheel legacy-schema migration tests.",
)

EXISTING_13_TABLES = (
    "users",
    "topics",
    "staff",
    "wishwheel_accounts",
    "wishwheel_labels",
    "wishwheel_notes",
    "wishwheel_deposits",
    "wishwheel_activity",
    "wishwheel_outbox",
    "wishwheel_shortcuts",
    "wishwheel_broadcasts",
    "wishwheel_account_captures",
    "wishwheel_broadcasts_mirrors",
)


def _reset_and_init_baseline_schema(dsn: str, *, topics_cascade: bool = True) -> None:
    """Drop tables in the disposable DB and create exact baseline 266786f4 schema."""
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for tbl in (
                PROFILE_QUEUE,
                M,
                B,
                Q,
                O,
                H,
                D,
                N,
                L,
                C,
                A,
                S,
                T,
                U,
            ):
                cur.execute(f"DROP TABLE IF EXISTS {tbl} CASCADE")

            # Exact DDL from WishWheel baseline commit 266786f46efc3bb7e679f2bd3765da72351ac6b1
            cur.execute(f"""CREATE TABLE {U} (
                user_id BIGINT PRIMARY KEY, name TEXT NOT NULL DEFAULT '',
                username TEXT NOT NULL DEFAULT '', topic_id BIGINT,
                topic_status TEXT NOT NULL DEFAULT 'open', game TEXT, source TEXT,
                bonus TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                primary_label TEXT NOT NULL DEFAULT 'new',
                primary_label_display TEXT,
                workflow_status TEXT NOT NULL DEFAULT 'new',
                assigned_staff BIGINT,
                profile_message_id BIGINT,
                marketing_opt_in BOOLEAN NOT NULL DEFAULT FALSE,
                marketing_opted_out BOOLEAN NOT NULL DEFAULT FALSE,
                is_blocked BOOLEAN NOT NULL DEFAULT FALSE,
                bot_blocked BOOLEAN NOT NULL DEFAULT FALSE)""")

            topics_fk = (
                f"REFERENCES {U}(user_id) ON DELETE CASCADE"
                if topics_cascade
                else f"REFERENCES {U}(user_id)"
            )
            cur.execute(f"""CREATE TABLE {T} (
                topic_id BIGINT PRIMARY KEY,
                user_id BIGINT NOT NULL {topics_fk})""")

            cur.execute(f"""CREATE TABLE {S} (
                user_id BIGINT PRIMARY KEY, name TEXT NOT NULL DEFAULT '',
                added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                role TEXT NOT NULL DEFAULT 'staff',
                active BOOLEAN NOT NULL DEFAULT TRUE)""")

            cur.execute(f"""CREATE TABLE {A} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                game TEXT NOT NULL, account_username TEXT NOT NULL, changed_by BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                account_password TEXT,
                UNIQUE (user_id, game))""")
            cur.execute(f"CREATE INDEX wishwheel_accounts_lookup ON {A}(LOWER(account_username))")

            cur.execute(f"""CREATE TABLE {C} (
                source_chat_id BIGINT NOT NULL, source_message_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(source_chat_id, source_message_id))""")

            cur.execute(f"""CREATE TABLE {L} (
                user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                label TEXT NOT NULL, changed_by BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                label_display TEXT,
                PRIMARY KEY(user_id, label))""")
            cur.execute(f"CREATE INDEX wishwheel_labels_lookup ON {L}(label)")

            cur.execute(f"""CREATE TABLE {N} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                body TEXT NOT NULL, author_id BIGINT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute(f"CREATE INDEX wishwheel_notes_user_time ON {N}(user_id, created_at DESC)")

            cur.execute(f"""CREATE TABLE {D} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                amount NUMERIC(12,2) NOT NULL CHECK (amount > 0), reference TEXT NOT NULL UNIQUE,
                entered_by BIGINT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")

            cur.execute(f"""CREATE TABLE {H} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT REFERENCES {U}(user_id) ON DELETE CASCADE,
                actor_id BIGINT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute(f"CREATE INDEX wishwheel_activity_user_time ON {H}(user_id, created_at DESC)")

            cur.execute(f"""CREATE TABLE {O} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                direction TEXT NOT NULL CHECK (direction IN ('customer','staff','broadcast','shortcut')),
                source_chat_id BIGINT, source_message_id BIGINT, body TEXT,
                idempotency_key TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                locked_until TIMESTAMPTZ,
                last_error TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), delivered_at TIMESTAMPTZ)""")
            cur.execute(f"CREATE INDEX wishwheel_outbox_pending ON {O}(state, next_attempt, id)")

            cur.execute(f"""CREATE TABLE {Q} (
                shortcut_key TEXT PRIMARY KEY, body TEXT NOT NULL,
                changed_by BIGINT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")

            cur.execute(f"""CREATE TABLE {B} (
                id BIGSERIAL PRIMARY KEY, author_id BIGINT NOT NULL, body TEXT NOT NULL,
                label TEXT, state TEXT NOT NULL DEFAULT 'draft',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), confirmed_at TIMESTAMPTZ)""")

            cur.execute(f"""CREATE TABLE {M} (
                broadcast_job_id BIGINT PRIMARY KEY REFERENCES {O}(id) ON DELETE CASCADE,
                state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                locked_until TIMESTAMPTZ, last_error TEXT NOT NULL DEFAULT '')""")

            cur.execute(f"CREATE INDEX wishwheel_users_topic_lookup ON {U}(topic_id) WHERE topic_id IS NOT NULL")
            cur.execute(f"CREATE INDEX wishwheel_users_activity ON {U}(last_seen)")
    finally:
        conn.close()


def _fake_tg_user(uid: int, name: str = "Synthetic Player", username: str = "synthplayer"):
    return SimpleNamespace(id=uid, full_name=name, first_name=name.split()[0], username=username)


def test_legacy_baseline_migration_preserves_tables_mappings_staff_accounts_consent_and_provenance():
    _reset_and_init_baseline_schema(TEST_DB_URL, topics_cascade=True)

    # Seed synthetic legacy records strictly against the baseline 13-table schema.
    conn = psycopg2.connect(TEST_DB_URL, cursor_factory=RealDictCursor)
    try:
        with conn.cursor() as cur:
            # 3 synthetic legacy customers covering opted-in, opted-out, and neutral consent states
            cur.execute(
                f"""INSERT INTO {U}(
                        user_id, name, username, topic_id, topic_status, game, source, bonus,
                        primary_label, primary_label_display, workflow_status, assigned_staff,
                        profile_message_id, marketing_opt_in, marketing_opted_out, is_blocked, bot_blocked
                    ) VALUES
                    (1001, 'Alice Synth', 'alice_s', 5001, 'open', 'CashMaster', 'facebook', '100%',
                     'vip', 'VIP', 'active', 8002, 7001, TRUE, FALSE, FALSE, FALSE),
                    (1002, 'Bob Synth', 'bob_s', 5002, 'open', 'Juwa', 'instagram', NULL,
                     'new', 'New', 'new', NULL, 7002, FALSE, TRUE, FALSE, FALSE),
                    (1003, 'Cara Synth', 'cara_s', 5003, 'closed', 'Orionstars', NULL, NULL,
                     'new', 'New', 'closed', NULL, NULL, FALSE, FALSE, FALSE, FALSE)"""
            )
            cur.execute(
                f"INSERT INTO {T}(topic_id, user_id) VALUES (5001, 1001), (5002, 1002), (5003, 1003)"
            )
            cur.execute(
                f"""INSERT INTO {S}(user_id, name, role, active) VALUES
                    (8001, 'Synth Owner', 'owner', TRUE),
                    (8002, 'Synth Staff', 'staff', TRUE),
                    (8003, 'Revoked Staff', 'staff', FALSE)"""
            )
            cur.execute(
                f"""INSERT INTO {A}(user_id, game, account_username, changed_by, account_password) VALUES
                    (1001, 'CashMaster', 'alicecm01', 8002, 'legacy_plain_pw_1'),
                    (1002, 'Juwa', 'bobjw02', 8002, 'legacy_plain_pw_2')"""
            )
            cur.execute(
                f"""INSERT INTO {L}(user_id, label, changed_by, label_display) VALUES
                    (1001, 'vip', 8002, 'VIP')"""
            )
            cur.execute(
                f"INSERT INTO {N}(user_id, body, author_id) VALUES (1001, 'Legacy note text', 8002)"
            )
            cur.execute(
                f"INSERT INTO {D}(user_id, amount, reference, entered_by) VALUES (1001, 50.00, 'SYNTH-DEP-1', 8002)"
            )
            cur.execute(
                f"INSERT INTO {H}(user_id, actor_id, action, detail) VALUES (1001, 8002, 'legacy_action', 'ok')"
            )
            cur.execute(
                f"INSERT INTO {Q}(shortcut_key, body, changed_by) VALUES ('welcome', 'Welcome to WishWheel!', 8001)"
            )
            cur.execute(
                f"INSERT INTO {C}(source_chat_id, source_message_id, user_id) VALUES (-100999, 111, 1001)"
            )

            # Historical broadcasts left in legacy 'queued' state after children finished
            cur.execute(
                f"""INSERT INTO {B}(id, author_id, body, label, state, confirmed_at) VALUES
                    (1, 8001, 'Legacy promo #1', NULL, 'queued', NOW() - INTERVAL '2 days'),
                    (2, 8001, 'Legacy promo #2', NULL, 'queued', NOW() - INTERVAL '1 day')"""
            )
            cur.execute(f"SELECT setval(pg_get_serial_sequence('{B}', 'id'), 2, TRUE)")

            # Historical completed deliveries + malformed & orphaned legacy broadcast keys
            cur.execute(
                f"""INSERT INTO {O}(
                        user_id, direction, body, idempotency_key, state, attempts, delivered_at, created_at
                    ) VALUES
                    (1001, 'broadcast', 'Legacy promo #1', 'broadcast:1:1001', 'sent', 1,
                     NOW() - INTERVAL '2 days', NOW() - INTERVAL '2 days'),
                    (1001, 'broadcast', 'Legacy promo #2', 'broadcast:2:1001', 'sent', 1,
                     NOW() - INTERVAL '1 day', NOW() - INTERVAL '1 day'),
                    (1002, 'broadcast', 'Legacy promo #2', 'broadcast:2:1002', 'dead', 5,
                     NULL, NOW() - INTERVAL '1 day'),
                    (1003, 'broadcast', 'Malformed key legacy row', 'broadcast:not_a_num:abc', 'sent', 1,
                     NOW() - INTERVAL '3 days', NOW() - INTERVAL '3 days'),
                    (1003, 'broadcast', 'Orphaned broadcast row', 'broadcast:99999:1003', 'sent', 1,
                     NOW() - INTERVAL '3 days', NOW() - INTERVAL '3 days'),
                    (1001, 'customer', 'Legacy inbound support', 'msg:1001:42', 'sent', 1,
                     NOW() - INTERVAL '2 days', NOW() - INTERVAL '2 days')
                    RETURNING id, idempotency_key"""
            )
            inserted_jobs = {r["idempotency_key"]: int(r["id"]) for r in cur.fetchall()}
            cur.execute(
                f"INSERT INTO {M}(broadcast_job_id, state, attempts) VALUES (%s, 'sent', 1)",
                (inserted_jobs["broadcast:1:1001"],),
            )
        conn.commit()
    finally:
        conn.close()

    # Run upgraded migration TWICE to verify safe additive upgrade + idempotency.
    db = Database(TEST_DB_URL, max_concurrency=4, lease_seconds=60)
    try:
        db.migrate()
        db.migrate()
        db.seed({8001}, {8002, 8003})

        async def verify():
            # 1. Exact 13 existing table names preserved + 1 new additive wishwheel_profile_queue
            def fetch_tables(cur):
                cur.execute(
                    """SELECT tablename FROM pg_tables
                       WHERE schemaname = 'public' ORDER BY tablename"""
                )
                return [r["tablename"] for r in cur.fetchall()]

            actual_tables = set(await db.call(fetch_tables))
            expected_tables = set(EXISTING_13_TABLES) | {PROFILE_QUEUE}
            assert actual_tables == expected_tables
            assert P == PROFILE_QUEUE == "wishwheel_profile_queue"

            # 2. Existing customer-to-topic mappings intact in both users and topics
            for uid, tid in ((1001, 5001), (1002, 5002), (1003, 5003)):
                u_row = await db.user(uid)
                t_row = await db.by_topic(tid)
                assert u_row is not None and int(u_row["topic_id"]) == tid
                assert t_row is not None and int(t_row["user_id"]) == uid

            # 3. Existing staff authorization records & revocation intact across seed/restart
            active_roles = await db.roles()
            revoked = await db.revoked_staff()
            assert active_roles == {8001: "owner", 8002: "staff"}
            assert 8003 in revoked
            assert 8003 not in active_roles

            # 4. Existing account records (usernames + non-destructive legacy password columns) intact
            alice_accts = await db.account_details(1001)
            bob_accts = await db.account_details(1002)
            assert [(a["game"], a["account_username"]) for a in alice_accts] == [("CashMaster", "alicecm01")]
            assert [(a["game"], a["account_username"]) for a in bob_accts] == [("Juwa", "bobjw02")]
            assert alice_accts[0]["has_legacy_plaintext"] is True
            assert alice_accts[0]["has_encrypted_secret"] is False
            assert "account_password" not in alice_accts[0]

            def fetch_raw_account(cur, uid):
                cur.execute(f"SELECT * FROM {A} WHERE user_id = %s ORDER BY game", (uid,))
                return [dict(r) for r in cur.fetchall()]

            raw_alice = await db.call(fetch_raw_account, 1001)
            assert raw_alice[0]["account_password"] == "legacy_plain_pw_1"
            assert raw_alice[0]["account_password_encrypted"] is None
            assert raw_alice[0]["password_migrated_at"] is None

            # 5. Existing consent and opt-out settings preserved verbatim
            u1 = await db.user(1001)
            u2 = await db.user(1002)
            u3 = await db.user(1003)
            assert (u1["marketing_opt_in"], u1["marketing_opted_out"]) == (True, False)
            assert (u2["marketing_opt_in"], u2["marketing_opted_out"]) == (False, True)
            assert (u3["marketing_opt_in"], u3["marketing_opted_out"]) == (False, False)

            # 6. Malformed historical broadcast key survived without crashing migration
            def fetch_outbox_by_key(cur, key):
                cur.execute(f"SELECT * FROM {O} WHERE idempotency_key = %s", (key,))
                return dict(cur.fetchone())

            malformed_row = await db.call(fetch_outbox_by_key, "broadcast:not_a_num:abc")
            assert malformed_row["broadcast_id"] is None
            assert malformed_row["state"] == "sent"
            assert malformed_row["delivery_verified"] is None
            assert malformed_row["telegram_message_id"] is None

            # 7. Historical delivery rows retain accurate provenance (legacy vs API-confirmed)
            b1_job = await db.call(fetch_outbox_by_key, "broadcast:1:1001")
            assert b1_job["broadcast_id"] == 1
            assert b1_job["delivery_verified"] is None
            assert b1_job["telegram_message_id"] is None
            assert b1_job["attempts"] == 1

            st1 = await db.broadcast_report(1)
            assert st1["status"] == BROADCAST_COMPLETED
            assert st1["queued_count_source"] == COUNT_SOURCE_RECONSTRUCTED
            assert st1["originally_queued"] == 1
            assert st1["delivery"]["legacy_sent"] == 1
            assert st1["delivery"]["api_confirmed"] == 0

            st2 = await db.broadcast_report(2)
            assert st2["status"] == BROADCAST_COMPLETED_WITH_ERRORS
            assert st2["queued_count_source"] == COUNT_SOURCE_RECONSTRUCTED
            assert st2["originally_queued"] == 2
            assert st2["delivery"]["legacy_sent"] == 1
            assert st2["delivery"]["api_confirmed"] == 0
            assert st2["delivery"]["dead"] == 1

            chk1 = await db.broadcast_check(1001, 1)
            assert chk1["delivery"]["state"] == "sent"
            assert chk1["delivery"]["delivery_verified"] is None

            # 8. Historical completed deliveries are NEVER replayed by workers
            assert await db.outbox_claim(NOTIFICATION_DIRECTIONS) is None
            assert await db.outbox_claim(SUPPORT_DIRECTIONS) is None
            assert await db.outbox_claim_mirror() is None
            b1_after = await db.call(fetch_outbox_by_key, "broadcast:1:1001")
            assert b1_after["attempts"] == 1
            assert b1_after["delivered_at"] == b1_job["delivered_at"]

        asyncio.run(verify())
    finally:
        db.close()


def test_legacy_topics_without_on_delete_cascade_privacy_deletion_and_customer_isolation():
    """Verify privacy deletion succeeds when legacy `topics` lacks ON DELETE CASCADE
    and never removes another customer's records."""
    _reset_and_init_baseline_schema(TEST_DB_URL, topics_cascade=False)

    conn = psycopg2.connect(TEST_DB_URL)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""INSERT INTO {U}(user_id, name, username, topic_id, marketing_opt_in) VALUES
                    (2001, 'Delete Target', 'del_u', 6001, TRUE),
                    (2002, 'Keep Customer', 'keep_u', 6002, TRUE)"""
            )
            cur.execute(
                f"INSERT INTO {T}(topic_id, user_id) VALUES (6001, 2001), (6002, 2002)"
            )
            cur.execute(
                f"""INSERT INTO {A}(user_id, game, account_username, changed_by, account_password) VALUES
                    (2001, 'CashMaster', 'delacct', 8001, 'pw_del'),
                    (2002, 'CashMaster', 'keepacct', 8001, 'pw_keep')"""
            )
            cur.execute(
                f"""INSERT INTO {L}(user_id, label, changed_by, label_display) VALUES
                    (2001, 'vip', 8001, 'VIP'),
                    (2002, 'vip', 8001, 'VIP')"""
            )
            cur.execute(
                f"""INSERT INTO {N}(user_id, body, author_id) VALUES
                    (2001, 'Target note', 8001),
                    (2002, 'Keep note', 8001)"""
            )
            cur.execute(
                f"""INSERT INTO {D}(user_id, amount, reference, entered_by) VALUES
                    (2001, 25.00, 'DEL-DEP-1', 8001),
                    (2002, 75.00, 'KEEP-DEP-1', 8001)"""
            )
            cur.execute(
                f"""INSERT INTO {H}(user_id, actor_id, action, detail) VALUES
                    (2001, 8001, 'note', 'target'),
                    (2002, 8001, 'note', 'keep')"""
            )
            cur.execute(
                f"""INSERT INTO {O}(user_id, direction, body, idempotency_key, state) VALUES
                    (2001, 'customer', 'target msg', 'msg:2001:1', 'sent'),
                    (2002, 'customer', 'keep msg', 'msg:2002:1', 'sent')"""
            )
            cur.execute(
                f"""INSERT INTO {C}(source_chat_id, source_message_id, user_id) VALUES
                    (-100999, 201, 2001),
                    (-100999, 202, 2002)"""
            )
        conn.commit()
    finally:
        conn.close()

    db = Database(TEST_DB_URL, max_concurrency=4, lease_seconds=60)
    try:
        db.migrate()
        db.migrate()

        async def verify():
            # Confirm legacy `topics` FK truly lacks ON DELETE CASCADE (confdeltype == 'a' NO ACTION)
            def check_fk_action(cur):
                cur.execute(
                    """SELECT confdeltype FROM pg_constraint
                       WHERE conrelid = 'topics'::regclass AND contype = 'f'"""
                )
                return [r["confdeltype"] for r in cur.fetchall()]

            fk_actions = await db.call(check_fk_action)
            assert fk_actions == ["a"], f"Expected non-cascading legacy topics FK ('a'), got {fk_actions}"

            # Queue profile updates for both customers to confirm cascade on new wishwheel_profile_queue too
            await db.profile_queue_enqueue(2001)
            await db.profile_queue_enqueue(2002)

            deleted = await db.delete_user(2001)
            assert deleted is not None and int(deleted["topic_id"]) == 6001

            # Verify customer 2001 is removed everywhere and customer 2002 is untouched everywhere
            def count_for_user(cur, uid):
                counts = {}
                for tbl in (U, T, A, L, N, D, H, O, C, PROFILE_QUEUE):
                    cur.execute(f"SELECT COUNT(*) AS c FROM {tbl} WHERE user_id = %s", (uid,))
                    counts[tbl] = int(cur.fetchone()["c"])
                return counts

            counts_deleted = await db.call(count_for_user, 2001)
            counts_kept = await db.call(count_for_user, 2002)
            assert all(v == 0 for v in counts_deleted.values()), f"Residual deleted user data: {counts_deleted}"
            assert all(v == 1 for v in counts_kept.values()), f"Other customer affected by deletion: {counts_kept}"
            assert (await db.by_topic(6001)) is None
            assert (await db.by_topic(6002))["user_id"] == 2002

        asyncio.run(verify())
    finally:
        db.close()


def test_legacy_migrated_onboarding_consent_eligibility_and_optout_preservation():
    """Verify Facebook onboarding consent is recognized for both legacy and new customers
    without duplicate Telegram /optin, while withdrawn opt-outs remain strictly preserved
    across /start, broadcast preview, confirmation, and pre-send delivery authorization."""
    _reset_and_init_baseline_schema(TEST_DB_URL, topics_cascade=True)

    conn = psycopg2.connect(TEST_DB_URL)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""INSERT INTO {U}(user_id, name, username, topic_id, marketing_opt_in, marketing_opted_out) VALUES
                    (3001, 'Existing OptIn', 'optin_u', 7001, TRUE, FALSE),
                    (3002, 'Existing OptOut', 'optout_u', 7002, FALSE, TRUE),
                    (3003, 'Legacy Onboarded', 'legacy_u', 7003, FALSE, FALSE)"""
            )
            cur.execute(
                f"INSERT INTO {T}(topic_id, user_id) VALUES (7001, 3001), (7002, 3002), (7003, 3003)"
            )
            cur.execute(
                f"INSERT INTO {S}(user_id, name, role, active) VALUES (8001, 'Owner', 'owner', TRUE)"
            )
        conn.commit()
    finally:
        conn.close()

    db = Database(TEST_DB_URL, max_concurrency=4, lease_seconds=60)
    try:
        db.migrate()

        async def verify():
            cfg = SimpleNamespace(
                group_id=-100123456,
                telegram_api_call_timeout=5.0,
                broadcast_gap=1.0,
                broadcast_draft_ttl=900,
                account_secret_storage_enabled=False,
                account_encryption_key="",
                credential_admin_ids=set(),
                owner_ids={8001},
                authorized_staff_ids={8001},
                seed_staff=set(),
            )
            st = bot.State(cfg, db)
            replies = []

            class StubMessage:
                def __init__(self, chat_id):
                    self.chat = SimpleNamespace(id=chat_id, type=ChatType.PRIVATE)

                async def reply_text(self, text, **kwargs):
                    replies.append(text)

            class StubBot:
                def __init__(self):
                    self._next_topic = 7100

                async def create_forum_topic(self, chat_id, name):
                    self._next_topic += 1
                    return SimpleNamespace(message_thread_id=self._next_topic)

            stub_bot = StubBot()

            async def run_start(uid, name, username):
                msg = StubMessage(uid)
                upd = SimpleNamespace(
                    effective_chat=SimpleNamespace(id=uid, type=ChatType.PRIVATE),
                    effective_user=_fake_tg_user(uid, name, username),
                    effective_message=msg,
                    message=msg,
                    callback_query=None,
                )
                ctx = SimpleNamespace(
                    args=[],
                    bot=stub_bot,
                    application=SimpleNamespace(bot_data={"state": st}),
                    bot_data={"state": st},
                )
                await bot.customer_start(upd, ctx)

            # Brand-new Facebook-transferred customer registers via /start
            await run_start(3004, "Brand New Player", "newplayer")
            # Returning opted-in, manually unsubscribed, and legacy customers run /start again
            await run_start(3001, "Existing OptIn", "optin_u")
            await run_start(3002, "Existing OptOut", "optout_u")
            await run_start(3003, "Legacy Onboarded", "legacy_u")

            new_user = await db.user(3004)
            optin_user = await db.user(3001)
            optout_user = await db.user(3002)
            legacy_user = await db.user(3003)
            assert new_user is not None
            # Registration does NOT fabricate synthetic marketing_opt_in=TRUE or consent_updated_at
            assert new_user["marketing_opt_in"] is False
            assert new_user["marketing_opted_out"] is False
            assert new_user["consent_updated_at"] is None
            # Existing rows keep their exact stored flags without overwriting
            assert (optin_user["marketing_opt_in"], optin_user["marketing_opted_out"]) == (True, False)
            assert (optout_user["marketing_opt_in"], optout_user["marketing_opted_out"]) == (False, True)
            assert (legacy_user["marketing_opt_in"], legacy_user["marketing_opted_out"]) == (False, False)

            # Preview and confirmation consistently include 3001, legacy 3003, and new 3004; exclude withdrawn 3002
            draft = await db.broadcast_draft(8001, "Promo check", None, request_key="legacy-consent-check-1")
            assert draft["eligible_count"] == 3
            queued = await db.broadcast_confirm(draft["id"], 8001, True)
            assert queued == 3
            st_new = await db.broadcast_report(draft["id"])
            assert st_new["queued_count_source"] == COUNT_SOURCE_ORIGINAL

            # Pre-send authorization passes for all 3 (including legacy 3003 with marketing_opt_in=False)
            authorized_uids = set()
            for _ in range(3):
                claimed = await db.outbox_claim(NOTIFICATION_DIRECTIONS)
                assert claimed is not None
                auth = await db.outbox_authorize_and_mark_sending(claimed["id"], claimed["claim_token"])
                assert auth["status"] == "authorized"
                authorized_uids.add(int(claimed["user_id"]))
            assert authorized_uids == {3001, 3003, 3004}

            # Manual unsubscribe (db.opt_in(uid, False)) removes 3003 from subsequent drafts
            await db.opt_in(3003, False)
            draft2 = await db.broadcast_draft(8001, "Promo check 2", None, request_key="legacy-consent-check-2")
            assert draft2["eligible_count"] == 2

        asyncio.run(verify())
    finally:
        db.close()
