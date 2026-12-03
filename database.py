"""Transactional PostgreSQL access with bounded concurrency, claim fencing, and additive migrations.

Preserves WishWheel's legacy unprefixed core tables (users, topics, staff) and
existing wishwheel_* CRM tables while adding durable reliability structures.
"""
import asyncio
import logging
import threading
import time
import uuid
import weakref

import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor

from delivery_types import (
    ALL_DIRECTIONS,
    BROADCAST_CANCELLED,
    BROADCAST_COMPLETED,
    BROADCAST_COMPLETED_WITH_ERRORS,
    BROADCAST_COMPLETED_WITH_SKIPS,
    BROADCAST_COMPLETED_WITH_UNCERTAIN,
    BROADCAST_DRAFT,
    BROADCAST_PROCESSING,
    BROADCAST_QUEUED,
    COUNT_SOURCE_ORIGINAL,
    COUNT_SOURCE_RECONSTRUCTED,
    DeliveryOutcome,
    PHASE_CLAIMED,
    PHASE_RECORDED,
    PHASE_SENDING,
    PHASE_UNCERTAIN,
    ProfileOwnershipConflictError,
    STATE_DEAD,
    STATE_PENDING,
    STATE_PROCESSING,
    STATE_SENT,
    STATE_SKIPPED,
    STATE_UNCERTAIN,
    SUPPORT_DIRECTIONS,
    TopicOwnershipConflictError,
)
from telegram_errors import sanitize_error

log = logging.getLogger(__name__)

# Legacy unprefixed core tables (MUST NOT be renamed or replaced).
U = "users"
T = "topics"
S = "staff"

# Existing WishWheel CRM tables (exact names preserved).
A = "wishwheel_accounts"
L = "wishwheel_labels"
N = "wishwheel_notes"
D = "wishwheel_deposits"
H = "wishwheel_activity"
O = "wishwheel_outbox"
Q = "wishwheel_shortcuts"
B = "wishwheel_broadcasts"
C = "wishwheel_account_captures"
M = B + "_mirrors"

# New additive background profile maintenance queue table.
PROFILE_QUEUE = "wishwheel_profile_queue"
P = PROFILE_QUEUE

_MIGRATION_LOCK_KEY = 88241937465519283
_TOPIC_ASSIGN_LOCK_NS = 88241937
_PROFILE_ASSIGN_LOCK_NS = 88241938
_DB_BROKEN_ERRORS = tuple(
    err for err in (
        getattr(psycopg2, "OperationalError", None),
        getattr(psycopg2, "InterfaceError", None),
    )
    if isinstance(err, type) and issubclass(err, BaseException)
)
_POOL_ERROR = getattr(pool, "PoolError", RuntimeError)


class _RollbackResult(Exception):
    """Internal control-flow exception ensuring Database.run() rolls back the full transaction."""

    def __init__(self, payload):
        super().__init__("transaction rolled back")
        self.payload = payload


class DatabasePoolExhaustedError(RuntimeError):
    """Raised when bounded database concurrency slots are exhausted."""


def _is_broken_connection(conn, exc) -> bool:
    if conn is not None and getattr(conn, "closed", 0):
        return True
    if _DB_BROKEN_ERRORS and isinstance(exc, _DB_BROKEN_ERRORS):
        return True
    return False


class Database:
    def __init__(self, dsn, *, max_concurrency=8, lease_seconds=120):
        self.dsn = dsn
        self.max_concurrency = max(1, int(max_concurrency))
        self.lease_seconds = max(30, int(lease_seconds))
        self.pool = None
        self._pool_lock = threading.Lock()
        self._ops_cond = threading.Condition(self._pool_lock)
        self._closing = False
        self._active_ops = 0
        self._sync_sem = threading.BoundedSemaphore(self.max_concurrency)
        self._loop_sems = weakref.WeakKeyDictionary()

    def connect(self):
        with self._pool_lock:
            if self._closing:
                raise RuntimeError("Database connection pool is closing or closed")
            if self.pool is None:
                try:
                    self.pool = pool.ThreadedConnectionPool(
                        1,
                        max(2, self.max_concurrency),
                        dsn=self.dsn,
                        cursor_factory=RealDictCursor,
                    )
                except Exception as exc:
                    log.error(
                        "database_connection_error phase=connect type=%s error=%s",
                        type(exc).__name__,
                        sanitize_error(exc),
                    )
                    raise
        return self

    def close(self, timeout=15.0):
        deadline = time.monotonic() + max(0.5, float(timeout))
        with self._ops_cond:
            self._closing = True
            while self._active_ops > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    log.warning(
                        "database_connection_error phase=close active_ops=%d timeout=true",
                        self._active_ops,
                    )
                    break
                self._ops_cond.wait(timeout=remaining)
            if self.pool is not None:
                try:
                    self.pool.closeall()
                finally:
                    self.pool = None

    def run(self, fn, *args):
        acquired = self._sync_sem.acquire(timeout=30.0)
        if not acquired:
            log.error(
                "database_connection_error phase=acquire concurrency_limit=%d",
                self.max_concurrency,
            )
            raise DatabasePoolExhaustedError("Database concurrency limit reached")

        op_registered = False
        conn = None
        broken = False
        try:
            with self._ops_cond:
                if self._closing:
                    raise RuntimeError("Database connection pool is closing or closed")
                self._active_ops += 1
                op_registered = True

            self.connect()
            try:
                conn = self.pool.getconn()
            except Exception as exc:
                log.error(
                    "database_connection_error phase=getconn type=%s error=%s",
                    type(exc).__name__,
                    sanitize_error(exc),
                )
                raise

            with conn.cursor() as cur:
                result = fn(cur, *args)
            conn.commit()
            return result
        except Exception as exc:
            if conn is not None:
                if _is_broken_connection(conn, exc):
                    broken = True
                else:
                    try:
                        conn.rollback()
                    except Exception:
                        broken = True
            if broken or isinstance(exc, _POOL_ERROR):
                log.error(
                    "database_connection_error phase=run type=%s error=%s",
                    type(exc).__name__,
                    sanitize_error(exc),
                )
            raise
        finally:
            if conn is not None and self.pool is not None:
                try:
                    self.pool.putconn(conn, close=broken)
                except TypeError:
                    self.pool.putconn(conn)
                except Exception as exc:
                    log.error(
                        "database_connection_error phase=putconn type=%s error=%s",
                        type(exc).__name__,
                        sanitize_error(exc),
                    )
            if op_registered:
                with self._ops_cond:
                    self._active_ops -= 1
                    self._ops_cond.notify_all()
            self._sync_sem.release()

    async def call(self, fn, *args):
        loop = asyncio.get_running_loop()
        sem = self._loop_sems.get(loop)
        if sem is None:
            sem = asyncio.Semaphore(self.max_concurrency)
            self._loop_sems[loop] = sem
        async with sem:
            return await asyncio.to_thread(self.run, fn, *args)

    async def ping(self):
        started = time.monotonic()

        def fn(cur):
            cur.execute("SELECT 1 AS ok")
            return cur.fetchone()

        try:
            row = await self.call(fn)
            latency_ms = int((time.monotonic() - started) * 1000)
            return {"ok": bool(row and row.get("ok") == 1), "latency_ms": latency_ms}
        except Exception as exc:
            return {"ok": False, "error": sanitize_error(exc)}

    def migrate(self):
        def script(cur):
            # Serialize concurrent startup migrations; lock releases on commit/rollback.
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (_MIGRATION_LOCK_KEY,))

            # CREATE/ALTER remain strictly additive: existing customers and topic IDs survive.
            cur.execute(f"""CREATE TABLE IF NOT EXISTS {U} (
                user_id BIGINT PRIMARY KEY, name TEXT NOT NULL DEFAULT '',
                username TEXT NOT NULL DEFAULT '', topic_id BIGINT,
                topic_status TEXT NOT NULL DEFAULT 'open', game TEXT, source TEXT,
                bonus TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            for column, definition in (
                ("source", "TEXT"),
                ("bonus", "TEXT"),
                ("topic_status", "TEXT NOT NULL DEFAULT 'open'"),
                ("primary_label", "TEXT NOT NULL DEFAULT 'new'"),
                ("primary_label_display", "TEXT"),
                ("workflow_status", "TEXT NOT NULL DEFAULT 'new'"),
                ("assigned_staff", "BIGINT"),
                ("profile_message_id", "BIGINT"),
                ("profile_content_hash", "TEXT"),
                ("topic_title_cached", "TEXT"),
                ("marketing_opt_in", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("marketing_opted_out", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("consent_updated_at", "TIMESTAMPTZ"),
                ("is_blocked", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("bot_blocked", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("bot_blocked_at", "TIMESTAMPTZ"),
                ("topic_creation_uncertain", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("topic_creation_uncertain_at", "TIMESTAMPTZ"),
                ("topic_creation_error", "TEXT NOT NULL DEFAULT ''"),
                ("topic_creation_op_id", "TEXT"),
                ("topic_creation_started_at", "TIMESTAMPTZ"),
                ("profile_creation_uncertain", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("profile_creation_uncertain_at", "TIMESTAMPTZ"),
                ("profile_creation_error", "TEXT NOT NULL DEFAULT ''"),
                ("profile_creation_op_id", "TEXT"),
                ("profile_creation_topic_id", "BIGINT"),
                ("profile_creation_started_at", "TIMESTAMPTZ"),
                ("profile_pin_pending", "BOOLEAN NOT NULL DEFAULT FALSE"),
                ("profile_pinned_message_id", "BIGINT"),
            ):
                cur.execute(f"ALTER TABLE {U} ADD COLUMN IF NOT EXISTS {column} {definition}")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {T} (
                topic_id BIGINT PRIMARY KEY,
                user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE)""")
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_users_profile_msg_id "
                f"ON {U}(profile_message_id) WHERE profile_message_id IS NOT NULL"
            )

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {S} (
                user_id BIGINT PRIMARY KEY, name TEXT NOT NULL DEFAULT '',
                added_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute(f"ALTER TABLE {S} ADD COLUMN IF NOT EXISTS role TEXT NOT NULL DEFAULT 'staff'")
            cur.execute(f"ALTER TABLE {S} ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT TRUE")
            # WishWheel uses the unprefixed legacy staff table directly (S == "staff").
            if S != "staff":
                cur.execute("SELECT to_regclass('staff') AS legacy_staff_table")
                legacy = cur.fetchone()
                if legacy and legacy["legacy_staff_table"] is not None:
                    cur.execute(f"""INSERT INTO {S}(user_id,name,role,active)
                        SELECT user_id,COALESCE(name,'Staff'),'staff',TRUE FROM staff
                        ON CONFLICT (user_id) DO NOTHING""")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {A} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                game TEXT NOT NULL, account_username TEXT NOT NULL, changed_by BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE (user_id,game))""")
            cur.execute(f"ALTER TABLE {A} ADD COLUMN IF NOT EXISTS account_password TEXT")
            cur.execute(f"ALTER TABLE {A} ADD COLUMN IF NOT EXISTS account_password_encrypted TEXT")
            cur.execute(f"ALTER TABLE {A} ADD COLUMN IF NOT EXISTS password_migrated_at TIMESTAMPTZ")
            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_accounts_lookup ON {A}(LOWER(account_username))")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {C} (
                source_chat_id BIGINT NOT NULL, source_message_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(source_chat_id, source_message_id))""")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {L} (
                user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                label TEXT NOT NULL, changed_by BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY(user_id,label))""")
            cur.execute(f"ALTER TABLE {L} ADD COLUMN IF NOT EXISTS label_display TEXT")
            cur.execute(f"UPDATE {L} SET label_display=label WHERE label_display IS NULL")
            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_labels_lookup ON {L}(label)")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {N} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                body TEXT NOT NULL, author_id BIGINT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_notes_user_time ON {N}(user_id, created_at DESC)")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {D} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                amount NUMERIC(12,2) NOT NULL CHECK (amount > 0), reference TEXT NOT NULL UNIQUE,
                entered_by BIGINT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {H} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT REFERENCES {U}(user_id) ON DELETE CASCADE,
                actor_id BIGINT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_activity_user_time ON {H}(user_id, created_at DESC)")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {O} (
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES {U}(user_id) ON DELETE CASCADE,
                direction TEXT NOT NULL CHECK (direction IN ('customer','staff','broadcast','shortcut')),
                source_chat_id BIGINT, source_message_id BIGINT, body TEXT,
                idempotency_key TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                locked_until TIMESTAMPTZ,
                last_error TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), delivered_at TIMESTAMPTZ)""")
            for column, definition in (
                ("skip_reason", "TEXT"),
                ("telegram_message_id", "BIGINT"),
                ("finished_at", "TIMESTAMPTZ"),
                ("first_attempt_at", "TIMESTAMPTZ"),
                ("claim_token", "UUID"),
                ("delivery_verified", "BOOLEAN"),
                ("delivery_phase", "TEXT"),
                ("broadcast_id", "BIGINT"),
            ):
                cur.execute(f"ALTER TABLE {O} ADD COLUMN IF NOT EXISTS {column} {definition}")

            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_outbox_pending ON {O}(state, next_attempt, id)")
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_outbox_direction_pending "
                f"ON {O}(direction, state, next_attempt, id)"
            )
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_outbox_processing_lease "
                f"ON {O}(direction, locked_until, id) WHERE state = 'processing'"
            )
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_outbox_broadcast_state "
                f"ON {O}(broadcast_id, state)"
            )
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_outbox_user_active "
                f"ON {O}(user_id, direction, id) WHERE state IN ('pending', 'processing')"
            )
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_outbox_support_latency "
                f"ON {O}(direction, created_at) WHERE state = 'sent' AND delivered_at IS NOT NULL"
            )

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {Q} (
                shortcut_key TEXT PRIMARY KEY, body TEXT NOT NULL,
                changed_by BIGINT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")

            cur.execute(f"""CREATE TABLE IF NOT EXISTS {B} (
                id BIGSERIAL PRIMARY KEY, author_id BIGINT NOT NULL, body TEXT NOT NULL,
                label TEXT, state TEXT NOT NULL DEFAULT 'draft',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), confirmed_at TIMESTAMPTZ)""")
            for column, definition in (
                ("completed_at", "TIMESTAMPTZ"),
                ("queued_count", "INTEGER"),
                ("queued_count_source", "TEXT"),
                ("request_key", "TEXT"),
                ("expires_at", "TIMESTAMPTZ"),
            ):
                cur.execute(f"ALTER TABLE {B} ADD COLUMN IF NOT EXISTS {column} {definition}")
            cur.execute(
                f"CREATE UNIQUE INDEX IF NOT EXISTS wishwheel_broadcasts_request_key_uniq "
                f"ON {B}(request_key) WHERE request_key IS NOT NULL"
            )

            # Mirror jobs are added only after a confirmed Telegram customer delivery.
            cur.execute(f"""CREATE TABLE IF NOT EXISTS {M} (
                broadcast_job_id BIGINT PRIMARY KEY REFERENCES {O}(id) ON DELETE CASCADE,
                state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                locked_until TIMESTAMPTZ, last_error TEXT NOT NULL DEFAULT '')""")
            for column, definition in (
                ("skip_reason", "TEXT"),
                ("finished_at", "TIMESTAMPTZ"),
                ("claim_token", "UUID"),
                ("telegram_message_id", "BIGINT"),
                ("delivery_phase", "TEXT"),
                ("created_at", "TIMESTAMPTZ NOT NULL DEFAULT NOW()"),
            ):
                cur.execute(f"ALTER TABLE {M} ADD COLUMN IF NOT EXISTS {column} {definition}")
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_mirrors_pending "
                f"ON {M}(state, next_attempt, broadcast_job_id)"
            )

            # Persistent coalesced profile maintenance queue (cascades on privacy deletion).
            cur.execute(f"""CREATE TABLE IF NOT EXISTS {P} (
                user_id BIGINT PRIMARY KEY REFERENCES {U}(user_id) ON DELETE CASCADE,
                requested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                generation BIGINT NOT NULL DEFAULT 1)""")
            cur.execute(
                f"ALTER TABLE {P} ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 1"
            )
            cur.execute(
                f"CREATE INDEX IF NOT EXISTS wishwheel_profile_queue_next "
                f"ON {P}(next_attempt, requested_at)"
            )

            # Preserve existing WishWheel lookup indexes on legacy users table.
            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_users_topic_lookup ON {U}(topic_id) WHERE topic_id IS NOT NULL")
            cur.execute(f"CREATE INDEX IF NOT EXISTS wishwheel_users_activity ON {U}(last_seen)")

            # Safe, validated backfill for broadcast_id (never casts malformed keys).
            cur.execute(f"""UPDATE {O}
                SET broadcast_id = CAST(SPLIT_PART(idempotency_key, ':', 2) AS BIGINT)
                WHERE broadcast_id IS NULL
                  AND direction = 'broadcast'
                  AND idempotency_key ~ '^broadcast:[0-9]{{1,18}}:[0-9]{{1,18}}$'""")

            # Report malformed or orphaned historical broadcast rows without failing migration.
            cur.execute(f"""SELECT COUNT(*) AS c FROM {O}
                WHERE direction = 'broadcast' AND broadcast_id IS NULL""")
            malformed = cur.fetchone()
            if malformed and int(malformed["c"]) > 0:
                log.warning(
                    "migration_legacy_broadcast_keys_unparsed count=%d",
                    int(malformed["c"]),
                )

            cur.execute(f"""SELECT COUNT(*) AS c FROM {O} o
                LEFT JOIN {B} b ON b.id = o.broadcast_id
                WHERE o.direction = 'broadcast' AND o.broadcast_id IS NOT NULL AND b.id IS NULL""")
            orphaned = cur.fetchone()
            if orphaned and int(orphaned["c"]) > 0:
                log.warning(
                    "migration_legacy_broadcast_jobs_orphaned count=%d",
                    int(orphaned["c"]),
                )

            # Backfill surviving-row count for historical non-draft broadcasts with explicit provenance.
            # Reconstructed counts from surviving rows are never represented as original verified totals.
            cur.execute(f"""UPDATE {B} b
                SET queued_count = COALESCE((
                        SELECT COUNT(*) FROM {O} o
                        WHERE o.direction = 'broadcast' AND o.broadcast_id = b.id
                    ), 0),
                    queued_count_source = %s
                WHERE b.queued_count IS NULL
                  AND b.state NOT IN (%s, %s)""", (COUNT_SOURCE_RECONSTRUCTED, BROADCAST_DRAFT, BROADCAST_CANCELLED))
            cur.execute(f"""UPDATE {B}
                SET queued_count_source = %s
                WHERE queued_count IS NOT NULL
                  AND queued_count_source IS NULL
                  AND state NOT IN (%s, %s)""", (COUNT_SOURCE_RECONSTRUCTED, BROADCAST_DRAFT, BROADCAST_CANCELLED))

            # Reconcile historical stuck parent states (e.g. 'queued' with all children finished)
            # without resending or mutating any historical outbox delivery rows.
            cur.execute(f"""SELECT id FROM {B}
                WHERE state IN (%s, %s)
                ORDER BY id ASC""", (BROADCAST_QUEUED, BROADCAST_PROCESSING))
            stale_parents = cur.fetchall()
            for parent in stale_parents:
                self._reconcile_broadcast_cur(cur, int(parent["id"]))

        self.run(script)

    def seed(self, owners, staff):
        def fn(cur):
            for uid in owners:
                cur.execute(f"""INSERT INTO {S}(user_id,name,role,active) VALUES (%s,'Owner','owner',TRUE)
                    ON CONFLICT(user_id) DO UPDATE SET role='owner',active=TRUE""", (uid,))
            for uid in staff - owners:
                # Previously revoked users are not silently re-enabled after restart.
                cur.execute(f"""INSERT INTO {S}(user_id,name,role,active) VALUES (%s,'Staff','staff',TRUE)
                    ON CONFLICT(user_id) DO NOTHING""", (uid,))
        self.run(fn)

    async def roles(self):
        def fn(cur):
            cur.execute(f"SELECT user_id, role FROM {S} WHERE active = TRUE")
            return {int(x["user_id"]): x["role"] for x in cur.fetchall()}
        return await self.call(fn)

    async def revoked_staff(self):
        def fn(cur):
            cur.execute(f"SELECT user_id FROM {S} WHERE active = FALSE")
            return {int(x["user_id"]) for x in cur.fetchall()}
        return await self.call(fn)

    async def staff_set(self, uid, name, role, active):
        def fn(cur):
            cur.execute(f"""INSERT INTO {S}(user_id,name,role,active) VALUES(%s,%s,%s,%s)
                ON CONFLICT(user_id) DO UPDATE SET name=EXCLUDED.name,
                role=EXCLUDED.role, active=EXCLUDED.active""", (uid, name, role, active))
        await self.call(fn)

    async def upsert_user(
        self,
        user,
        *,
        game=None,
        source=None,
        bonus=None,
        touch=True,
        clear_bot_blocked=False,
    ):
        """Upsert customer metadata without altering block or marketing consent flags.

        bot_blocked is ONLY cleared when clear_bot_blocked=True (direct private customer activity).
        """
        def fn(cur):
            cur.execute(f"""INSERT INTO {U}(user_id,name,username,game,source,bonus)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT(user_id) DO UPDATE SET
                    name=EXCLUDED.name,
                    username=EXCLUDED.username,
                    game=COALESCE(EXCLUDED.game,{U}.game),
                    source=COALESCE(EXCLUDED.source,{U}.source),
                    bonus=COALESCE(EXCLUDED.bonus,{U}.bonus),
                    last_seen=CASE WHEN %s THEN NOW() ELSE {U}.last_seen END,
                    bot_blocked=CASE WHEN %s THEN FALSE ELSE {U}.bot_blocked END,
                    bot_blocked_at=CASE WHEN %s THEN NULL ELSE {U}.bot_blocked_at END
                RETURNING *""", (
                user.id,
                user.full_name or user.first_name or "Unknown",
                user.username or "",
                game,
                source,
                bonus,
                bool(touch),
                bool(clear_bot_blocked),
                bool(clear_bot_blocked),
            ))
            return dict(cur.fetchone())
        return await self.call(fn)

    async def register_and_enqueue_incoming(self, user, source_chat_id, source_message_id):
        """Atomically verify access, upsert customer metadata, and persist incoming support reference."""
        key = f"customer:{source_chat_id}:{source_message_id}"

        def fn(cur):
            cur.execute(f"SELECT is_blocked FROM {U} WHERE user_id=%s FOR UPDATE", (user.id,))
            existing = cur.fetchone()
            if existing and existing.get("is_blocked"):
                return {"status": "blocked", "job_id": None}

            cur.execute(f"""INSERT INTO {U}(user_id,name,username)
                VALUES (%s,%s,%s)
                ON CONFLICT(user_id) DO UPDATE SET
                    name=EXCLUDED.name,
                    username=EXCLUDED.username,
                    last_seen=NOW(),
                    bot_blocked=FALSE,
                    bot_blocked_at=NULL
                RETURNING is_blocked""", (
                user.id,
                user.full_name or user.first_name or "Unknown",
                user.username or "",
            ))
            saved = cur.fetchone()
            if saved and saved.get("is_blocked"):
                return {"status": "blocked", "job_id": None}

            cur.execute(f"""INSERT INTO {O}(
                    user_id, direction, source_chat_id, source_message_id, idempotency_key
                )
                VALUES (%s, 'customer', %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id""", (user.id, source_chat_id, source_message_id, key))
            row = cur.fetchone()
            if row is None:
                return {"status": "duplicate", "job_id": None}
            return {"status": "enqueued", "job_id": int(row["id"])}

        return await self.call(fn)

    async def user(self, user_id):
        def fn(cur):
            cur.execute(f"SELECT * FROM {U} WHERE user_id=%s", (user_id,))
            row = cur.fetchone()
            return dict(row) if row else None
        return await self.call(fn)

    async def by_topic(self, topic_id):
        def fn(cur):
            cur.execute(f"SELECT * FROM {U} WHERE topic_id=%s", (topic_id,))
            row = cur.fetchone()
            return dict(row) if row else None
        return await self.call(fn)

    async def begin_topic_creation_intent(self, user_id, *, expected_topic_id=None, op_id=None):
        """Durably record topic creation intent BEFORE calling Telegram create_forum_topic().

        Sets both topic_creation_uncertain and a unique topic_creation_op_id so a crash,
        cancellation, or lost DB connection after initiating creation always leaves a
        recoverable uncertainty record blocking blind duplicate topic creation.
        """
        def fn(cur):
            cur.execute(
                f"""SELECT topic_id, topic_creation_uncertain, topic_creation_op_id
                    FROM {U}
                    WHERE user_id=%s
                    FOR UPDATE""",
                (user_id,),
            )
            row = cur.fetchone()
            if not row:
                raise ValueError("Customer must exist before topic creation intent")
            if row["topic_creation_uncertain"] or row["topic_creation_op_id"] is not None:
                return {
                    "status": "blocked_uncertain",
                    "op_id": row["topic_creation_op_id"],
                    "topic_id": row["topic_id"],
                }
            current_tid = row["topic_id"]
            if expected_topic_id is None and current_tid is not None:
                return {
                    "status": "already_assigned",
                    "op_id": None,
                    "topic_id": int(current_tid),
                }
            if (
                expected_topic_id is not None
                and current_tid is not None
                and int(current_tid) != int(expected_topic_id)
            ):
                return {
                    "status": "already_assigned",
                    "op_id": None,
                    "topic_id": int(current_tid),
                }
            token = str(op_id or uuid.uuid4())
            in_progress_msg = sanitize_error(f"Topic creation in progress (op={token})", 300)
            cur.execute(
                f"""UPDATE {U}
                    SET topic_creation_uncertain=TRUE,
                        topic_creation_uncertain_at=NOW(),
                        topic_creation_op_id=%s,
                        topic_creation_started_at=NOW(),
                        topic_creation_error=%s
                    WHERE user_id=%s""",
                (token, in_progress_msg, user_id),
            )
            return {"status": "created", "op_id": token, "topic_id": current_tid}
        return await self.call(fn)

    async def abort_topic_creation_intent(self, user_id, op_id):
        """Clear a durable topic creation intent ONLY after a definitive API rejection."""
        if not op_id:
            return False

        def fn(cur):
            cur.execute(
                f"""UPDATE {U}
                    SET topic_creation_uncertain=FALSE,
                        topic_creation_uncertain_at=NULL,
                        topic_creation_op_id=NULL,
                        topic_creation_started_at=NULL,
                        topic_creation_error=''
                    WHERE user_id=%s
                      AND topic_creation_op_id=%s
                    RETURNING user_id""",
                (user_id, str(op_id)),
            )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def assign_topic(
        self,
        user_id,
        topic_id,
        *,
        title_cached=None,
        expected_op_id=None,
        require_unresolved_intent=False,
        actor_id=None,
        audit_action=None,
        return_result=False,
    ):
        """Transactionally validate ownership and assign a topic without overwriting another customer.

        Checks both {U} and {T}, serializes concurrent assignments to the same topic_id via a
        transaction-scoped advisory lock plus conflict-safe INSERT ... ON CONFLICT DO NOTHING,
        and rolls back the entire transaction on any ownership or fencing conflict.
        """
        target_tid = int(topic_id)
        if target_tid <= 0:
            raise ValueError("topic_id must be a positive integer")
        uid_int = int(user_id)

        def fn(cur):
            cur.execute(
                "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                (_TOPIC_ASSIGN_LOCK_NS, str(target_tid)),
            )
            cur.execute(
                f"""SELECT user_id, topic_id, topic_creation_uncertain, topic_creation_op_id
                    FROM {U}
                    WHERE user_id=%s OR topic_id=%s
                    ORDER BY user_id
                    FOR UPDATE""",
                (uid_int, target_tid),
            )
            rows = cur.fetchall()
            row = next((r for r in rows if int(r["user_id"]) == uid_int), None)
            if not row:
                if return_result:
                    raise _RollbackResult({
                        "status": "not_found",
                        "reason": "customer_not_found",
                        "detail": "Customer not found.",
                    })
                raise ValueError("Customer must exist before topic assignment")

            conflicting_user = next(
                (
                    r for r in rows
                    if int(r["user_id"]) != uid_int
                    and r["topic_id"] is not None
                    and int(r["topic_id"]) == target_tid
                ),
                None,
            )
            cur.execute(
                f"""SELECT topic_id, user_id
                    FROM {T}
                    WHERE topic_id=%s
                    FOR UPDATE""",
                (target_tid,),
            )
            topic_row = cur.fetchone()
            conflicting_topic = topic_row is not None and int(topic_row["user_id"]) != uid_int
            if conflicting_user is not None or conflicting_topic:
                raise _RollbackResult({
                    "status": "conflict",
                    "reason": "topic_owned_by_another_customer",
                    "topic_id": target_tid,
                    "detail": f"Forum topic {target_tid} is already mapped to another customer.",
                })

            prev_op = row["topic_creation_op_id"]
            has_unresolved = bool(row["topic_creation_uncertain"] or prev_op is not None)
            if require_unresolved_intent and not has_unresolved:
                raise _RollbackResult({
                    "status": "no_unresolved_intent",
                    "reason": "no_unresolved_topic_intent",
                    "topic_id": target_tid,
                    "detail": "Customer has no unresolved topic creation intent.",
                })
            if expected_op_id is not None and prev_op != str(expected_op_id):
                raise _RollbackResult({
                    "status": "stale_op_id",
                    "reason": "stale_operation_id",
                    "topic_id": target_tid,
                    "detail": "Topic creation operation ID is stale or does not match the current pending intent.",
                })

            old = row["topic_id"]
            if old and int(old) != target_tid:
                cur.execute(
                    f"DELETE FROM {T} WHERE topic_id=%s AND user_id=%s",
                    (int(old), uid_int),
                )
            cur.execute(
                f"""UPDATE {U}
                    SET topic_id=%s,
                        topic_status='open',
                        profile_message_id=NULL,
                        profile_content_hash=NULL,
                        profile_pin_pending=FALSE,
                        profile_pinned_message_id=NULL,
                        topic_title_cached=%s,
                        topic_creation_uncertain=FALSE,
                        topic_creation_uncertain_at=NULL,
                        topic_creation_error='',
                        topic_creation_op_id=NULL,
                        topic_creation_started_at=NULL,
                        profile_creation_uncertain=FALSE,
                        profile_creation_uncertain_at=NULL,
                        profile_creation_error='',
                        profile_creation_op_id=NULL,
                        profile_creation_topic_id=NULL,
                        profile_creation_started_at=NULL
                    WHERE user_id=%s""",
                (target_tid, title_cached, uid_int),
            )
            cur.execute(
                f"""INSERT INTO {T}(topic_id, user_id)
                    VALUES (%s, %s)
                    ON CONFLICT (topic_id) DO NOTHING""",
                (target_tid, uid_int),
            )
            cur.execute(
                f"SELECT user_id FROM {T} WHERE topic_id=%s",
                (target_tid,),
            )
            verified_owner = cur.fetchone()
            if not verified_owner or int(verified_owner["user_id"]) != uid_int:
                raise _RollbackResult({
                    "status": "conflict",
                    "reason": "topic_owned_by_another_customer",
                    "topic_id": target_tid,
                    "detail": f"Forum topic {target_tid} is already mapped to another customer.",
                })
            if actor_id is not None and audit_action:
                detail = f"topic_id={target_tid} cleared_op={prev_op}" if prev_op else f"topic_id={target_tid}"
                self._audit(cur, uid_int, actor_id, audit_action, detail)
            return {
                "status": "assigned",
                "topic_id": target_tid,
                "cleared_op_id": prev_op,
            }

        try:
            res = await self.call(fn)
        except _RollbackResult as abort:
            payload = abort.payload
            if return_result:
                return payload
            if payload.get("status") == "conflict":
                raise TopicOwnershipConflictError(
                    payload["detail"],
                    topic_id=target_tid,
                    reason=payload.get("reason", "topic_owned_by_another_customer"),
                ) from None
            return False
        return res if return_result else True

    async def mark_topic_creation_uncertain(self, user_id, error="", *, op_id=None):
        """Persist ambiguous create_forum_topic outcome without deleting valid mappings.

        When op_id is supplied, the update is fenced on topic_creation_op_id so a late error
        update never corrupts a topic assignment that actually committed on PostgreSQL.
        """
        clean_err = sanitize_error(error, 300)

        def fn(cur):
            if op_id is not None:
                cur.execute(
                    f"""UPDATE {U}
                        SET topic_creation_uncertain=TRUE,
                            topic_creation_uncertain_at=NOW(),
                            topic_creation_error=%s
                        WHERE user_id=%s
                          AND topic_creation_op_id=%s
                        RETURNING user_id""",
                    (clean_err, user_id, str(op_id)),
                )
            else:
                cur.execute(
                    f"""UPDATE {U}
                        SET topic_creation_uncertain=TRUE,
                            topic_creation_uncertain_at=NOW(),
                            topic_creation_error=%s
                        WHERE user_id=%s
                        RETURNING user_id""",
                    (clean_err, user_id),
                )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def clear_topic_creation_uncertain(
        self,
        user_id,
        actor_id,
        *,
        expected_op_id=None,
        require_unresolved_intent=False,
        return_result=False,
    ):
        """Authorized reconciliation clearing ambiguous topic creation and intent so recovery may proceed."""
        def fn(cur):
            cur.execute(
                f"""SELECT topic_creation_uncertain, topic_creation_op_id
                    FROM {U}
                    WHERE user_id=%s
                    FOR UPDATE""",
                (user_id,),
            )
            row = cur.fetchone()
            if not row:
                raise _RollbackResult({
                    "status": "not_found",
                    "reason": "customer_not_found",
                    "detail": "Customer not found.",
                })
            prev_op = row["topic_creation_op_id"]
            has_unresolved = bool(row["topic_creation_uncertain"] or prev_op is not None)
            if require_unresolved_intent and not has_unresolved:
                raise _RollbackResult({
                    "status": "no_unresolved_intent",
                    "reason": "no_unresolved_topic_intent",
                    "detail": "Customer has no unresolved topic creation intent.",
                })
            if expected_op_id is not None and prev_op != str(expected_op_id):
                raise _RollbackResult({
                    "status": "stale_op_id",
                    "reason": "stale_operation_id",
                    "detail": "Topic creation operation ID is stale or does not match the current pending intent.",
                })
            cur.execute(
                f"""UPDATE {U}
                    SET topic_creation_uncertain=FALSE,
                        topic_creation_uncertain_at=NULL,
                        topic_creation_error='',
                        topic_creation_op_id=NULL,
                        topic_creation_started_at=NULL
                    WHERE user_id=%s""",
                (user_id,),
            )
            detail = f"cleared uncertain topic creation op={prev_op}" if prev_op else "cleared uncertain topic creation"
            self._audit(cur, user_id, actor_id, "topic_reconciled_clear", detail)
            return {"status": "cleared", "cleared_op_id": prev_op}

        try:
            res = await self.call(fn)
        except _RollbackResult as abort:
            return abort.payload if return_result else False
        return res if return_result else True

    async def mark_topic(self, user_id, status):
        def fn(cur):
            cur.execute(f"UPDATE {U} SET topic_status=%s WHERE user_id=%s", (status, user_id))
        await self.call(fn)

    async def begin_profile_creation_intent(self, user_id, *, expected_topic_id, op_id=None):
        """Durably record topic-fenced profile creation intent BEFORE calling Telegram send_message()."""
        def fn(cur):
            cur.execute(
                f"""SELECT topic_id, profile_creation_uncertain, profile_creation_op_id
                    FROM {U}
                    WHERE user_id=%s
                    FOR UPDATE""",
                (user_id,),
            )
            row = cur.fetchone()
            if not row or row["topic_id"] is None or int(row["topic_id"]) != int(expected_topic_id):
                return {"status": "stale_topic", "op_id": None}
            if row["profile_creation_uncertain"] or row["profile_creation_op_id"] is not None:
                return {"status": "blocked_uncertain", "op_id": row["profile_creation_op_id"]}
            token = str(op_id or uuid.uuid4())
            in_progress_msg = sanitize_error(
                f"Profile creation in progress for topic {int(expected_topic_id)} (op={token})",
                300,
            )
            cur.execute(
                f"""UPDATE {U}
                    SET profile_creation_uncertain=TRUE,
                        profile_creation_uncertain_at=NOW(),
                        profile_creation_op_id=%s,
                        profile_creation_topic_id=%s,
                        profile_creation_started_at=NOW(),
                        profile_creation_error=%s
                    WHERE user_id=%s
                      AND topic_id=%s
                    RETURNING user_id""",
                (token, int(expected_topic_id), in_progress_msg, user_id, int(expected_topic_id)),
            )
            if not cur.fetchone():
                return {"status": "stale_topic", "op_id": None}
            return {"status": "created", "op_id": token}
        return await self.call(fn)

    async def abort_profile_creation_intent(self, user_id, op_id, *, expected_topic_id=None):
        """Clear a durable profile creation intent ONLY after a definitive API rejection."""
        if not op_id:
            return False

        def fn(cur):
            sql = (
                f"""UPDATE {U}
                    SET profile_creation_uncertain=FALSE,
                        profile_creation_uncertain_at=NULL,
                        profile_creation_op_id=NULL,
                        profile_creation_topic_id=NULL,
                        profile_creation_started_at=NULL,
                        profile_creation_error=''
                    WHERE user_id=%s
                      AND profile_creation_op_id=%s"""
            )
            params = [user_id, str(op_id)]
            if expected_topic_id is not None:
                sql += " AND topic_id=%s"
                params.append(int(expected_topic_id))
            sql += " RETURNING user_id"
            cur.execute(sql, tuple(params))
            return cur.fetchone() is not None
        return await self.call(fn)

    async def profile_id(
        self,
        user_id,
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
        """Transactionally validate ownership/fencing and persist a customer's profile message ID."""
        target_pid = int(message_id)
        if target_pid <= 0:
            raise ValueError("message_id must be a positive integer")
        uid_int = int(user_id)

        def fn(cur):
            cur.execute(
                "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                (_PROFILE_ASSIGN_LOCK_NS, str(target_pid)),
            )
            cur.execute(
                f"""SELECT user_id, topic_id, profile_message_id,
                           profile_creation_uncertain, profile_creation_op_id,
                           profile_creation_topic_id
                    FROM {U}
                    WHERE user_id=%s OR profile_message_id=%s
                    ORDER BY user_id
                    FOR UPDATE""",
                (uid_int, target_pid),
            )
            rows = cur.fetchall()
            row = next((r for r in rows if int(r["user_id"]) == uid_int), None)
            if not row:
                raise _RollbackResult({
                    "status": "not_found",
                    "reason": "customer_not_found",
                    "detail": "Customer not found.",
                })

            conflicting_owner = next(
                (
                    r for r in rows
                    if int(r["user_id"]) != uid_int
                    and r["profile_message_id"] is not None
                    and int(r["profile_message_id"]) == target_pid
                ),
                None,
            )
            if conflicting_owner is not None:
                raise _RollbackResult({
                    "status": "conflict",
                    "reason": "profile_message_owned_by_another_customer",
                    "message_id": target_pid,
                    "detail": f"Message {target_pid} is already assigned as another customer's profile.",
                })

            if expected_topic_id is not None:
                exp_tid = int(expected_topic_id)
                if row["topic_id"] is None or int(row["topic_id"]) != exp_tid:
                    raise _RollbackResult({
                        "status": "stale_topic",
                        "reason": "stale_topic_mapping",
                        "detail": "Customer topic mapping changed before profile update could apply.",
                    })
                cur.execute(
                    f"SELECT user_id FROM {T} WHERE topic_id=%s FOR UPDATE",
                    (exp_tid,),
                )
                topic_row = cur.fetchone()
                if topic_row is not None and int(topic_row["user_id"]) != uid_int:
                    raise _RollbackResult({
                        "status": "conflict",
                        "reason": "topic_owned_by_another_customer",
                        "detail": "Forum topic mapping conflicts with another customer.",
                    })

            prev_op = row["profile_creation_op_id"]
            has_unresolved = bool(row["profile_creation_uncertain"] or prev_op is not None)
            if require_unresolved_intent:
                if not has_unresolved:
                    raise _RollbackResult({
                        "status": "no_unresolved_intent",
                        "reason": "no_unresolved_profile_intent",
                        "detail": "Customer has no unresolved profile creation intent.",
                    })
                if (
                    expected_topic_id is not None
                    and row["profile_creation_topic_id"] is not None
                    and int(row["profile_creation_topic_id"]) != int(expected_topic_id)
                ):
                    raise _RollbackResult({
                        "status": "stale_topic",
                        "reason": "stale_topic_mapping",
                        "detail": "Pending profile creation intent belongs to a different topic.",
                    })
            if expected_op_id is not None and prev_op != str(expected_op_id):
                raise _RollbackResult({
                    "status": "stale_op_id",
                    "reason": "stale_operation_id",
                    "detail": "Profile creation operation ID is stale or does not match the pending intent.",
                })

            set_clauses = [
                "profile_message_id=%s",
                "profile_content_hash=%s",
                "profile_creation_uncertain=FALSE",
                "profile_creation_uncertain_at=NULL",
                "profile_creation_error=''",
                "profile_creation_op_id=NULL",
                "profile_creation_topic_id=NULL",
                "profile_creation_started_at=NULL",
            ]
            params = [target_pid, content_hash]
            if pin_pending is not None:
                if pin_pending:
                    set_clauses.append("profile_pin_pending=TRUE")
                    set_clauses.append("profile_pinned_message_id=NULL")
                else:
                    set_clauses.append("profile_pin_pending=FALSE")
                    set_clauses.append("profile_pinned_message_id=%s")
                    params.append(target_pid)

            params.append(uid_int)
            cur.execute(
                f"UPDATE {U} SET {', '.join(set_clauses)} WHERE user_id=%s",
                tuple(params),
            )
            if actor_id is not None and audit_action:
                detail = (
                    f"profile_message_id={target_pid} cleared_op={prev_op}"
                    if prev_op
                    else f"profile_message_id={target_pid}"
                )
                self._audit(cur, uid_int, actor_id, audit_action, detail)
            return {
                "status": "assigned",
                "profile_message_id": target_pid,
                "cleared_op_id": prev_op,
            }

        try:
            res = await self.call(fn)
        except _RollbackResult as abort:
            payload = abort.payload
            if return_result:
                return payload
            if payload.get("status") == "conflict":
                raise ProfileOwnershipConflictError(
                    payload["detail"],
                    message_id=target_pid,
                    reason=payload.get("reason", "profile_message_owned_by_another_customer"),
                ) from None
            return False
        return res if return_result else True

    async def mark_profile_pinned(self, user_id, message_id, *, expected_topic_id=None):
        """Confirm that the current profile message has been pinned, fenced on topic and message ID."""
        def fn(cur):
            where_clauses = ["user_id=%s", "profile_message_id=%s"]
            params = [int(message_id), user_id, int(message_id)]
            if expected_topic_id is not None:
                where_clauses.append("topic_id=%s")
                params.append(int(expected_topic_id))
            sql = (
                f"""UPDATE {U}
                    SET profile_pin_pending=FALSE,
                        profile_pinned_message_id=%s
                    WHERE {' AND '.join(where_clauses)}
                    RETURNING user_id"""
            )
            cur.execute(sql, tuple(params))
            return cur.fetchone() is not None
        return await self.call(fn)

    async def update_profile_cache(
        self,
        user_id,
        *,
        content_hash=None,
        title_cached=None,
        expected_topic_id=None,
    ):
        """Conditionally update cached profile digest/title only while topic mapping matches."""
        def fn(cur):
            clauses = []
            params = []
            if content_hash is not None:
                clauses.append("profile_content_hash=%s")
                params.append(content_hash)
            if title_cached is not None:
                clauses.append("topic_title_cached=%s")
                params.append(title_cached)
            if not clauses:
                return True
            sql = f"UPDATE {U} SET {', '.join(clauses)} WHERE user_id=%s"
            params.append(user_id)
            if expected_topic_id is not None:
                sql += " AND topic_id=%s"
                params.append(int(expected_topic_id))
            sql += " RETURNING user_id"
            cur.execute(sql, tuple(params))
            return cur.fetchone() is not None
        return await self.call(fn)

    async def mark_profile_creation_uncertain(
        self,
        user_id,
        *,
        expected_topic_id=None,
        error="",
        op_id=None,
    ):
        """Persist ambiguous profile creation outcome without overwriting valid profile_message_id.

        When op_id is supplied, the update is fenced on profile_creation_op_id so a late error
        update never corrupts a profile_id write that actually committed on PostgreSQL.
        """
        clean_err = sanitize_error(error, 300)

        def fn(cur):
            set_clauses = [
                "profile_creation_uncertain=TRUE",
                "profile_creation_uncertain_at=NOW()",
                "profile_creation_error=%s",
            ]
            params = [clean_err]
            if expected_topic_id is not None:
                set_clauses.append("profile_creation_topic_id=COALESCE(profile_creation_topic_id, %s)")
                params.append(int(expected_topic_id))

            where_clauses = ["user_id=%s"]
            params.append(user_id)
            if expected_topic_id is not None:
                where_clauses.append("topic_id=%s")
                params.append(int(expected_topic_id))
            if op_id is not None:
                where_clauses.append("profile_creation_op_id=%s")
                params.append(str(op_id))

            sql = (
                f"UPDATE {U} SET {', '.join(set_clauses)} "
                f"WHERE {' AND '.join(where_clauses)} RETURNING user_id"
            )
            cur.execute(sql, tuple(params))
            return cur.fetchone() is not None
        return await self.call(fn)

    async def clear_profile_creation_uncertain(
        self,
        user_id,
        actor_id,
        *,
        expected_topic_id=None,
        expected_op_id=None,
        require_unresolved_intent=False,
        return_result=False,
    ):
        """Authorized reconciliation clearing ambiguous profile creation state and intent."""
        def fn(cur):
            cur.execute(
                f"""SELECT topic_id, profile_creation_uncertain, profile_creation_op_id,
                           profile_creation_topic_id
                    FROM {U}
                    WHERE user_id=%s
                    FOR UPDATE""",
                (user_id,),
            )
            row = cur.fetchone()
            if not row:
                raise _RollbackResult({
                    "status": "not_found",
                    "reason": "customer_not_found",
                    "detail": "Customer not found.",
                })
            if expected_topic_id is not None and (
                row["topic_id"] is None or int(row["topic_id"]) != int(expected_topic_id)
            ):
                raise _RollbackResult({
                    "status": "stale_topic",
                    "reason": "stale_topic_mapping",
                    "detail": "Customer topic mapping changed before reconciliation could apply.",
                })
            prev_op = row["profile_creation_op_id"]
            has_unresolved = bool(row["profile_creation_uncertain"] or prev_op is not None)
            if require_unresolved_intent and not has_unresolved:
                raise _RollbackResult({
                    "status": "no_unresolved_intent",
                    "reason": "no_unresolved_profile_intent",
                    "detail": "Customer has no unresolved profile creation intent.",
                })
            if expected_op_id is not None and prev_op != str(expected_op_id):
                raise _RollbackResult({
                    "status": "stale_op_id",
                    "reason": "stale_operation_id",
                    "detail": "Profile creation operation ID is stale or does not match the pending intent.",
                })
            cur.execute(
                f"""UPDATE {U}
                    SET profile_creation_uncertain=FALSE,
                        profile_creation_uncertain_at=NULL,
                        profile_creation_error='',
                        profile_creation_op_id=NULL,
                        profile_creation_topic_id=NULL,
                        profile_creation_started_at=NULL
                    WHERE user_id=%s""",
                (user_id,),
            )
            detail = f"cleared uncertain profile creation op={prev_op}" if prev_op else "cleared uncertain profile creation"
            self._audit(cur, user_id, actor_id, "profile_reconciled_clear", detail)
            return {"status": "cleared", "cleared_op_id": prev_op}

        try:
            res = await self.call(fn)
        except _RollbackResult as abort:
            return abort.payload if return_result else False
        return res if return_result else True

    async def uncertain_creations(self, limit=20):
        def fn(cur):
            cur.execute(
                f"""SELECT user_id, name, topic_id,
                           topic_creation_uncertain, topic_creation_op_id, topic_creation_error,
                           profile_creation_uncertain, profile_creation_op_id,
                           profile_creation_topic_id, profile_creation_error
                    FROM {U}
                    WHERE topic_creation_uncertain = TRUE
                       OR topic_creation_op_id IS NOT NULL
                       OR profile_creation_uncertain = TRUE
                       OR profile_creation_op_id IS NOT NULL
                    ORDER BY GREATEST(
                        COALESCE(topic_creation_uncertain_at, topic_creation_started_at, 'epoch'::timestamptz),
                        COALESCE(profile_creation_uncertain_at, profile_creation_started_at, 'epoch'::timestamptz)
                    ) DESC
                    LIMIT %s""",
                (int(limit),),
            )
            return [dict(r) for r in cur.fetchall()]
        return await self.call(fn)

    async def profile_parts(self, user_id):
        def fn(cur):
            cur.execute(f"SELECT game,account_username FROM {A} WHERE user_id=%s ORDER BY game", (user_id,))
            accounts = cur.fetchall()
            cur.execute(f"SELECT label,label_display FROM {L} WHERE user_id=%s ORDER BY label", (user_id,))
            labels = cur.fetchall()
            cur.execute(f"SELECT body,author_id,created_at FROM {N} WHERE user_id=%s ORDER BY id DESC LIMIT 3", (user_id,))
            notes = cur.fetchall()
            cur.execute(f"SELECT COUNT(*) AS count, COALESCE(SUM(amount),0) AS amount FROM {D} WHERE user_id=%s", (user_id,))
            deposits = cur.fetchone()
            return accounts, labels, notes, deposits
        return await self.call(fn)

    async def profile_queue_enqueue(self, user_id):
        """Coalesce pending profile refresh requests per customer and advance generation."""
        def fn(cur):
            cur.execute(f"SELECT 1 FROM {U} WHERE user_id=%s", (user_id,))
            if not cur.fetchone():
                return False
            cur.execute(
                f"""INSERT INTO {P}(user_id, requested_at, next_attempt, attempts, last_error, generation)
                    VALUES (%s, NOW(), NOW(), 0, '', 1)
                    ON CONFLICT(user_id) DO UPDATE SET
                        requested_at=NOW(),
                        next_attempt=LEAST({P}.next_attempt, NOW()),
                        attempts=0,
                        last_error='',
                        generation={P}.generation + 1
                    RETURNING generation""",
                (user_id,),
            )
            row = cur.fetchone()
            return int(row["generation"]) if row else True
        return await self.call(fn)

    async def profile_queue_claim(self):
        """Claim one due profile refresh entry with its current generation token."""
        def fn(cur):
            cur.execute(
                f"""SELECT p.user_id, p.attempts, p.generation, u.topic_id
                    FROM {P} p JOIN {U} u ON u.user_id = p.user_id
                    WHERE p.next_attempt <= NOW()
                    ORDER BY p.next_attempt ASC, p.requested_at ASC
                    LIMIT 1
                    FOR UPDATE OF p SKIP LOCKED"""
            )
            row = cur.fetchone()
            if not row:
                return None
            cur.execute(
                f"""UPDATE {P}
                    SET attempts = attempts + 1,
                        next_attempt = NOW() + INTERVAL '2 minutes'
                    WHERE user_id = %s
                      AND generation = %s
                    RETURNING user_id, attempts, generation""",
                (row["user_id"], int(row["generation"])),
            )
            updated = cur.fetchone()
            if not updated:
                return None
            claimed = dict(updated)
            claimed["generation"] = int(claimed["generation"])
            claimed["topic_id"] = row["topic_id"]
            return claimed
        return await self.call(fn)

    async def profile_queue_done(self, user_id, generation=None):
        """Delete completed profile refresh entry ONLY if no newer generation arrived."""
        def fn(cur):
            if generation is not None:
                cur.execute(
                    f"""DELETE FROM {P}
                        WHERE user_id = %s
                          AND generation = %s
                        RETURNING user_id""",
                    (user_id, int(generation)),
                )
            else:
                cur.execute(
                    f"DELETE FROM {P} WHERE user_id = %s RETURNING user_id",
                    (user_id,),
                )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def profile_queue_retry(self, user_id, retry_seconds, error="", generation=None):
        """Postpone retry ONLY if no newer generation arrived during the attempt."""
        def fn(cur):
            if generation is not None:
                cur.execute(
                    f"""UPDATE {P}
                        SET next_attempt = NOW() + (%s * INTERVAL '1 second'),
                            last_error = %s
                        WHERE user_id = %s
                          AND generation = %s
                        RETURNING user_id""",
                    (max(1, int(retry_seconds)), sanitize_error(error, 250), user_id, int(generation)),
                )
            else:
                cur.execute(
                    f"""UPDATE {P}
                        SET next_attempt = NOW() + (%s * INTERVAL '1 second'),
                            last_error = %s
                        WHERE user_id = %s
                        RETURNING user_id""",
                    (max(1, int(retry_seconds)), sanitize_error(error, 250), user_id),
                )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def set_account(
        self,
        uid,
        game,
        account,
        actor,
        *,
        password_encrypted=None,
        clear_password=False,
        source_chat=None,
        source_message=None,
    ):
        """Save game account username and optional encrypted credential. Never stores new plaintext."""
        def fn(cur):
            cur.execute(f"SELECT user_id FROM {U} WHERE user_id=%s FOR UPDATE", (uid,))
            if not cur.fetchone():
                raise ValueError("Customer record does not exist")
            if source_chat is not None and source_message is not None:
                cur.execute(
                    f"""INSERT INTO {C}(source_chat_id, source_message_id, user_id)
                        VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING source_message_id""",
                    (source_chat, source_message, uid),
                )
                if not cur.fetchone():
                    return None  # This staff message has already been captured.

            cur.execute(
                f"""SELECT DISTINCT user_id FROM {A}
                    WHERE LOWER(account_username)=LOWER(%s) AND LOWER(game)=LOWER(%s)
                      AND user_id<>%s LIMIT 10""",
                (account, game, uid),
            )
            duplicates = [int(x["user_id"]) for x in cur.fetchall()]
            cur.execute(
                f"""SELECT id, account_username, account_password, account_password_encrypted
                    FROM {A}
                    WHERE user_id=%s AND LOWER(game)=LOWER(%s)
                    ORDER BY updated_at DESC, id DESC LIMIT 1 FOR UPDATE""",
                (uid, game),
            )
            current = cur.fetchone()
            if current:
                same_username = current["account_username"].casefold() == account.casefold()
                if clear_password:
                    next_plain = None
                    next_enc = None
                elif password_encrypted is not None:
                    # Replace with newly encrypted value and clear legacy plaintext for this account.
                    next_plain = None
                    next_enc = password_encrypted
                elif same_username:
                    # Preserve existing encrypted or unmigrated legacy credential without destroying it.
                    next_plain = current["account_password"]
                    next_enc = current["account_password_encrypted"]
                else:
                    next_plain = None
                    next_enc = None
                cur.execute(
                    f"""UPDATE {A}
                        SET game=%s,
                            account_username=%s,
                            account_password=%s,
                            account_password_encrypted=%s,
                            changed_by=%s,
                            updated_at=NOW()
                        WHERE id=%s""",
                    (game, account, next_plain, next_enc, actor, current["id"]),
                )
            else:
                cur.execute(
                    f"""INSERT INTO {A}(
                            user_id, game, account_username, account_password,
                            account_password_encrypted, changed_by
                        )
                        VALUES(%s, %s, %s, NULL, %s, %s)""",
                    (uid, game, account, password_encrypted, actor),
                )
            cur.execute(f"UPDATE {U} SET game=%s WHERE user_id=%s", (game, uid))
            self._audit(
                cur,
                uid,
                actor,
                "auto_account" if source_message is not None else "set_account",
                f"{game}: {account}",
            )
            return duplicates
        return await self.call(fn)

    async def account_details(self, uid):
        """Return account metadata without exposing plaintext or decrypted secrets."""
        def fn(cur):
            cur.execute(
                f"""SELECT game,
                           account_username,
                           updated_at,
                           (account_password_encrypted IS NOT NULL) AS has_encrypted_secret,
                           (account_password IS NOT NULL) AS has_legacy_plaintext
                    FROM {A}
                    WHERE user_id=%s
                    ORDER BY game""",
                (uid,),
            )
            return [dict(r) for r in cur.fetchall()]
        return await self.call(fn)

    async def account_secret_for_recovery(self, uid, game, actor_id):
        """Audited fetch of encrypted/legacy secret metadata for authorized private recovery only."""
        def fn(cur):
            cur.execute(
                f"""SELECT id, game, account_username, account_password, account_password_encrypted, updated_at
                    FROM {A}
                    WHERE user_id=%s AND LOWER(game)=LOWER(%s)
                    ORDER BY updated_at DESC, id DESC LIMIT 1""",
                (uid, game),
            )
            row = cur.fetchone()
            if not row:
                return None
            self._audit(cur, uid, actor_id, "credential_recovery", f"{row['game']}: {row['account_username']}")
            return dict(row)
        return await self.call(fn)

    async def reset_account_secret(self, uid, game, actor_id):
        """Clear stored credential secret for a game account while preserving the username."""
        def fn(cur):
            cur.execute(
                f"""UPDATE {A}
                    SET account_password=NULL,
                        account_password_encrypted=NULL,
                        changed_by=%s,
                        updated_at=NOW()
                    WHERE user_id=%s AND LOWER(game)=LOWER(%s)
                    RETURNING game, account_username""",
                (actor_id, uid, game),
            )
            row = cur.fetchone()
            if not row:
                return None
            self._audit(cur, uid, actor_id, "credential_reset", f"{row['game']}: {row['account_username']}")
            return dict(row)
        return await self.call(fn)

    async def legacy_plaintext_accounts_batch(self, *, limit=100, unencrypted_only=True, after_id=0):
        def fn(cur):
            if unencrypted_only:
                cur.execute(
                    f"""SELECT id, user_id, game, account_username, account_password, account_password_encrypted
                        FROM {A}
                        WHERE account_password IS NOT NULL
                          AND account_password_encrypted IS NULL
                        ORDER BY id ASC
                        LIMIT %s""",
                    (int(limit),),
                )
            else:
                cur.execute(
                    f"""SELECT id, user_id, game, account_username, account_password, account_password_encrypted
                        FROM {A}
                        WHERE account_password IS NOT NULL
                          AND id > %s
                        ORDER BY id ASC
                        LIMIT %s""",
                    (int(after_id), int(limit)),
                )
            return [dict(r) for r in cur.fetchall()]
        return await self.call(fn)

    async def store_encrypted_account_batch(self, updates):
        if not updates:
            return 0

        def fn(cur):
            count = 0
            for row_id, ciphertext in updates:
                cur.execute(
                    f"""UPDATE {A}
                        SET account_password_encrypted=%s,
                            password_migrated_at=NOW()
                        WHERE id=%s AND account_password_encrypted IS NULL""",
                    (ciphertext, int(row_id)),
                )
                count += cur.rowcount
            return count
        return await self.call(fn)

    async def clear_verified_plaintext_accounts(self, row_ids, *, actor_id):
        if not row_ids:
            return 0

        def fn(cur):
            cur.execute(
                f"""UPDATE {A}
                    SET account_password=NULL
                    WHERE id = ANY(%s)
                      AND account_password IS NOT NULL
                      AND account_password_encrypted IS NOT NULL""",
                ([int(i) for i in row_ids],),
            )
            cleared = cur.rowcount
            if cleared > 0:
                self._audit(
                    cur,
                    None,
                    int(actor_id),
                    "legacy_plaintext_cleared",
                    f"cleared_rows={cleared}",
                )
            return cleared
        return await self.call(fn)

    async def count_legacy_plaintext_accounts(self):
        def fn(cur):
            cur.execute(f"SELECT COUNT(*) AS c FROM {A} WHERE account_password IS NOT NULL")
            row = cur.fetchone()
            return int(row["c"]) if row else 0
        return await self.call(fn)

    async def delete_account(self, uid, game, actor):
        def fn(cur):
            cur.execute(f"DELETE FROM {A} WHERE user_id=%s AND LOWER(game)=LOWER(%s) RETURNING id", (uid, game))
            deleted = bool(cur.fetchone())
            if deleted:
                self._audit(cur, uid, actor, "delete_account", game)
            return deleted
        return await self.call(fn)

    async def find_account(self, account):
        def fn(cur):
            cur.execute(
                f"""SELECT a.game,a.account_username,u.user_id,u.name,u.topic_id
                    FROM {A} a JOIN {U} u ON u.user_id=a.user_id
                    WHERE LOWER(a.account_username)=LOWER(%s) LIMIT 20""",
                (account,),
            )
            return cur.fetchall()
        return await self.call(fn)

    async def set_label(self, uid, label, actor, remove=False, display=None):
        """Label key is lower/casefolded, display retains user's custom capitalization."""
        from crm import label_display as format_label
        shown = format_label(label, display)

        def fn(cur):
            if remove:
                cur.execute(f"DELETE FROM {L} WHERE user_id=%s AND LOWER(label)=LOWER(%s)", (uid, label))
            else:
                cur.execute(
                    f"""INSERT INTO {L}(user_id,label,label_display,changed_by)
                        VALUES(%s,%s,%s,%s) ON CONFLICT(user_id,label) DO UPDATE
                        SET label_display=EXCLUDED.label_display,
                            changed_by=EXCLUDED.changed_by, updated_at=NOW()""",
                    (uid, label, shown, actor),
                )
            if not remove:
                primary = label
                primary_display = shown
            else:
                cur.execute(
                    f"""SELECT label,label_display FROM {L} WHERE user_id=%s
                        ORDER BY updated_at DESC,label LIMIT 1""",
                    (uid,),
                )
                row = cur.fetchone()
                primary = row["label"] if row else "new"
                primary_display = format_label(row["label"], row["label_display"]) if row else None
            cur.execute(
                f"UPDATE {U} SET primary_label=%s,primary_label_display=%s WHERE user_id=%s",
                (primary, primary_display, uid),
            )
            self._audit(cur, uid, actor, "remove_label" if remove else "add_label", label)
            return primary
        return await self.call(fn)

    def _audit(self, cur, uid, actor, action, detail=""):
        cur.execute(
            f"INSERT INTO {H}(user_id,actor_id,action,detail) VALUES(%s,%s,%s,%s)",
            (uid, actor, action, str(detail or "")[:400]),
        )

    async def note(self, uid, body, author):
        def fn(cur):
            cur.execute(f"INSERT INTO {N}(user_id,body,author_id) VALUES(%s,%s,%s)", (uid, body, author))
            self._audit(cur, uid, author, "note_added", "(note content not duplicated in audit)")
        await self.call(fn)

    async def workflow(self, uid, status, actor):
        def fn(cur):
            cur.execute(f"UPDATE {U} SET workflow_status=%s WHERE user_id=%s", (status, uid))
            self._audit(cur, uid, actor, "workflow", status)
        await self.call(fn)

    async def assign(self, uid, staff_id, actor):
        def fn(cur):
            cur.execute(f"UPDATE {U} SET assigned_staff=%s WHERE user_id=%s", (staff_id, uid))
            self._audit(cur, uid, actor, "assign_staff", str(staff_id or "none"))
        await self.call(fn)

    async def deposit(self, uid, amount, reference, actor):
        def fn(cur):
            cur.execute(
                f"INSERT INTO {D}(user_id,amount,reference,entered_by) VALUES(%s,%s,%s,%s)",
                (uid, amount, reference, actor),
            )
            cur.execute(
                f"""INSERT INTO {L}(user_id,label,label_display,changed_by)
                    VALUES(%s,'depositor','💰 Depositor',%s)
                    ON CONFLICT(user_id,label) DO UPDATE SET changed_by=EXCLUDED.changed_by,updated_at=NOW()""",
                (uid, actor),
            )
            cur.execute(
                f"""UPDATE {U} SET primary_label='depositor',
                    primary_label_display='💰 Depositor'
                    WHERE user_id=%s AND (primary_label IS NULL OR primary_label='new')""",
                (uid,),
            )
            self._audit(cur, uid, actor, "record_deposit", f"Amount {amount}, reference {reference}")
        await self.call(fn)

    async def history(self, uid):
        def fn(cur):
            cur.execute(
                f"SELECT actor_id,action,detail,created_at FROM {H} WHERE user_id=%s ORDER BY id DESC LIMIT 15",
                (uid,),
            )
            return cur.fetchall()
        return await self.call(fn)

    async def delete_user(self, uid):
        def fn(cur):
            # Explicitly remove from legacy unprefixed topics first so deletion succeeds
            # even if a pre-CRM production topics table lacks ON DELETE CASCADE.
            cur.execute(f"DELETE FROM {T} WHERE user_id=%s", (uid,))
            cur.execute(f"DELETE FROM {U} WHERE user_id=%s RETURNING topic_id", (uid,))
            return cur.fetchone()
        return await self.call(fn)

    async def set_blocked(self, uid, blocked, actor, reason=""):
        """Persist support access restriction with an audit entry."""
        def fn(cur):
            cur.execute(
                f"UPDATE {U} SET is_blocked=%s WHERE user_id=%s RETURNING user_id",
                (bool(blocked), uid),
            )
            if not cur.fetchone():
                return False
            self._audit(cur, uid, actor, "blocked" if blocked else "unblocked", reason or "")
            return True
        return await self.call(fn)

    async def opt_in(self, uid, enabled):
        """Persist explicit optional notification preference.

        On opt-out, atomically skip pending broadcasts AND processing broadcasts that have
        not yet entered the external sending phase (already transmitted Telegram requests
        in delivery_phase='sending' cannot necessarily be recalled).
        """
        def fn(cur):
            cur.execute(
                f"""UPDATE {U}
                    SET marketing_opt_in=%s,
                        marketing_opted_out=%s,
                        consent_updated_at=NOW()
                    WHERE user_id=%s""",
                (bool(enabled), not bool(enabled), uid),
            )
            if not enabled:
                cur.execute(
                    f"""UPDATE {O}
                        SET state=%s,
                            skip_reason='customer_opted_out',
                            finished_at=NOW(),
                            locked_until=NULL,
                            claim_token=NULL,
                            delivery_verified=FALSE,
                            delivery_phase=%s
                        WHERE user_id=%s
                          AND direction='broadcast'
                          AND (
                              state=%s
                              OR (
                                  state=%s
                                  AND COALESCE(delivery_phase, '') <> %s
                              )
                          )
                        RETURNING broadcast_id""",
                    (
                        STATE_SKIPPED,
                        PHASE_RECORDED,
                        uid,
                        STATE_PENDING,
                        STATE_PROCESSING,
                        PHASE_SENDING,
                    ),
                )
                affected = {
                    int(r["broadcast_id"])
                    for r in cur.fetchall()
                    if r.get("broadcast_id") is not None
                }
                for bid in affected:
                    self._reconcile_broadcast_cur(cur, bid)
        await self.call(fn)

    async def outbox_enqueue(
        self,
        uid,
        direction,
        source_chat=None,
        source_message=None,
        body=None,
        key=None,
        broadcast_id=None,
    ):
        if direction not in ALL_DIRECTIONS:
            raise ValueError(f"Invalid delivery direction: {direction}")
        if key is None:
            key = f"{direction}:{source_chat}:{source_message}"

        def fn(cur):
            cur.execute(
                f"""INSERT INTO {O}(
                        user_id, direction, source_chat_id, source_message_id,
                        body, idempotency_key, broadcast_id
                    )
                    VALUES(%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING id""",
                (uid, direction, source_chat, source_message, body, key, broadcast_id),
            )
            row = cur.fetchone()
            return int(row["id"]) if row else None
        return await self.call(fn)

    def _reap_expired_sending_jobs_cur(self, cur, directions):
        cur.execute(
            f"""UPDATE {O}
                SET state = %s,
                    locked_until = NULL,
                    finished_at = NOW(),
                    delivery_phase = %s,
                    delivery_verified = FALSE,
                    last_error = CASE
                        WHEN last_error = '' THEN 'Lease expired after external send initiated; delivery outcome uncertain'
                        ELSE last_error
                    END
                WHERE direction = ANY(%s)
                  AND state = %s
                  AND locked_until < NOW()
                  AND delivery_phase = %s
                RETURNING id, user_id, direction, broadcast_id""",
            (STATE_UNCERTAIN, PHASE_UNCERTAIN, list(directions), STATE_PROCESSING, PHASE_SENDING),
        )
        reaped = [dict(r) for r in cur.fetchall()]
        broadcast_ids = {int(r["broadcast_id"]) for r in reaped if r.get("broadcast_id") is not None}
        for bid in broadcast_ids:
            self._reconcile_broadcast_cur(cur, bid)
        return reaped

    async def reap_expired_sending_jobs(self, directions=None):
        allowed = set(ALL_DIRECTIONS)
        dirs = tuple(directions or ALL_DIRECTIONS)
        if not dirs or not set(dirs).issubset(allowed):
            raise ValueError("Invalid delivery direction")

        def fn(cur):
            return self._reap_expired_sending_jobs_cur(cur, dirs)
        return await self.call(fn)

    async def outbox_claim(self, directions=None, *, lease_seconds=None):
        """Claim one due outbox job for permitted directions with per-customer ordering and UUID fencing."""
        allowed = set(ALL_DIRECTIONS)
        dirs = tuple(directions or ALL_DIRECTIONS)
        if not dirs:
            raise ValueError("No delivery directions supplied")
        if not set(dirs).issubset(allowed):
            raise ValueError("Invalid delivery direction")
        lease = max(30, int(lease_seconds or self.lease_seconds))

        def fn(cur):
            # Never auto-reclaim jobs whose lease expired after an external send started.
            self._reap_expired_sending_jobs_cur(cur, dirs)

            # Enforce strict per-customer FIFO ordering within the requested lane:
            # skip customers who already have an earlier pending/processing job in this lane.
            cur.execute(
                f"""SELECT o.*
                    FROM {O} o
                    WHERE o.direction = ANY(%s)
                      AND (
                          (o.state = %s AND o.next_attempt <= NOW())
                          OR (
                              o.state = %s
                              AND o.locked_until < NOW()
                              AND COALESCE(o.delivery_phase, '') <> %s
                          )
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM {O} earlier
                          WHERE earlier.user_id = o.user_id
                            AND earlier.direction = ANY(%s)
                            AND earlier.state IN (%s, %s)
                            AND (
                                earlier.id < o.id
                                OR (
                                    earlier.id <> o.id
                                    AND earlier.state = %s
                                    AND earlier.locked_until >= NOW()
                                )
                            )
                      )
                    ORDER BY o.id ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED""",
                (
                    list(dirs),
                    STATE_PENDING,
                    STATE_PROCESSING,
                    PHASE_SENDING,
                    list(dirs),
                    STATE_PENDING,
                    STATE_PROCESSING,
                    STATE_PROCESSING,
                ),
            )
            row = cur.fetchone()
            if not row:
                return None

            token = str(uuid.uuid4())
            cur.execute(
                f"""UPDATE {O}
                    SET state = %s,
                        claim_token = %s::uuid,
                        delivery_phase = %s,
                        first_attempt_at = COALESCE(first_attempt_at, NOW()),
                        locked_until = NOW() + (%s * INTERVAL '1 second'),
                        attempts = attempts + 1
                    WHERE id = %s
                    RETURNING *""",
                (STATE_PROCESSING, token, PHASE_CLAIMED, lease, row["id"]),
            )
            claimed = dict(cur.fetchone())
            claimed["claim_token"] = str(claimed["claim_token"])
            if claimed.get("broadcast_id") is not None:
                cur.execute(
                    f"UPDATE {B} SET state = %s WHERE id = %s AND state = %s",
                    (BROADCAST_PROCESSING, int(claimed["broadcast_id"]), BROADCAST_QUEUED),
                )
            return claimed
        return await self.call(fn)

    async def outbox_authorize_and_mark_sending(self, job_id, claim_token, *, lease_seconds=None):
        """Transactionally re-verify claim ownership and live customer eligibility immediately before send.

        If eligibility no longer holds (blocked, opted out, missing consent, unreachable, deleted),
        atomically records state='skipped' and reconciles any parent broadcast in the same transaction.
        Otherwise transitions delivery_phase='sending' and refreshes the lease.
        """
        lease = max(30, int(lease_seconds or self.lease_seconds))

        def fn(cur):
            # Acquire row locks in canonical order ({U} -> {O} -> {B}) to prevent
            # AB-BA deadlocks with concurrent /optout or /block transactions.
            cur.execute(
                f"SELECT user_id FROM {O} WHERE id = %s",
                (int(job_id),),
            )
            lookup = cur.fetchone()
            if not lookup:
                return {"status": "claim_lost", "skip_reason": None, "already_recorded": False}

            cur.execute(
                f"""SELECT user_id, is_blocked, bot_blocked, marketing_opt_in, marketing_opted_out
                    FROM {U}
                    WHERE user_id = %s
                    FOR UPDATE""",
                (int(lookup["user_id"]),),
            )
            customer = cur.fetchone()

            cur.execute(
                f"""SELECT id, user_id, direction, state, claim_token, broadcast_id
                    FROM {O}
                    WHERE id = %s
                    FOR UPDATE""",
                (int(job_id),),
            )
            job = cur.fetchone()
            if (
                not job
                or job["state"] != STATE_PROCESSING
                or job["claim_token"] is None
                or str(job["claim_token"]) != str(claim_token)
            ):
                return {"status": "claim_lost", "skip_reason": None, "already_recorded": False}

            skip_reason = None
            if not customer:
                skip_reason = "customer_not_found"
            elif customer.get("is_blocked"):
                skip_reason = "customer_blocked"
            elif job["direction"] == "broadcast":
                if customer.get("marketing_opted_out"):
                    skip_reason = "customer_opted_out"
                elif customer.get("bot_blocked"):
                    skip_reason = "telegram_unreachable"
                elif not customer.get("marketing_opt_in"):
                    skip_reason = "consent_not_confirmed"

            if skip_reason is not None:
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            delivery_verified = FALSE,
                            skip_reason = %s,
                            last_error = ''
                        WHERE id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_id""",
                    (
                        STATE_SKIPPED,
                        PHASE_RECORDED,
                        skip_reason,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                updated = cur.fetchone()
                if not updated:
                    return {"status": "claim_lost", "skip_reason": None, "already_recorded": False}
                if updated.get("broadcast_id") is not None:
                    self._reconcile_broadcast_cur(cur, int(updated["broadcast_id"]))
                return {"status": "skipped", "skip_reason": skip_reason, "already_recorded": True}

            cur.execute(
                f"""UPDATE {O}
                    SET delivery_phase = %s,
                        locked_until = NOW() + (%s * INTERVAL '1 second')
                    WHERE id = %s
                      AND state = %s
                      AND claim_token = %s::uuid
                    RETURNING id""",
                (PHASE_SENDING, lease, int(job_id), STATE_PROCESSING, str(claim_token)),
            )
            if cur.fetchone() is None:
                return {"status": "claim_lost", "skip_reason": None, "already_recorded": False}
            return {"status": "authorized", "skip_reason": None, "already_recorded": False}

        return await self.call(fn)

    async def outbox_mark_sending(self, job_id, claim_token, *, lease_seconds=None):
        """Boolean compatibility wrapper around transactional pre-send authorization."""
        res = await self.outbox_authorize_and_mark_sending(
            job_id,
            claim_token,
            lease_seconds=lease_seconds,
        )
        return res["status"] == "authorized"

    async def outbox_reset_phase(self, job_id, claim_token, phase=PHASE_CLAIMED):
        """Reset pre-send phase when Telegram definitively rejects before delivery (e.g. topic missing)."""
        def fn(cur):
            cur.execute(
                f"""UPDATE {O}
                    SET delivery_phase = %s
                    WHERE id = %s
                      AND state = %s
                      AND claim_token = %s::uuid
                    RETURNING id""",
                (phase, int(job_id), STATE_PROCESSING, str(claim_token)),
            )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def outbox_renew_lease(self, job_id, claim_token, *, lease_seconds=None):
        """Extend an active claim lease when a long-running operation approaches lease expiry."""
        lease = max(30, int(lease_seconds or self.lease_seconds))

        def fn(cur):
            cur.execute(
                f"""UPDATE {O}
                    SET locked_until = NOW() + (%s * INTERVAL '1 second')
                    WHERE id = %s
                      AND state = %s
                      AND claim_token = %s::uuid
                    RETURNING id""",
                (lease, int(job_id), STATE_PROCESSING, str(claim_token)),
            )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def outbox_result(
        self,
        job_id,
        claim_token,
        outcome,
        *,
        error="",
        retry_seconds=0,
        skip_reason=None,
        telegram_message_id=None,
    ):
        """Record a claim-fenced delivery outcome. Returns False if claim ownership was lost."""
        if isinstance(outcome, DeliveryOutcome):
            outcome = outcome.value
        clean_error = sanitize_error(error, 300) if error else ""

        def fn(cur):
            if outcome == STATE_SENT:
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            delivered_at = NOW(),
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            delivery_verified = TRUE,
                            telegram_message_id = %s,
                            skip_reason = NULL,
                            last_error = ''
                        WHERE id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING direction, broadcast_id""",
                    (
                        STATE_SENT,
                        PHASE_RECORDED,
                        telegram_message_id,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                row = cur.fetchone()
                if not row:
                    return False
                if row["direction"] == "broadcast":
                    cur.execute(
                        f"INSERT INTO {M}(broadcast_job_id) VALUES(%s) ON CONFLICT DO NOTHING",
                        (int(job_id),),
                    )
                if row.get("broadcast_id") is not None:
                    self._reconcile_broadcast_cur(cur, int(row["broadcast_id"]))
                return True

            if outcome == STATE_SKIPPED:
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            delivery_verified = FALSE,
                            skip_reason = %s,
                            last_error = ''
                        WHERE id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_id""",
                    (
                        STATE_SKIPPED,
                        PHASE_RECORDED,
                        (skip_reason or "skipped")[:100],
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                row = cur.fetchone()
                if not row:
                    return False
                if row.get("broadcast_id") is not None:
                    self._reconcile_broadcast_cur(cur, int(row["broadcast_id"]))
                return True

            if outcome == "retry":
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            locked_until = NULL,
                            claim_token = NULL,
                            delivery_phase = NULL,
                            next_attempt = NOW() + (%s * INTERVAL '1 second'),
                            last_error = %s
                        WHERE id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING id""",
                    (
                        STATE_PENDING,
                        max(1, int(retry_seconds or 1)),
                        clean_error,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                return cur.fetchone() is not None

            if outcome == STATE_UNCERTAIN:
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            delivery_verified = FALSE,
                            last_error = %s
                        WHERE id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_id""",
                    (
                        STATE_UNCERTAIN,
                        PHASE_UNCERTAIN,
                        clean_error or "External send outcome uncertain",
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                row = cur.fetchone()
                if not row:
                    return False
                if row.get("broadcast_id") is not None:
                    self._reconcile_broadcast_cur(cur, int(row["broadcast_id"]))
                return True

            if outcome == STATE_DEAD:
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            delivery_verified = FALSE,
                            last_error = %s
                        WHERE id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_id""",
                    (
                        STATE_DEAD,
                        PHASE_RECORDED,
                        clean_error,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                row = cur.fetchone()
                if not row:
                    return False
                if row.get("broadcast_id") is not None:
                    self._reconcile_broadcast_cur(cur, int(row["broadcast_id"]))
                return True

            raise ValueError(f"Unsupported outbox outcome: {outcome}")

        return await self.call(fn)

    async def mark_bot_blocked(self, uid, blocked=True):
        def fn(cur):
            cur.execute(
                f"""UPDATE {U}
                    SET bot_blocked=%s,
                        bot_blocked_at=CASE WHEN %s THEN NOW() ELSE NULL END
                    WHERE user_id=%s""",
                (bool(blocked), bool(blocked), uid),
            )
        await self.call(fn)

    def _reap_expired_sending_mirrors_cur(self, cur):
        cur.execute(
            f"""UPDATE {M}
                SET state = %s,
                    locked_until = NULL,
                    finished_at = NOW(),
                    delivery_phase = %s,
                    last_error = CASE
                        WHEN last_error = '' THEN 'Mirror lease expired after send initiated; outcome uncertain'
                        ELSE last_error
                    END
                WHERE state = %s
                  AND locked_until < NOW()
                  AND delivery_phase = %s
                RETURNING broadcast_job_id AS id""",
            (STATE_UNCERTAIN, PHASE_UNCERTAIN, STATE_PROCESSING, PHASE_SENDING),
        )
        return [dict(r) for r in cur.fetchall()]

    async def reap_expired_sending_mirrors(self):
        def fn(cur):
            return self._reap_expired_sending_mirrors_cur(cur)
        return await self.call(fn)

    async def outbox_claim_mirror(self, *, lease_seconds=None):
        """Claim one due staff-topic mirror job with UUID fencing; never locks customer rows."""
        lease = max(30, int(lease_seconds or self.lease_seconds))

        def fn(cur):
            self._reap_expired_sending_mirrors_cur(cur)
            cur.execute(
                f"""SELECT m.broadcast_job_id AS id,
                           m.attempts,
                           o.user_id,
                           o.body,
                           o.broadcast_id,
                           u.user_id AS existing_user_id,
                           u.topic_id,
                           u.topic_status,
                           u.is_blocked
                    FROM {M} m
                    JOIN {O} o ON o.id = m.broadcast_job_id
                    LEFT JOIN {U} u ON u.user_id = o.user_id
                    WHERE (m.state = %s AND m.next_attempt <= NOW())
                       OR (
                           m.state = %s
                           AND m.locked_until < NOW()
                           AND COALESCE(m.delivery_phase, '') <> %s
                       )
                    ORDER BY m.broadcast_job_id ASC
                    LIMIT 1
                    FOR UPDATE OF m SKIP LOCKED""",
                (STATE_PENDING, STATE_PROCESSING, PHASE_SENDING),
            )
            row = cur.fetchone()
            if not row:
                return None
            token = str(uuid.uuid4())
            cur.execute(
                f"""UPDATE {M}
                    SET state = %s,
                        claim_token = %s::uuid,
                        delivery_phase = %s,
                        attempts = attempts + 1,
                        locked_until = NOW() + (%s * INTERVAL '1 second')
                    WHERE broadcast_job_id = %s
                    RETURNING attempts, claim_token""",
                (STATE_PROCESSING, token, PHASE_CLAIMED, lease, row["id"]),
            )
            updated = cur.fetchone()
            claimed = dict(row)
            claimed["attempts"] = int(updated["attempts"])
            claimed["claim_token"] = str(updated["claim_token"])
            return claimed
        return await self.call(fn)

    async def outbox_mirror_mark_sending(self, job_id, claim_token, *, lease_seconds=None):
        lease = max(30, int(lease_seconds or self.lease_seconds))

        def fn(cur):
            cur.execute(
                f"""UPDATE {M}
                    SET delivery_phase = %s,
                        locked_until = NOW() + (%s * INTERVAL '1 second')
                    WHERE broadcast_job_id = %s
                      AND state = %s
                      AND claim_token = %s::uuid
                    RETURNING broadcast_job_id""",
                (PHASE_SENDING, lease, int(job_id), STATE_PROCESSING, str(claim_token)),
            )
            return cur.fetchone() is not None
        return await self.call(fn)

    async def outbox_mirror_result(
        self,
        job_id,
        claim_token,
        outcome,
        *,
        error="",
        retry_seconds=0,
        skip_reason=None,
        telegram_message_id=None,
    ):
        """Record a claim-fenced staff mirror outcome. Returns False if claim was lost."""
        if isinstance(outcome, DeliveryOutcome):
            outcome = outcome.value
        clean_error = sanitize_error(error, 300) if error else ""

        def fn(cur):
            if outcome == STATE_SENT:
                cur.execute(
                    f"""UPDATE {M}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            telegram_message_id = %s,
                            skip_reason = NULL,
                            last_error = ''
                        WHERE broadcast_job_id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_job_id""",
                    (
                        STATE_SENT,
                        PHASE_RECORDED,
                        telegram_message_id,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                return cur.fetchone() is not None

            if outcome == STATE_SKIPPED:
                cur.execute(
                    f"""UPDATE {M}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            skip_reason = %s,
                            last_error = %s
                        WHERE broadcast_job_id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_job_id""",
                    (
                        STATE_SKIPPED,
                        PHASE_RECORDED,
                        (skip_reason or "skipped")[:100],
                        clean_error,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                return cur.fetchone() is not None

            if outcome == "retry":
                cur.execute(
                    f"""UPDATE {M}
                        SET state = %s,
                            locked_until = NULL,
                            claim_token = NULL,
                            delivery_phase = NULL,
                            next_attempt = NOW() + (%s * INTERVAL '1 second'),
                            last_error = %s
                        WHERE broadcast_job_id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_job_id""",
                    (
                        STATE_PENDING,
                        max(1, int(retry_seconds or 1)),
                        clean_error,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                return cur.fetchone() is not None

            if outcome == STATE_UNCERTAIN:
                cur.execute(
                    f"""UPDATE {M}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            last_error = %s
                        WHERE broadcast_job_id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_job_id""",
                    (
                        STATE_UNCERTAIN,
                        PHASE_UNCERTAIN,
                        clean_error or "Staff mirror send outcome uncertain",
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                return cur.fetchone() is not None

            if outcome == STATE_DEAD:
                cur.execute(
                    f"""UPDATE {M}
                        SET state = %s,
                            finished_at = NOW(),
                            locked_until = NULL,
                            delivery_phase = %s,
                            last_error = %s
                        WHERE broadcast_job_id = %s
                          AND state = %s
                          AND claim_token = %s::uuid
                        RETURNING broadcast_job_id""",
                    (
                        STATE_DEAD,
                        PHASE_RECORDED,
                        clean_error,
                        int(job_id),
                        STATE_PROCESSING,
                        str(claim_token),
                    ),
                )
                return cur.fetchone() is not None

            raise ValueError(f"Unsupported mirror outcome: {outcome}")

        return await self.call(fn)

    async def uncertain_support_jobs(self, limit=20, *, include_failed=False):
        states = [STATE_UNCERTAIN, STATE_DEAD] if include_failed else [STATE_UNCERTAIN]

        def fn(cur):
            cur.execute(
                f"""SELECT id, user_id, direction, state, attempts, last_error, created_at, finished_at
                    FROM {O}
                    WHERE direction = ANY(%s)
                      AND state = ANY(%s)
                    ORDER BY id DESC
                    LIMIT %s""",
                (list(SUPPORT_DIRECTIONS), states, int(limit)),
            )
            return [dict(r) for r in cur.fetchall()]
        return await self.call(fn)

    async def resolve_uncertain_support_job(self, job_id, action, actor_id):
        """Controlled review path for unresolved/failed support messages; never resends broadcasts."""
        if action not in ("retry", "dismiss"):
            raise ValueError("Action must be 'retry' or 'dismiss'")

        def fn(cur):
            cur.execute(f"SELECT * FROM {O} WHERE id = %s FOR UPDATE", (int(job_id),))
            row = cur.fetchone()
            if not row:
                return {"status": "not_found"}
            if row["direction"] not in SUPPORT_DIRECTIONS:
                return {"status": "broadcast_forbidden"}
            if row["state"] not in (STATE_UNCERTAIN, STATE_DEAD):
                return {"status": "not_uncertain", "state": row["state"]}

            if action == "retry":
                cur.execute(
                    f"""UPDATE {O}
                        SET state = %s,
                            attempts = 0,
                            next_attempt = NOW(),
                            locked_until = NULL,
                            claim_token = NULL,
                            delivery_phase = NULL,
                            finished_at = NULL,
                            last_error = 'Manual staff retry approved after unresolved outcome'
                        WHERE id = %s""",
                    (STATE_PENDING, int(job_id)),
                )
                self._audit(
                    cur,
                    int(row["user_id"]),
                    int(actor_id),
                    "uncertain_job_retry",
                    f"job_id={job_id} direction={row['direction']} prev_state={row['state']}",
                )
                return {"status": "retried", "job_id": int(job_id), "direction": row["direction"]}

            cur.execute(
                f"""UPDATE {O}
                    SET state = %s,
                        finished_at = COALESCE(finished_at, NOW()),
                        locked_until = NULL,
                        delivery_phase = %s,
                        last_error = 'Dismissed by authorized staff after unresolved outcome'
                    WHERE id = %s""",
                (STATE_DEAD, PHASE_RECORDED, int(job_id)),
            )
            self._audit(
                cur,
                int(row["user_id"]),
                int(actor_id),
                "uncertain_job_dismissed",
                f"job_id={job_id} direction={row['direction']} prev_state={row['state']}",
            )
            return {"status": "dismissed", "job_id": int(job_id), "direction": row["direction"]}
        return await self.call(fn)

    def _reconcile_broadcast_cur(self, cur, broadcast_id):
        """Derive and persist parent broadcast state transactionally from actual child jobs."""
        cur.execute(f"SELECT * FROM {B} WHERE id = %s FOR UPDATE", (int(broadcast_id),))
        parent = cur.fetchone()
        if not parent:
            return None
        if parent["state"] in (BROADCAST_DRAFT, BROADCAST_CANCELLED):
            return parent["state"]

        pattern = f"broadcast:{int(broadcast_id)}:%"
        cur.execute(
            f"""SELECT
                    COUNT(*) FILTER (WHERE state = %s) AS pending_c,
                    COUNT(*) FILTER (WHERE state = %s) AS processing_c,
                    COUNT(*) FILTER (WHERE state = %s) AS sent_c,
                    COUNT(*) FILTER (WHERE state = %s) AS skipped_c,
                    COUNT(*) FILTER (WHERE state = %s) AS dead_c,
                    COUNT(*) FILTER (WHERE state = %s) AS uncertain_c,
                    MAX(COALESCE(finished_at, delivered_at)) AS last_finished_at
                FROM {O}
                WHERE direction = 'broadcast'
                  AND (broadcast_id = %s OR (broadcast_id IS NULL AND idempotency_key LIKE %s))""",
            (
                STATE_PENDING,
                STATE_PROCESSING,
                STATE_SENT,
                STATE_SKIPPED,
                STATE_DEAD,
                STATE_UNCERTAIN,
                int(broadcast_id),
                pattern,
            ),
        )
        agg = cur.fetchone()
        pending_c = int(agg["pending_c"] or 0)
        processing_c = int(agg["processing_c"] or 0)
        sent_c = int(agg["sent_c"] or 0)
        skipped_c = int(agg["skipped_c"] or 0)
        dead_c = int(agg["dead_c"] or 0)
        uncertain_c = int(agg["uncertain_c"] or 0)

        if processing_c > 0 or (pending_c > 0 and (sent_c + skipped_c + dead_c + uncertain_c) > 0):
            new_state = BROADCAST_PROCESSING
            cur.execute(
                f"UPDATE {B} SET state = %s, completed_at = NULL WHERE id = %s",
                (new_state, int(broadcast_id)),
            )
            return new_state

        if pending_c > 0:
            new_state = BROADCAST_QUEUED
            cur.execute(
                f"UPDATE {B} SET state = %s, completed_at = NULL WHERE id = %s",
                (new_state, int(broadcast_id)),
            )
            return new_state

        # All child jobs are terminal (or zero-recipient batch).
        if uncertain_c > 0:
            new_state = BROADCAST_COMPLETED_WITH_UNCERTAIN
        elif dead_c > 0:
            new_state = BROADCAST_COMPLETED_WITH_ERRORS
        elif skipped_c > 0:
            new_state = BROADCAST_COMPLETED_WITH_SKIPS
        else:
            new_state = BROADCAST_COMPLETED

        completed_ts = parent.get("completed_at") or agg.get("last_finished_at") or parent.get("confirmed_at")
        if completed_ts is not None:
            cur.execute(
                f"UPDATE {B} SET state = %s, completed_at = COALESCE(completed_at, %s) WHERE id = %s",
                (new_state, completed_ts, int(broadcast_id)),
            )
        else:
            cur.execute(
                f"UPDATE {B} SET state = %s, completed_at = COALESCE(completed_at, NOW()) WHERE id = %s",
                (new_state, int(broadcast_id)),
            )
        return new_state

    async def reconcile_broadcast(self, broadcast_id):
        def fn(cur):
            return self._reconcile_broadcast_cur(cur, broadcast_id)
        return await self.call(fn)

    async def reconcile_open_broadcasts(self):
        """Reconcile any broadcasts still in queued/processing states."""
        def fn(cur):
            cur.execute(
                f"SELECT id FROM {B} WHERE state IN (%s, %s) ORDER BY id ASC",
                (BROADCAST_QUEUED, BROADCAST_PROCESSING),
            )
            ids = [int(r["id"]) for r in cur.fetchall()]
            transitions = {}
            for bid in ids:
                transitions[bid] = self._reconcile_broadcast_cur(cur, bid)
            return transitions
        return await self.call(fn)

    async def broadcast_report(self, bid=None):
        def fn(cur):
            if bid is None:
                cur.execute(f"SELECT * FROM {B} ORDER BY id DESC LIMIT 1")
            else:
                cur.execute(f"SELECT * FROM {B} WHERE id=%s", (int(bid),))
            record = cur.fetchone()
            if not record:
                return None

            parent_id = int(record["id"])
            if record["state"] in (BROADCAST_QUEUED, BROADCAST_PROCESSING):
                self._reconcile_broadcast_cur(cur, parent_id)
                cur.execute(f"SELECT * FROM {B} WHERE id=%s", (parent_id,))
                record = cur.fetchone()

            pattern = f"broadcast:{parent_id}:%"
            cur.execute(
                f"""SELECT
                        COUNT(*) FILTER (WHERE state = %s AND delivery_verified IS TRUE) AS api_confirmed,
                        COUNT(*) FILTER (WHERE state = %s AND delivery_verified IS NOT TRUE) AS legacy_sent,
                        COUNT(*) FILTER (WHERE state = %s) AS pending,
                        COUNT(*) FILTER (WHERE state = %s) AS processing,
                        COUNT(*) FILTER (WHERE state = %s) AS skipped,
                        COUNT(*) FILTER (WHERE state = %s) AS dead,
                        COUNT(*) FILTER (WHERE state = %s) AS uncertain
                    FROM {O}
                    WHERE direction = 'broadcast'
                      AND (broadcast_id = %s OR (broadcast_id IS NULL AND idempotency_key LIKE %s))""",
                (
                    STATE_SENT,
                    STATE_SENT,
                    STATE_PENDING,
                    STATE_PROCESSING,
                    STATE_SKIPPED,
                    STATE_DEAD,
                    STATE_UNCERTAIN,
                    parent_id,
                    pattern,
                ),
            )
            d_row = cur.fetchone()
            api_confirmed = int(d_row["api_confirmed"] or 0)
            legacy_sent = int(d_row["legacy_sent"] or 0)
            delivery = {
                "api_confirmed": api_confirmed,
                "legacy_sent": legacy_sent,
                "sent": api_confirmed + legacy_sent,
                "pending": int(d_row["pending"] or 0),
                "processing": int(d_row["processing"] or 0),
                "skipped": int(d_row["skipped"] or 0),
                "dead": int(d_row["dead"] or 0),
                "uncertain": int(d_row["uncertain"] or 0),
            }

            cur.execute(
                f"""SELECT COALESCE(skip_reason, 'unspecified') AS reason, COUNT(*) AS c
                    FROM {O}
                    WHERE direction = 'broadcast'
                      AND (broadcast_id = %s OR (broadcast_id IS NULL AND idempotency_key LIKE %s))
                      AND state = %s
                    GROUP BY COALESCE(skip_reason, 'unspecified')
                    ORDER BY c DESC""",
                (parent_id, pattern, STATE_SKIPPED),
            )
            skip_reasons = {r["reason"]: int(r["c"]) for r in cur.fetchall()}

            cur.execute(
                f"""SELECT m.state, COUNT(*) AS c
                    FROM {M} m JOIN {O} o ON o.id = m.broadcast_job_id
                    WHERE o.direction = 'broadcast'
                      AND (o.broadcast_id = %s OR (o.broadcast_id IS NULL AND o.idempotency_key LIKE %s))
                    GROUP BY m.state""",
                (parent_id, pattern),
            )
            mirrors = {r["state"]: int(r["c"]) for r in cur.fetchall()}

            cur.execute(
                f"""SELECT COALESCE(m.skip_reason, 'unspecified') AS reason, COUNT(*) AS c
                    FROM {M} m JOIN {O} o ON o.id = m.broadcast_job_id
                    WHERE o.direction = 'broadcast'
                      AND (o.broadcast_id = %s OR (o.broadcast_id IS NULL AND o.idempotency_key LIKE %s))
                      AND m.state = %s
                    GROUP BY COALESCE(m.skip_reason, 'unspecified')
                    ORDER BY c DESC""",
                (parent_id, pattern, STATE_SKIPPED),
            )
            mirror_skip_reasons = {r["reason"]: int(r["c"]) for r in cur.fetchall()}

            cur.execute(
                f"""SELECT user_id, state, last_error
                    FROM {O}
                    WHERE direction = 'broadcast'
                      AND (broadcast_id = %s OR (broadcast_id IS NULL AND idempotency_key LIKE %s))
                      AND state IN (%s, %s)
                    ORDER BY id ASC LIMIT 5""",
                (parent_id, pattern, STATE_DEAD, STATE_UNCERTAIN),
            )
            errors = [dict(r) for r in cur.fetchall()]

            surviving = (
                delivery["sent"]
                + delivery["pending"]
                + delivery["processing"]
                + delivery["skipped"]
                + delivery["dead"]
                + delivery["uncertain"]
            )
            queued_count_source = record.get("queued_count_source")
            if record.get("queued_count") is not None:
                originally_queued = int(record["queued_count"])
                if not queued_count_source:
                    queued_count_source = COUNT_SOURCE_RECONSTRUCTED
            else:
                originally_queued = surviving
                queued_count_source = (
                    COUNT_SOURCE_ORIGINAL
                    if record["state"] in (BROADCAST_DRAFT, BROADCAST_CANCELLED)
                    else COUNT_SOURCE_RECONSTRUCTED
                )
            discrepancy = (
                originally_queued - surviving
                if queued_count_source == COUNT_SOURCE_ORIGINAL
                else 0
            )
            mirror_total = sum(mirrors.values())

            return {
                "id": parent_id,
                "status": record["state"],
                "label": record.get("label"),
                "originally_queued": originally_queued,
                "queued_count_source": queued_count_source,
                "surviving_jobs": surviving,
                "discrepancy": discrepancy,
                "delivery": delivery,
                "skip_reasons": skip_reasons,
                "mirror": mirrors,
                "mirror_total": mirror_total,
                "mirror_skip_reasons": mirror_skip_reasons,
                "errors": errors,
                "created_at": record.get("created_at"),
                "confirmed_at": record.get("confirmed_at"),
                "completed_at": record.get("completed_at"),
            }
        return await self.call(fn)

    async def broadcast_check(self, uid, bid=None):
        def fn(cur):
            cur.execute(
                f"""SELECT user_id, name, topic_id, is_blocked, bot_blocked,
                           marketing_opt_in, marketing_opted_out
                    FROM {U} WHERE user_id=%s""",
                (int(uid),),
            )
            recipient = cur.fetchone()
            if not recipient:
                return None
            if bid is None:
                cur.execute(
                    f"""SELECT o.id, o.broadcast_id, o.state, o.delivery_verified,
                               o.attempts, o.skip_reason, o.last_error,
                               o.delivered_at, o.finished_at, o.telegram_message_id,
                               m.state AS mirror_state,
                               m.skip_reason AS mirror_skip_reason,
                               m.last_error AS mirror_error
                        FROM {O} o LEFT JOIN {M} m ON m.broadcast_job_id = o.id
                        WHERE o.user_id = %s AND o.direction = 'broadcast'
                        ORDER BY o.id DESC LIMIT 1""",
                    (int(uid),),
                )
            else:
                cur.execute(
                    f"""SELECT o.id, o.broadcast_id, o.state, o.delivery_verified,
                               o.attempts, o.skip_reason, o.last_error,
                               o.delivered_at, o.finished_at, o.telegram_message_id,
                               m.state AS mirror_state,
                               m.skip_reason AS mirror_skip_reason,
                               m.last_error AS mirror_error
                        FROM {O} o LEFT JOIN {M} m ON m.broadcast_job_id = o.id
                        WHERE o.user_id = %s
                          AND o.direction = 'broadcast'
                          AND (o.broadcast_id = %s OR o.idempotency_key = %s)
                        ORDER BY o.id DESC LIMIT 1""",
                    (int(uid), int(bid), f"broadcast:{int(bid)}:{int(uid)}"),
                )
            delivery = cur.fetchone()
            return {"user": dict(recipient), "delivery": dict(delivery) if delivery else None}
        return await self.call(fn)

    async def outbox_counts(self):
        def fn(cur):
            cur.execute(f"SELECT state,COUNT(*) AS c FROM {O} GROUP BY state")
            return {x["state"]: int(x["c"]) for x in cur.fetchall()}
        return await self.call(fn)

    async def queue_health_metrics(self):
        """Return aggregated support/notification/mirror queue depths and 24h transport latencies."""
        def fn(cur):
            cur.execute(
                f"""SELECT
                        COUNT(*) FILTER (WHERE direction = 'customer' AND state = 'pending') AS customer_pending,
                        COUNT(*) FILTER (WHERE direction = 'customer' AND state = 'processing') AS customer_processing,
                        COUNT(*) FILTER (WHERE direction = 'customer' AND state = 'dead') AS customer_dead,
                        COUNT(*) FILTER (WHERE direction = 'customer' AND state = 'uncertain') AS customer_uncertain,
                        EXTRACT(EPOCH FROM (NOW() - MIN(created_at) FILTER (WHERE direction = 'customer' AND state = 'pending'))) AS customer_oldest_pending_s,

                        COUNT(*) FILTER (WHERE direction IN ('staff', 'shortcut') AND state = 'pending') AS staff_pending,
                        COUNT(*) FILTER (WHERE direction IN ('staff', 'shortcut') AND state = 'processing') AS staff_processing,
                        COUNT(*) FILTER (WHERE direction IN ('staff', 'shortcut') AND state = 'dead') AS staff_dead,
                        COUNT(*) FILTER (WHERE direction IN ('staff', 'shortcut') AND state = 'uncertain') AS staff_uncertain,
                        EXTRACT(EPOCH FROM (NOW() - MIN(created_at) FILTER (WHERE direction IN ('staff', 'shortcut') AND state = 'pending'))) AS staff_oldest_pending_s,

                        COUNT(*) FILTER (WHERE direction = 'broadcast' AND state = 'pending') AS notif_pending,
                        COUNT(*) FILTER (WHERE direction = 'broadcast' AND state = 'processing') AS notif_processing,
                        COUNT(*) FILTER (WHERE direction = 'broadcast' AND state = 'dead') AS notif_dead,
                        COUNT(*) FILTER (WHERE direction = 'broadcast' AND state = 'uncertain') AS notif_uncertain
                    FROM {O}"""
            )
            q = cur.fetchone()

            cur.execute(
                f"""SELECT
                        COUNT(*) FILTER (WHERE state = 'pending') AS pending,
                        COUNT(*) FILTER (WHERE state = 'processing') AS processing,
                        COUNT(*) FILTER (WHERE state = 'dead') AS dead,
                        COUNT(*) FILTER (WHERE state = 'skipped') AS skipped,
                        COUNT(*) FILTER (WHERE state = 'uncertain') AS uncertain
                    FROM {M}"""
            )
            m = cur.fetchone()

            cur.execute(f"SELECT COUNT(*) AS c FROM {P}")
            p = cur.fetchone()

            cur.execute(
                f"""SELECT
                        COUNT(*) FILTER (
                            WHERE topic_creation_uncertain = TRUE OR topic_creation_op_id IS NOT NULL
                        ) AS uncertain_topics,
                        COUNT(*) FILTER (
                            WHERE profile_creation_uncertain = TRUE OR profile_creation_op_id IS NOT NULL
                        ) AS uncertain_profiles
                    FROM {U}"""
            )
            uc = cur.fetchone()

            # Telegram transport delivery latency (distinct from human staff response time).
            cur.execute(
                f"""SELECT
                        direction,
                        COUNT(*) AS delivered_jobs,
                        COUNT(*) FILTER (WHERE delivery_verified IS TRUE) AS verified_jobs,
                        COUNT(*) FILTER (WHERE delivery_verified IS NOT TRUE) AS legacy_jobs,
                        PERCENTILE_CONT(0.5) WITHIN GROUP (
                            ORDER BY EXTRACT(EPOCH FROM (delivered_at - created_at))
                        ) FILTER (WHERE delivery_verified IS TRUE) AS median_seconds,
                        PERCENTILE_CONT(0.95) WITHIN GROUP (
                            ORDER BY EXTRACT(EPOCH FROM (delivered_at - created_at))
                        ) FILTER (WHERE delivery_verified IS TRUE) AS p95_seconds,
                        MAX(EXTRACT(EPOCH FROM (delivered_at - created_at)))
                            FILTER (WHERE delivery_verified IS TRUE) AS max_seconds,
                        PERCENTILE_CONT(0.5) WITHIN GROUP (
                            ORDER BY EXTRACT(EPOCH FROM (first_attempt_at - created_at))
                        ) FILTER (WHERE delivery_verified IS TRUE AND first_attempt_at IS NOT NULL) AS median_queue_wait_seconds
                    FROM {O}
                    WHERE direction IN ('customer', 'staff', 'shortcut')
                      AND state = 'sent'
                      AND delivered_at IS NOT NULL
                      AND created_at >= NOW() - INTERVAL '24 hours'
                    GROUP BY direction"""
            )
            latency_rows = [dict(r) for r in cur.fetchall()]

            return {
                "customer_support": {
                    "pending": int(q["customer_pending"] or 0),
                    "processing": int(q["customer_processing"] or 0),
                    "failed": int(q["customer_dead"] or 0),
                    "uncertain": int(q["customer_uncertain"] or 0),
                    "oldest_pending_seconds": float(q["customer_oldest_pending_s"])
                    if q["customer_oldest_pending_s"] is not None else None,
                },
                "staff_reply": {
                    "pending": int(q["staff_pending"] or 0),
                    "processing": int(q["staff_processing"] or 0),
                    "failed": int(q["staff_dead"] or 0),
                    "uncertain": int(q["staff_uncertain"] or 0),
                    "oldest_pending_seconds": float(q["staff_oldest_pending_s"])
                    if q["staff_oldest_pending_s"] is not None else None,
                },
                "notification": {
                    "pending": int(q["notif_pending"] or 0),
                    "processing": int(q["notif_processing"] or 0),
                    "failed": int(q["notif_dead"] or 0),
                    "uncertain": int(q["notif_uncertain"] or 0),
                },
                "mirror": {
                    "pending": int(m["pending"] or 0),
                    "processing": int(m["processing"] or 0),
                    "failed": int(m["dead"] or 0),
                    "skipped": int(m["skipped"] or 0),
                    "uncertain": int(m["uncertain"] or 0),
                },
                "profile_queue": int(p["c"] or 0),
                "uncertain_topic_creations": int(uc["uncertain_topics"] or 0),
                "uncertain_profile_creations": int(uc["uncertain_profiles"] or 0),
                "transport_latency_24h": latency_rows,
            }
        return await self.call(fn)

    async def stats(self):
        def fn(cur):
            cur.execute(
                f"SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE created_at>=NOW()-INTERVAL '1 day') AS today, "
                f"COUNT(*) FILTER (WHERE topic_status='open' AND topic_id IS NOT NULL) AS open FROM {U}"
            )
            main = cur.fetchone()
            cur.execute(f"SELECT game, COUNT(*) c FROM {U} WHERE game IS NOT NULL GROUP BY game ORDER BY c DESC LIMIT 10")
            games = cur.fetchall()
            cur.execute(f"SELECT primary_label,COUNT(*) c FROM {U} GROUP BY primary_label")
            labels = cur.fetchall()
            return main, games, labels
        return await self.call(fn)

    async def shortcuts(self):
        def fn(cur):
            cur.execute(f"SELECT shortcut_key,body FROM {Q} ORDER BY shortcut_key")
            return cur.fetchall()
        return await self.call(fn)

    async def shortcut_get(self, key):
        def fn(cur):
            cur.execute(f"SELECT body FROM {Q} WHERE shortcut_key=%s", (key,))
            row = cur.fetchone()
            return row["body"] if row else None
        return await self.call(fn)

    async def shortcut_set(self, key, body, actor):
        def fn(cur):
            cur.execute(
                f"""INSERT INTO {Q}(shortcut_key,body,changed_by) VALUES(%s,%s,%s)
                    ON CONFLICT(shortcut_key) DO UPDATE SET body=EXCLUDED.body,
                    changed_by=EXCLUDED.changed_by,updated_at=NOW()""",
                (key, body, actor),
            )
        await self.call(fn)

    async def shortcut_delete(self, key):
        def fn(cur):
            cur.execute(f"DELETE FROM {Q} WHERE shortcut_key=%s RETURNING shortcut_key", (key,))
            return bool(cur.fetchone())
        return await self.call(fn)

    async def broadcast_draft(self, author, body, label, *, request_key=None, ttl_seconds=900):
        """Create an expiring broadcast draft with idempotent request_key deduplication.

        Requires affirmative marketing consent (marketing_opt_in = TRUE) and excludes
        opted-out, staff-blocked, and Telegram-unreachable customers.
        """
        ttl = max(60, int(ttl_seconds or 900))

        def fn(cur):
            if request_key:
                cur.execute(
                    f"""INSERT INTO {B}(author_id, body, label, request_key, expires_at)
                        VALUES (%s, %s, %s, %s, NOW() + (%s * INTERVAL '1 second'))
                        ON CONFLICT (request_key) WHERE request_key IS NOT NULL DO NOTHING
                        RETURNING id, expires_at""",
                    (author, body, label, request_key, ttl),
                )
                inserted = cur.fetchone()
                if not inserted:
                    cur.execute(f"SELECT id, state FROM {B} WHERE request_key = %s", (request_key,))
                    existing = cur.fetchone()
                    return {
                        "id": int(existing["id"]) if existing else None,
                        "eligible_count": 0,
                        "duplicate": True,
                        "state": existing["state"] if existing else "unknown",
                    }
                draft_id = int(inserted["id"])
                expires_at = inserted["expires_at"]
            else:
                cur.execute(
                    f"""INSERT INTO {B}(author_id, body, label, expires_at)
                        VALUES (%s, %s, %s, NOW() + (%s * INTERVAL '1 second'))
                        RETURNING id, expires_at""",
                    (author, body, label, ttl),
                )
                inserted = cur.fetchone()
                draft_id = int(inserted["id"])
                expires_at = inserted["expires_at"]

            if label:
                cur.execute(
                    f"""SELECT COUNT(*) AS c FROM {U}
                        WHERE marketing_opt_in = TRUE
                          AND NOT is_blocked
                          AND NOT bot_blocked
                          AND NOT marketing_opted_out
                          AND EXISTS(SELECT 1 FROM {L} WHERE user_id={U}.user_id AND LOWER(label)=LOWER(%s))""",
                    (label,),
                )
            else:
                cur.execute(
                    f"""SELECT COUNT(*) AS c FROM {U}
                        WHERE marketing_opt_in = TRUE
                          AND NOT is_blocked
                          AND NOT bot_blocked
                          AND NOT marketing_opted_out"""
                )
            eligible_count = int(cur.fetchone()["c"])
            return {
                "id": draft_id,
                "eligible_count": eligible_count,
                "duplicate": False,
                "state": BROADCAST_DRAFT,
                "expires_at": expires_at,
            }
        return await self.call(fn)

    async def broadcast_confirm(self, bid, author, confirm):
        """Confirm or cancel a broadcast draft bound to original author and expiry window."""
        def fn(cur):
            cur.execute(
                f"""SELECT *, (expires_at IS NOT NULL AND expires_at < NOW()) AS is_expired
                    FROM {B} WHERE id=%s FOR UPDATE""",
                (int(bid),),
            )
            row = cur.fetchone()
            if not row or int(row["author_id"]) != int(author) or row["state"] != BROADCAST_DRAFT:
                return None

            if not confirm:
                cur.execute(
                    f"UPDATE {B} SET state=%s, completed_at=NOW() WHERE id=%s",
                    (BROADCAST_CANCELLED, int(bid)),
                )
                return 0

            if row.get("is_expired"):
                cur.execute(
                    f"UPDATE {B} SET state=%s, completed_at=NOW() WHERE id=%s",
                    (BROADCAST_CANCELLED, int(bid)),
                )
                return None

            label = row["label"]
            if label:
                cur.execute(
                    f"""SELECT user_id, name FROM {U}
                        WHERE marketing_opt_in = TRUE
                          AND NOT is_blocked
                          AND NOT bot_blocked
                          AND NOT marketing_opted_out
                          AND EXISTS(SELECT 1 FROM {L} WHERE user_id={U}.user_id AND LOWER(label)=LOWER(%s))
                        ORDER BY last_seen ASC, topic_id ASC, user_id ASC""",
                    (label,),
                )
            else:
                cur.execute(
                    f"""SELECT user_id, name FROM {U}
                        WHERE marketing_opt_in = TRUE
                          AND NOT is_blocked
                          AND NOT bot_blocked
                          AND NOT marketing_opted_out
                        ORDER BY last_seen ASC, topic_id ASC, user_id ASC"""
                )
            customers = cur.fetchall()
            inserted_count = 0
            for user in customers:
                first = (user["name"] or "there").split(" ")[0]
                # Only the staff-written text, with first-name personalization.
                content = row["body"].replace("{name}", first)
                cur.execute(
                    f"""INSERT INTO {O}(user_id, direction, body, idempotency_key, broadcast_id)
                        VALUES(%s, 'broadcast', %s, %s, %s)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING id""",
                    (user["user_id"], content, f"broadcast:{int(bid)}:{user['user_id']}", int(bid)),
                )
                if cur.fetchone():
                    inserted_count += 1

            if inserted_count == 0:
                cur.execute(
                    f"""UPDATE {B}
                        SET state=%s,
                            confirmed_at=NOW(),
                            completed_at=NOW(),
                            queued_count=0,
                            queued_count_source=%s
                        WHERE id=%s""",
                    (BROADCAST_COMPLETED, COUNT_SOURCE_ORIGINAL, int(bid)),
                )
                return 0

            cur.execute(
                f"""UPDATE {B}
                    SET state=%s,
                        confirmed_at=NOW(),
                        queued_count=%s,
                        queued_count_source=%s
                    WHERE id=%s""",
                (BROADCAST_QUEUED, inserted_count, COUNT_SOURCE_ORIGINAL, int(bid)),
            )
            return inserted_count
        return await self.call(fn)

    async def old_customers(self, days):
        def fn(cur):
            cur.execute(
                f"SELECT user_id,topic_id FROM {U} WHERE last_seen<NOW()-(%s * INTERVAL '1 day') LIMIT 50",
                (days,),
            )
            return cur.fetchall()
        return await self.call(fn)
