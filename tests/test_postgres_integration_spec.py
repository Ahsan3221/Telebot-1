"""PostgreSQL integration test specifications for WishWheel transactions, locking,
claim fencing, additive migrations on legacy unprefixed tables, reconciliation,
and privacy cascades.

Safety guardrail:
- These tests NEVER read DATABASE_URL to avoid accidentally touching production.
- They execute ONLY when an explicit isolated TEST_DATABASE_URL is configured.
"""
import asyncio
import os
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest

from database import Database, A, B, C, D, H, L, M, N, O, P, PROFILE_QUEUE, Q, S, T, U
from delivery_types import (
    BROADCAST_COMPLETED,
    COUNT_SOURCE_ORIGINAL,
    NOTIFICATION_DIRECTIONS,
    ProfileOwnershipConflictError,
    STATE_SENT,
    STATE_SKIPPED,
    STATE_UNCERTAIN,
    SUPPORT_DIRECTIONS,
    TopicOwnershipConflictError,
)

TEST_DB_URL = os.getenv("TEST_DATABASE_URL", "").strip()

pytestmark = pytest.mark.skipif(
    not TEST_DB_URL,
    reason="Set isolated TEST_DATABASE_URL (never production DATABASE_URL) to run PostgreSQL integration specs.",
)


@pytest.fixture
def pg_db():
    db = Database(TEST_DB_URL, max_concurrency=4, lease_seconds=60)
    db.migrate()
    yield db
    db.close()


def _fake_user(uid, name="Test Customer", username="testuser"):
    return SimpleNamespace(id=uid, full_name=name, first_name=name.split()[0], username=username)


def test_pg_migrations_idempotent_repeatable_and_preserve_legacy_wishwheel_tables(pg_db):
    pg_db.migrate()
    pg_db.migrate()
    ping = asyncio.run(pg_db.ping())
    assert ping["ok"] is True

    expected_tables = (
        U, T, S, A, L, N, D, H, O, Q, B, C, M, PROFILE_QUEUE,
    )
    assert (U, T, S, O, B, M, P, PROFILE_QUEUE) == (
        "users",
        "topics",
        "staff",
        "wishwheel_outbox",
        "wishwheel_broadcasts",
        "wishwheel_broadcasts_mirrors",
        "wishwheel_profile_queue",
        "wishwheel_profile_queue",
    )

    def verify_tables(cur):
        missing = []
        for tbl in expected_tables:
            cur.execute("SELECT to_regclass(%s) AS reg", (tbl,))
            row = cur.fetchone()
            if not row or row["reg"] is None:
                missing.append(tbl)
        return missing

    assert asyncio.run(pg_db.call(verify_tables)) == []


def test_pg_lane_separation_per_customer_fifo_and_claim_fencing(pg_db):
    async def case():
        uid_support = 990001
        uid_bcast = 990002
        await pg_db.upsert_user(_fake_user(uid_support, "Support User"))
        await pg_db.upsert_user(_fake_user(uid_bcast, "Promo User"))
        await pg_db.opt_in(uid_bcast, True)

        j_bcast = await pg_db.outbox_enqueue(
            uid_bcast, "broadcast", body="Hello", key=f"pg-spec-bc:{uid_bcast}"
        )
        j_s1 = await pg_db.outbox_enqueue(
            uid_support, "customer", source_chat=uid_support, source_message=1, key=f"pg-spec-s1:{uid_support}"
        )
        j_s2 = await pg_db.outbox_enqueue(
            uid_support, "customer", source_chat=uid_support, source_message=2, key=f"pg-spec-s2:{uid_support}"
        )

        # Support lane must claim j_s1 first, never j_bcast, and must not allow j_s2
        # to leapfrog j_s1 while j_s1 is processing.
        c1 = await pg_db.outbox_claim(SUPPORT_DIRECTIONS)
        assert c1 is not None and c1["id"] == j_s1
        c_blocked = await pg_db.outbox_claim(SUPPORT_DIRECTIONS)
        assert c_blocked is None or c_blocked["id"] != j_s2

        # Wrong claim token cannot finalize j_s1.
        assert await pg_db.outbox_result(j_s1, "00000000-0000-0000-0000-000000000000", STATE_SENT, telegram_message_id=1) is False
        assert await pg_db.outbox_result(j_s1, c1["claim_token"], STATE_SENT, telegram_message_id=101) is True

        # Now j_s2 can be claimed.
        c2 = await pg_db.outbox_claim(SUPPORT_DIRECTIONS)
        assert c2 is not None and c2["id"] == j_s2
        assert await pg_db.outbox_result(j_s2, c2["claim_token"], STATE_SENT, telegram_message_id=102) is True

        # Notification lane claims only broadcast jobs.
        cb = await pg_db.outbox_claim(NOTIFICATION_DIRECTIONS)
        assert cb is not None and cb["id"] == j_bcast
        assert await pg_db.outbox_result(j_bcast, cb["claim_token"], STATE_SKIPPED, skip_reason="spec_cleanup") is True

        await pg_db.delete_user(uid_support)
        await pg_db.delete_user(uid_bcast)

    asyncio.run(case())


def test_pg_expired_sending_lease_becomes_uncertain_not_resent(pg_db):
    async def case():
        uid = 990003
        await pg_db.upsert_user(_fake_user(uid, "Uncertain User"))
        await pg_db.opt_in(uid, True)
        jid = await pg_db.outbox_enqueue(
            uid, "broadcast", body="Do not double-send", key=f"pg-spec-unc:{uid}"
        )
        claimed = await pg_db.outbox_claim(NOTIFICATION_DIRECTIONS)
        assert claimed["id"] == jid
        auth = await pg_db.outbox_authorize_and_mark_sending(jid, claimed["claim_token"])
        assert auth["status"] == "authorized"

        # Force lease expiration in SQL to simulate crash mid-send.
        def expire(cur):
            cur.execute(f"UPDATE {O} SET locked_until = NOW() - INTERVAL '5 minutes' WHERE id = %s", (jid,))
        await pg_db.call(expire)

        # Next claim MUST reap to uncertain and NOT hand job back out for resend.
        reclaimed = await pg_db.outbox_claim(NOTIFICATION_DIRECTIONS)
        assert reclaimed is None or reclaimed["id"] != jid

        def fetch_state(cur):
            cur.execute(f"SELECT state FROM {O} WHERE id = %s", (jid,))
            return cur.fetchone()["state"]
        assert await pg_db.call(fetch_state) == STATE_UNCERTAIN

        await pg_db.delete_user(uid)

    asyncio.run(case())


def test_pg_atomic_incoming_dedup_request_key_reconciliation_and_cascade(pg_db):
    async def case():
        uid = 990004
        user = _fake_user(uid, "Cascade User")
        r1 = await pg_db.register_and_enqueue_incoming(user, uid, 555)
        r2 = await pg_db.register_and_enqueue_incoming(user, uid, 555)
        assert r1["status"] == "enqueued" and r1["job_id"] is not None
        assert r2["status"] == "duplicate" and r2["job_id"] is None

        # Duplicate broadcast command request_key is deduplicated by partial unique index.
        d1 = await pg_db.broadcast_draft(
            1, "Line 1\nLine 2", "unassigned_spec_label", request_key="pg-spec-req-1"
        )
        d2 = await pg_db.broadcast_draft(
            1, "Line 1\nLine 2", "unassigned_spec_label", request_key="pg-spec-req-1"
        )
        assert d1["duplicate"] is False
        assert d2["duplicate"] is True and d2["id"] == d1["id"]

        # Zero-recipient confirmation reconciles immediately to completed with original_recorded provenance.
        zero_count = await pg_db.broadcast_confirm(d1["id"], 1, True)
        assert zero_count == 0
        rep = await pg_db.broadcast_report(d1["id"])
        assert rep["status"] == BROADCAST_COMPLETED
        assert rep["queued_count_source"] == COUNT_SOURCE_ORIGINAL

        # Privacy delete removes legacy topics row and cascades outbox/profile_queue/child rows.
        await pg_db.assign_topic(uid, 76543)
        await pg_db.profile_queue_enqueue(uid)
        await pg_db.delete_user(uid)
        assert await pg_db.user(uid) is None

        def remaining_rows(cur):
            cur.execute(f"SELECT COUNT(*) AS c FROM {O} WHERE user_id = %s", (uid,))
            outbox_c = int(cur.fetchone()["c"])
            cur.execute(f"SELECT COUNT(*) AS c FROM {T} WHERE user_id = %s", (uid,))
            topics_c = int(cur.fetchone()["c"])
            cur.execute(f"SELECT COUNT(*) AS c FROM {P} WHERE user_id = %s", (uid,))
            prof_c = int(cur.fetchone()["c"])
            return outbox_c, topics_c, prof_c

        assert await pg_db.call(remaining_rows) == (0, 0, 0)

    asyncio.run(case())


def test_pg_presend_eligibility_optout_processing_and_profile_generation_fencing(pg_db):
    async def case():
        uid = 990005
        await pg_db.upsert_user(_fake_user(uid, "Race User"))
        await pg_db.opt_in(uid, True)
        await pg_db.assign_topic(uid, 77001)

        # 1. Opt-out after claim (before entering sending phase) skips the processing job cleanly.
        j1 = await pg_db.outbox_enqueue(uid, "broadcast", body="Promo 1", key=f"pg-spec-race1:{uid}")
        c1 = await pg_db.outbox_claim(NOTIFICATION_DIRECTIONS)
        assert c1["id"] == j1
        await pg_db.opt_in(uid, False)
        auth1 = await pg_db.outbox_authorize_and_mark_sending(j1, c1["claim_token"])
        assert auth1["status"] == "claim_lost"

        def job_row(cur, jid):
            cur.execute(f"SELECT state, skip_reason FROM {O} WHERE id = %s", (jid,))
            return dict(cur.fetchone())

        r1 = await pg_db.call(job_row, j1)
        assert r1["state"] == STATE_SKIPPED
        assert r1["skip_reason"] == "customer_opted_out"

        # 2. Blocking after claim atomically skips inside outbox_authorize_and_mark_sending.
        await pg_db.opt_in(uid, True)
        j2 = await pg_db.outbox_enqueue(uid, "broadcast", body="Promo 2", key=f"pg-spec-race2:{uid}")
        c2 = await pg_db.outbox_claim(NOTIFICATION_DIRECTIONS)
        assert c2["id"] == j2
        await pg_db.set_blocked(uid, True, actor=1, reason="abuse")
        auth2 = await pg_db.outbox_authorize_and_mark_sending(j2, c2["claim_token"])
        assert auth2["status"] == "skipped"
        assert auth2["skip_reason"] == "customer_blocked"
        assert auth2["already_recorded"] is True

        # 3. Profile queue generation fencing preserves newer refresh requests.
        gen1 = await pg_db.profile_queue_enqueue(uid)
        claimed_p = await pg_db.profile_queue_claim()
        assert claimed_p["user_id"] == uid and claimed_p["generation"] == gen1
        gen2 = await pg_db.profile_queue_enqueue(uid)
        assert gen2 == gen1 + 1
        assert await pg_db.profile_queue_done(uid, generation=gen1) is False
        assert await pg_db.profile_queue_retry(uid, 60, "stale", generation=gen1) is False
        assert await pg_db.profile_queue_done(uid, generation=gen2) is True

        # 4. Stale expected_topic_id profile write is rejected after topic reassignment.
        await pg_db.assign_topic(uid, 77002)
        assert await pg_db.profile_id(uid, 12345, expected_topic_id=77001) is False
        assert await pg_db.profile_id(uid, 12346, expected_topic_id=77002) is True

        await pg_db.delete_user(uid)

    asyncio.run(case())


def test_pg_durable_creation_intents_and_independent_profile_pin_state(pg_db):
    """Verify durable topic/profile creation intent fencing and independent pin tracking on PostgreSQL."""
    async def case():
        uid = 990006
        await pg_db.upsert_user(_fake_user(uid, "Intent User"))

        # 1. Topic creation intent persists op_id + uncertain flag before API call and blocks duplicates.
        intent1 = await pg_db.begin_topic_creation_intent(uid)
        assert intent1["status"] == "created"
        op1 = intent1["op_id"]
        assert op1 is not None
        blocked = await pg_db.begin_topic_creation_intent(uid)
        assert blocked["status"] == "blocked_uncertain"
        assert blocked["op_id"] == op1

        # Definitive rejection abort clears intent only when op_id matches.
        assert await pg_db.abort_topic_creation_intent(uid, "wrong-op-id") is False
        assert await pg_db.abort_topic_creation_intent(uid, op1) is True

        # Start new intent, assign topic with matching op_id, verify late fenced error update is a no-op.
        intent2 = await pg_db.begin_topic_creation_intent(uid)
        op2 = intent2["op_id"]
        assert await pg_db.assign_topic(uid, 78001, title_cached="Intent", expected_op_id="wrong-op") is False
        assert await pg_db.assign_topic(uid, 78001, title_cached="Intent", expected_op_id=op2) is True
        assert await pg_db.mark_topic_creation_uncertain(uid, "late error", op_id=op2) is False
        u = await pg_db.user(uid)
        assert u["topic_id"] == 78001
        assert u["topic_creation_uncertain"] is False
        assert u["topic_creation_op_id"] is None

        # 2. Topic-fenced profile creation intent + independent pin tracking.
        p_stale = await pg_db.begin_profile_creation_intent(uid, expected_topic_id=77999)
        assert p_stale["status"] == "stale_topic"
        p_intent = await pg_db.begin_profile_creation_intent(uid, expected_topic_id=78001)
        assert p_intent["status"] == "created"
        pop = p_intent["op_id"]
        assert (await pg_db.begin_profile_creation_intent(uid, expected_topic_id=78001))["status"] == "blocked_uncertain"

        # Save profile_message_id with pin_pending=True; verify op_id fencing and independent pin confirmation.
        assert await pg_db.profile_id(
            uid, 88001, content_hash="h1", expected_topic_id=78001, expected_op_id="wrong-op", pin_pending=True
        ) is False
        assert await pg_db.profile_id(
            uid, 88001, content_hash="h1", expected_topic_id=78001, expected_op_id=pop, pin_pending=True
        ) is True
        u2 = await pg_db.user(uid)
        assert u2["profile_message_id"] == 88001
        assert u2["profile_pin_pending"] is True
        assert u2["profile_pinned_message_id"] is None
        assert u2["profile_creation_uncertain"] is False
        assert u2["profile_creation_op_id"] is None

        # Updating content cache preserves pin_pending until mark_profile_pinned succeeds.
        assert await pg_db.update_profile_cache(uid, content_hash="h2", expected_topic_id=78001) is True
        assert (await pg_db.user(uid))["profile_pin_pending"] is True
        assert await pg_db.mark_profile_pinned(uid, 99999, expected_topic_id=78001) is False
        assert await pg_db.mark_profile_pinned(uid, 88001, expected_topic_id=78001) is True
        u3 = await pg_db.user(uid)
        assert u3["profile_pin_pending"] is False
        assert u3["profile_pinned_message_id"] == 88001

        await pg_db.delete_user(uid)

    asyncio.run(case())


def test_pg_topic_reassignment_conflict_concurrent_race_and_rollback(pg_db):
    """Verify transactional topic/profile ownership conflicts, concurrent race safety, and rollback on PostgreSQL."""
    async def case():
        uid_a, uid_b, uid_c, uid_d = 990011, 990012, 990013, 990014
        for uid, name in (
            (uid_a, "Owner A"),
            (uid_b, "Customer B"),
            (uid_c, "Racer C"),
            (uid_d, "Racer D"),
        ):
            await pg_db.upsert_user(_fake_user(uid, name))

        try:
            await pg_db.assign_topic(uid_a, 79001)
            await pg_db.assign_topic(uid_b, 79002)
            op_b = (await pg_db.begin_topic_creation_intent(uid_b, expected_topic_id=79002))["op_id"]

            # 1. Attempting to assign Customer A's existing topic (79001) to Customer B returns conflict & rolls back.
            conflict_res = await pg_db.assign_topic(
                uid_b,
                79001,
                expected_op_id=op_b,
                require_unresolved_intent=True,
                return_result=True,
            )
            assert conflict_res["status"] == "conflict"
            with pytest.raises(TopicOwnershipConflictError):
                await pg_db.assign_topic(uid_b, 79001, expected_op_id=op_b)

            # Both original mappings and Customer B's pending intent remain completely intact.
            def topic_owner(cur, tid):
                cur.execute(f"SELECT user_id FROM {T} WHERE topic_id=%s", (tid,))
                r = cur.fetchone()
                return int(r["user_id"]) if r else None

            assert (await pg_db.user(uid_a))["topic_id"] == 79001
            assert await pg_db.call(topic_owner, 79001) == uid_a
            assert (await pg_db.user(uid_b))["topic_id"] == 79002
            assert await pg_db.call(topic_owner, 79002) == uid_b
            assert (await pg_db.user(uid_b))["topic_creation_op_id"] == op_b

            # 2. Stale operation ID and healthy-customer reconciliation without unresolved intent are rejected.
            stale_res = await pg_db.assign_topic(
                uid_b, 79055, expected_op_id="stale-op-id", require_unresolved_intent=True, return_result=True
            )
            assert stale_res["status"] == "stale_op_id"
            no_intent_res = await pg_db.assign_topic(
                uid_a, 79056, require_unresolved_intent=True, return_result=True
            )
            assert no_intent_res["status"] == "no_unresolved_intent"
            assert (await pg_db.user(uid_a))["topic_id"] == 79001

            # 3. Conflict checked against BOTH legacy users table and topics table independently.
            def inject_orphan_topic(cur):
                cur.execute(f"INSERT INTO {T}(topic_id, user_id) VALUES (%s, %s)", (79077, uid_a))

            await pg_db.call(inject_orphan_topic)
            t_conflict = await pg_db.assign_topic(
                uid_b, 79077, expected_op_id=op_b, require_unresolved_intent=True, return_result=True
            )
            assert t_conflict["status"] == "conflict"
            assert await pg_db.call(topic_owner, 79077) == uid_a
            assert (await pg_db.user(uid_b))["topic_id"] == 79002

            def inject_user_only_topic(cur):
                cur.execute(f"DELETE FROM {T} WHERE topic_id=%s", (79001,))

            await pg_db.call(inject_user_only_topic)
            u_conflict = await pg_db.assign_topic(
                uid_b, 79001, expected_op_id=op_b, require_unresolved_intent=True, return_result=True
            )
            assert u_conflict["status"] == "conflict"
            assert (await pg_db.user(uid_a))["topic_id"] == 79001
            assert (await pg_db.user(uid_b))["topic_id"] == 79002
            await pg_db.assign_topic(uid_a, 79001)

            # 4. Concurrent conflicting topic assignment race on real PostgreSQL connections:
            # exactly one customer wins 79999 and the loser rolls back preserving its original topic!
            await pg_db.assign_topic(uid_c, 79101)
            await pg_db.assign_topic(uid_d, 79102)
            op_c = (await pg_db.begin_topic_creation_intent(uid_c, expected_topic_id=79101))["op_id"]
            op_d = (await pg_db.begin_topic_creation_intent(uid_d, expected_topic_id=79102))["op_id"]

            rc, rd = await asyncio.gather(
                pg_db.assign_topic(
                    uid_c, 79999, expected_op_id=op_c, require_unresolved_intent=True, return_result=True
                ),
                pg_db.assign_topic(
                    uid_d, 79999, expected_op_id=op_d, require_unresolved_intent=True, return_result=True
                ),
            )
            assert sorted([rc["status"], rd["status"]]) == ["assigned", "conflict"]
            if rc["status"] == "assigned":
                winner, loser, loser_orig_tid, loser_op = uid_c, uid_d, 79102, op_d
            else:
                winner, loser, loser_orig_tid, loser_op = uid_d, uid_c, 79101, op_c

            assert (await pg_db.user(winner))["topic_id"] == 79999
            assert await pg_db.call(topic_owner, 79999) == winner
            assert (await pg_db.user(loser))["topic_id"] == loser_orig_tid
            assert await pg_db.call(topic_owner, loser_orig_tid) == loser
            assert (await pg_db.user(loser))["topic_creation_op_id"] == loser_op

            # 5. Cross-customer profile message assignment is rejected and preserves both customers.
            pop_a = (await pg_db.begin_profile_creation_intent(uid_a, expected_topic_id=79001))["op_id"]
            assert await pg_db.profile_id(
                uid_a, 99101, content_hash="ha", expected_topic_id=79001, expected_op_id=pop_a
            ) is True
            pop_b = (await pg_db.begin_profile_creation_intent(uid_b, expected_topic_id=79002))["op_id"]
            p_conflict = await pg_db.profile_id(
                uid_b,
                99101,
                expected_topic_id=79002,
                expected_op_id=pop_b,
                require_unresolved_intent=True,
                return_result=True,
            )
            assert p_conflict["status"] == "conflict"
            with pytest.raises(ProfileOwnershipConflictError):
                await pg_db.profile_id(uid_b, 99101, expected_topic_id=79002, expected_op_id=pop_b)
            assert (await pg_db.user(uid_a))["profile_message_id"] == 99101
            assert (await pg_db.user(uid_b))["profile_message_id"] is None
            assert (await pg_db.user(uid_b))["profile_creation_op_id"] == pop_b
        finally:
            for uid in (uid_a, uid_b, uid_c, uid_d):
                await pg_db.delete_user(uid)

    asyncio.run(case())
