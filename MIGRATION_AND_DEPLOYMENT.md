# WishWheel Telegram Bot — Migration, Security, and Deployment Guide

> **Notice:** No production database migration, consolidated test execution, GitHub push, Railway restart, or live Telegram API action was executed as part of this implementation pass. Execute testing, migration rehearsal, and deployment only after explicit authorization in subsequent phases.

## 1. Target Production Identity & Pre-Deployment Backup Requirements

- **Bot:** WishWheel (`BRAND = "WishWheel"`, `PREFIX = "wishwheel"`)
- **GitHub repository:** `Ahsan3221/Telebot-1`
- **Production baseline commit SHA:** `266786f46efc3bb7e679f2bd3765da72351ac6b1`
- **Railway service:** `Telebot-1` (project `delightful-caring`, single polling worker via `Procfile`: `worker: python bot.py`)

Before any future production deployment:

1. Take a full logical PostgreSQL backup (`pg_dump --format=custom`) and/or Railway point-in-time snapshot of the production WishWheel database.
2. Verify the backup archive is readable and can be restored to an isolated disposable database.
3. Confirm only **one** Railway service / replica polls Telegram with `BOT_TOKEN` (never run a second competing polling application).
4. Review existing Railway environment variables (`BOT_TOKEN`, `SUPPORT_GROUP_ID`, `DATABASE_URL`, `OWNER_IDS`, `AUTHORIZED_STAFF_IDS`, `PRIVACY_POLICY_URL`, `RETENTION_DAYS`, `MAX_DELIVERY_ATTEMPTS`, `BROADCAST_GAP_SECONDS`, and any individual staff `*_ID` variables) and preserve them intact.

## 2. WishWheel-Specific Decisions vs. Inherited Reference Behavior

This remediation adapts the verified Winners Paradise reference architecture (`459b7a2a4c70f4b66677f8835b4f970db6a68b32`) to WishWheel with the following explicit WishWheel-specific adaptations:

| Area | WishWheel-Specific Adaptation | Inherited Reference Behavior |
|---|---|---|
| Core tables | Preserves legacy **unprefixed** `users`, `topics`, and `staff` table names untouched (no renaming or cross-table migration). | Additive `CREATE TABLE IF NOT EXISTS` and `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` migrations only. |
| CRM & queue tables | Preserves all existing `wishwheel_*` tables and adds `wishwheel_profile_queue` (`PROFILE_QUEUE = P = "wishwheel_profile_queue"`). | Coalesced generation-fenced profile queue and lane-separated outbox indexes. |
| Privacy deletion (`delete_user`) | Explicitly executes `DELETE FROM topics WHERE user_id=%s` before `DELETE FROM users WHERE user_id=%s RETURNING topic_id`, guaranteeing safe deletion even if a legacy pre-CRM production `topics` table lacks `ON DELETE CASCADE`. | Fails closed if Telegram `delete_forum_topic()` fails on non-missing errors; strictly scoped to the requesting customer ID. |
| Advisory locks | Uses WishWheel-specific deterministic PostgreSQL advisory lock keys (`_MIGRATION_LOCK_KEY = 88241937465519283`, `_TOPIC_ASSIGN_LOCK_NS = 88241937`, `_PROFILE_ASSIGN_LOCK_NS = 88241938`). | Transaction-scoped `pg_advisory_xact_lock` serialization for startup migrations and concurrent topic/profile ownership checks. |
| Branding & legacy headers | Preserves `BRAND = "WishWheel"`, `PREFIX = "wishwheel"`, `'📌 CUSTOMER PROFILE — WISHWHEEL'`, and legacy broadcast prefix stripping `_OLD_BROADCAST_HEADER = "📢 WishWheel UPDATE\n\n"`. | Raw multiline `/broadcast` parsing, `{name}` personalization, silent staff mirrors (`disable_notification=True`), and silent automatic profile maintenance/pins. |
| Existing lookup indexes | Preserves `wishwheel_users_topic_lookup` on `users(topic_id) WHERE topic_id IS NOT NULL` without creating a duplicate redundant topic index. | Adds `wishwheel_users_profile_msg_id` and lane/lease/latency/reconciliation indexes under the `wishwheel_` prefix. |
| Anonymous admin guard | Rejects messages with `sender_chat` directly inside `staff_access()` in addition to `authorize()` so anonymous admins cannot bypass authorization in commands or forum replies. | Canonical staff role resolution with DB revocation enforcement (`revoked_roles`) across restarts. |

## 3. Existing WishWheel Database Tables Preserved

All 13 existing production tables retain their exact names, primary keys, foreign keys, sequences, and historical rows:

1. `users` (`U`) — legacy unprefixed customer table
2. `topics` (`T`) — legacy unprefixed forum topic ownership table
3. `staff` (`S`) — legacy unprefixed staff authorization table
4. `wishwheel_accounts` (`A`)
5. `wishwheel_labels` (`L`)
6. `wishwheel_notes` (`N`)
7. `wishwheel_deposits` (`D`)
8. `wishwheel_activity` (`H`)
9. `wishwheel_outbox` (`O`)
10. `wishwheel_shortcuts` (`Q`)
11. `wishwheel_broadcasts` (`B`)
12. `wishwheel_account_captures` (`C`)
13. `wishwheel_broadcasts_mirrors` (`M`)

Existing preserved indexes:
- `wishwheel_users_topic_lookup` on `users(topic_id) WHERE topic_id IS NOT NULL`
- `wishwheel_users_activity` on `users(last_seen)`
- `wishwheel_accounts_lookup` on `wishwheel_accounts(LOWER(account_username))`
- `wishwheel_labels_lookup` on `wishwheel_labels(label)`
- `wishwheel_notes_user_time` on `wishwheel_notes(user_id, created_at DESC)`
- `wishwheel_activity_user_time` on `wishwheel_activity(user_id, created_at DESC)`
- `wishwheel_outbox_pending` on `wishwheel_outbox(state, next_attempt, id)`

## 4. Additive Database Migration Summary

`Database.migrate()` executes inside a single PostgreSQL transaction serialized by `pg_advisory_xact_lock(88241937465519283)`. Every DDL operation is additive and idempotent (`CREATE TABLE IF NOT EXISTS`, `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, `CREATE [UNIQUE] INDEX IF NOT EXISTS`). No unique constraints are added over pre-existing columns that could fail on legacy production data.

### New Additive Table

- `wishwheel_profile_queue` (`PROFILE_QUEUE` / `P`):
  - `user_id BIGINT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE`
  - `requested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
  - `next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW()`
  - `attempts INTEGER NOT NULL DEFAULT 0`
  - `last_error TEXT NOT NULL DEFAULT ''`
  - `generation BIGINT NOT NULL DEFAULT 1`

### New Additive Columns

- `users`:
  - `profile_content_hash TEXT`
  - `topic_title_cached TEXT`
  - `consent_updated_at TIMESTAMPTZ`
  - `bot_blocked_at TIMESTAMPTZ`
  - `topic_creation_uncertain BOOLEAN NOT NULL DEFAULT FALSE`
  - `topic_creation_uncertain_at TIMESTAMPTZ`
  - `topic_creation_error TEXT NOT NULL DEFAULT ''`
  - `topic_creation_op_id TEXT`
  - `topic_creation_started_at TIMESTAMPTZ`
  - `profile_creation_uncertain BOOLEAN NOT NULL DEFAULT FALSE`
  - `profile_creation_uncertain_at TIMESTAMPTZ`
  - `profile_creation_error TEXT NOT NULL DEFAULT ''`
  - `profile_creation_op_id TEXT`
  - `profile_creation_topic_id BIGINT`
  - `profile_creation_started_at TIMESTAMPTZ`
  - `profile_pin_pending BOOLEAN NOT NULL DEFAULT FALSE`
  - `profile_pinned_message_id BIGINT`
- `wishwheel_accounts`:
  - `account_password_encrypted TEXT`
  - `password_migrated_at TIMESTAMPTZ`
  - *(Legacy `account_password TEXT` is preserved untouched until an explicitly approved post-migration cleanup.)*
- `wishwheel_outbox`:
  - `skip_reason TEXT`
  - `telegram_message_id BIGINT`
  - `finished_at TIMESTAMPTZ`
  - `first_attempt_at TIMESTAMPTZ`
  - `claim_token UUID`
  - `delivery_verified BOOLEAN`
  - `delivery_phase TEXT`
  - `broadcast_id BIGINT`
- `wishwheel_broadcasts`:
  - `completed_at TIMESTAMPTZ`
  - `queued_count INTEGER`
  - `queued_count_source TEXT`
  - `request_key TEXT`
  - `expires_at TIMESTAMPTZ`
- `wishwheel_broadcasts_mirrors`:
  - `skip_reason TEXT`
  - `finished_at TIMESTAMPTZ`
  - `claim_token UUID`
  - `telegram_message_id BIGINT`
  - `delivery_phase TEXT`
  - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`

### New Additive Indexes

- `wishwheel_users_profile_msg_id` on `users(profile_message_id) WHERE profile_message_id IS NOT NULL`
- `wishwheel_outbox_direction_pending` on `wishwheel_outbox(direction, state, next_attempt, id)`
- `wishwheel_outbox_processing_lease` on `wishwheel_outbox(direction, locked_until, id) WHERE state = 'processing'`
- `wishwheel_outbox_broadcast_state` on `wishwheel_outbox(broadcast_id, state)`
- `wishwheel_outbox_user_active` on `wishwheel_outbox(user_id, direction, id) WHERE state IN ('pending', 'processing')`
- `wishwheel_outbox_support_latency` on `wishwheel_outbox(direction, created_at) WHERE state = 'sent' AND delivered_at IS NOT NULL`
- `wishwheel_broadcasts_request_key_uniq` (partial unique index on new nullable column) on `wishwheel_broadcasts(request_key) WHERE request_key IS NOT NULL`
- `wishwheel_mirrors_pending` on `wishwheel_broadcasts_mirrors(state, next_attempt, broadcast_job_id)`
- `wishwheel_profile_queue_next` on `wishwheel_profile_queue(next_attempt, requested_at)`

### Non-Destructive Historical Delivery Handling & Backfills

1. **`broadcast_id` backfill:** Parses strictly validated keys matching `^broadcast:[0-9]{1,18}:[0-9]{1,18}$`. Malformed or orphaned historical rows are preserved untouched and logged only as aggregate warning counts.
2. **Recipient count provenance (`queued_count` & `queued_count_source`):** Backfills `queued_count` from surviving `wishwheel_outbox` rows for historical non-draft broadcasts with `queued_count_source = 'reconstructed_from_legacy_rows'`. Only newly confirmed broadcasts receive `queued_count_source = 'original_recorded'`. Reconstructed counts are explicitly labeled as unverified original totals in `/bstatus`.
3. **Parent broadcast reconciliation:** Reconciles previously stuck `queued` / `processing` parent rows into accurate terminal states (`completed`, `completed_with_skips`, `completed_with_errors`, `completed_with_uncertain`) **without** replaying, deleting, or mutating any historical child delivery rows.
4. **Legacy delivery provenance:** Pre-existing `sent` rows keep `delivery_verified = NULL` and `telegram_message_id = NULL`, are reported as `Legacy recorded sent` in `/bstatus` and `/bcheck`, and are excluded from verified 24-hour support transport latency percentiles.
5. **Consent & in-flight transmission caveat:** WishWheel recognizes promotional notification consent obtained during Facebook onboarding without requiring a duplicate Telegram `/optin` step; customer-facing `/optin` and `/optout` commands are removed. Registration (`upsert_user` and `register_and_enqueue_incoming`) does **not** fabricate synthetic `marketing_opt_in = TRUE` or `consent_updated_at` timestamps on insert and never alters existing rows or resets prior withdrawals on conflict. Broadcast preview (`broadcast_draft`), confirmation (`broadcast_confirm`), and pre-send authorization (`outbox_authorize_and_mark_sending`) all use the same eligibility rule (`NOT is_blocked AND NOT bot_blocked AND NOT marketing_opted_out`). Because Telegram provides no server-side proof of external Facebook consent for unattributed/organic arrivals, keeping onboarding links restricted to consented Facebook transfers and promptly recording removals remain owner-enforced operational controls. Existing `Database.opt_in(uid, False)` remains intact to record manual unsubscribe requests and atomically cancel both `pending` and pre-sending `processing` broadcast jobs (`delivery_phase <> 'sending'`), while preserving genuine customer support. **Important:** once a Telegram HTTP request has entered `delivery_phase = 'sending'` and been transmitted, it cannot be recalled by a concurrent manual unsubscribe or `/block`.

## 5. Environment Variable Compatibility

Existing required environment variables are unchanged (no new mandatory variables are required):

- `BOT_TOKEN`
- `DATABASE_URL`
- `SUPPORT_GROUP_ID`
- `AUTHORIZED_STAFF_IDS` (plus existing `OWNER_IDS`, `ADMIN_IDS`, `STAFF_IDS`, individual `*_ID` staff variables, `PRIVACY_POLICY_URL`, `RETENTION_DAYS`, `MAX_DELIVERY_ATTEMPTS`, `BROADCAST_GAP_SECONDS`)

New optional variables (all use safe defaults if omitted):

| Variable | Default | Purpose |
|---|---|---|
| `WORKER_SHUTDOWN_TIMEOUT_SECONDS` | `15` | Graceful drain window in `post_stop()` before cancelling workers |
| `SUPPORT_QUEUE_WARN_SECONDS` | `30` | `/health` warning threshold for oldest pending support message |
| `SUPPORT_MIN_INTERVAL_SECONDS` | `0.05` | Minimum interval on the dedicated support lane |
| `MIRROR_GAP_SECONDS` | `0.5` | Pacing interval on the staff mirror lane |
| `PROFILE_GAP_SECONDS` | `0.5` | Pacing interval on the profile maintenance lane |
| `RECONCILE_INTERVAL_SECONDS` | `60` | Periodic reconciliation and expired-lease reaping interval |
| `DB_CONCURRENCY_LIMIT` | `8` | Bounded PostgreSQL connection pool and concurrency semaphore |
| `DELIVERY_LEASE_SECONDS` | `120` | Outbox/mirror claim lease duration (must exceed `TELEGRAM_API_CALL_TIMEOUT_SECONDS`) |
| `BROADCAST_DRAFT_TTL_SECONDS` | `900` | Confirmation expiration window for `/broadcast` drafts |
| `TELEGRAM_CONNECT_TIMEOUT_SECONDS` | `10` | PTB HTTP connect timeout |
| `TELEGRAM_READ_TIMEOUT_SECONDS` | `20` | PTB HTTP read timeout |
| `TELEGRAM_WRITE_TIMEOUT_SECONDS` | `20` | PTB HTTP write timeout |
| `TELEGRAM_API_CALL_TIMEOUT_SECONDS` | `30` | Hard per-call asyncio timeout for Telegram API operations |
| `ACCOUNT_SECRET_STORAGE_ENABLED` | `false` | Disables new persistent password storage by default |
| `ACCOUNT_ENCRYPTION_KEY` | *(empty)* | Fernet key for optional encrypted credential storage or legacy migration |
| `CREDENTIAL_ADMIN_IDS` | *(empty)* | Separately authorized numeric IDs for audited private `/recoversecret` (never auto-treated as ordinary staff) |

## 6. Staff and Customer Command Changes

- **Preserved customer commands:** `/start`, `/help`, `/games`, `/support`, `/privacy`, `/delete_data` (plus inline `game:`, `bonus:`, `delete:` callbacks). Customer-facing `/optin` and `/optout` commands are removed because onboarding consent and manual removal requests are managed via the owner's existing workflow.
- **Added private admin command:**
  - `/recoversecret <customer_id> <Game>` — private-chat-only audited credential recovery restricted to `CREDENTIAL_ADMIN_IDS` or `credential_admin` role when a valid `ACCOUNT_ENCRYPTION_KEY` is configured.
- **Preserved staff commands:** `/profile`, `/id`, `/accounts`, `/setaccount`, `/delaccount`, `/findaccount`, `/label`, `/unlabel`, `/note`, `/history`, `/status`, `/assign`, `/deposit`, `/close`, `/stats`, `/health`, `/staff`, `/addstaff`, `/removestaff`, `/block`, `/unblock`, `/shortcuts`, `/addshortcut`, `/delshortcut`, `/use`, `/broadcast`, `/bstatus`, `/bcheck`, `/staffcheck` (plus `bc:` broadcast confirmation callback).
- **Updated staff command behaviors:**
  - `/accounts` — never displays plaintext or decrypted passwords in shared staff topics; reports credential status only.
  - `/broadcast` — preserves raw multiline formatting, deduplicates by `request_key`, targets eligible non-opted-out, non-blocked, reachable customers (recognizing Facebook onboarding consent without requiring duplicate `/optin`), and creates a preview draft requiring explicit sender confirmation before queueing.
  - `/health` — reports support/staff-reply/notification/mirror/profile queues, oldest pending ages, all four worker heartbeats, PostgreSQL latency, recent Telegram API issues, pending creation reconciliations, and 24-hour verified support transport latency (explicitly separate from human response time).
  - `/bstatus` & `/bcheck` — distinguish API-confirmed vs. legacy recorded sent counts, original vs. reconstructed queued counts, skips, failures, uncertain states, and staff mirror outcomes.
  - Staff broadcast mirrors and automatic profile creation/pinning send silently (`disable_notification=True`); genuine customer messages, staff replies, shortcuts, alerts, and operational summaries keep normal notifications.
- **Added staff commands:**
  - `/resetsecret <Game>` — clears stored credential for a customer's game account while preserving the username.
  - `/uncertain` — lists unresolved/failed support jobs and unresolved topic/profile creation intents.
  - `/resolvejob <job_id> <retry|dismiss>` — audited manual resolution for uncertain/failed support jobs (explicitly forbids resending broadcast jobs).
  - `/reconciletopic <customer_id> <topic_id|recreate> [op_id]` — ownership-checked, operation-ID-fenced reconciliation for unresolved topic creation intents.
  - `/reconcileprofile [op_id]` (replying to the bot's profile card) or `/reconcileprofile recreate [op_id]` — verified reconciliation for unresolved profile creation intents.
  - `/groupid` — displays the support supergroup ID for authorized staff.

## 7. Durable Uncertainty Handling & Operator Reconciliation Procedures

1. **Expired sending-phase leases & ambiguous API timeouts:**
   - Pre-send claims (`delivery_phase = 'claimed'`) may safely be recovered after lease expiry.
   - Jobs that already entered `delivery_phase = 'sending'` and encounter timeouts, 5xx/read errors, cancellation, or lease expiry transition to `state = 'uncertain'` and are **never** automatically resent.
   - Review unresolved support deliveries with `/uncertain`, inspect whether Telegram already delivered the message, and run `/resolvejob <job_id> retry` (if not delivered) or `/resolvejob <job_id> dismiss` (if already delivered or obsolete). Broadcast jobs cannot be manually or automatically replayed via `/resolvejob`.
2. **Unresolved topic creation intents:**
   - Before calling `create_forum_topic()`, `begin_topic_creation_intent()` commits `topic_creation_uncertain = TRUE` and a unique `topic_creation_op_id`. If persistence fails, Telegram is not called.
   - Explicit API rejections (`RetryAfter`, `BadRequest`, `Forbidden`, `InvalidToken`) clear the intent cleanly; `NetworkError`, `TimedOut`, 5xx errors, cancellations, and uncertain DB commits preserve the intent and **never** auto-delete a newly created topic.
   - Inspect `/uncertain` for the customer ID and `op_id`. If the topic exists in the support group, link it with `/reconciletopic <customer_id> <topic_id> [op_id]` (or run `/reconciletopic <customer_id> [op_id]` inside that topic). If no topic was created, run `/reconciletopic <customer_id> recreate [op_id]`.
   - `assign_topic()` checks ownership in both `users` and `topics` under a transactional advisory lock and rolls back entirely on any cross-customer conflict.
3. **Unresolved profile creation intents & pin recovery:**
   - Before creating a profile card via `send_message()`, `begin_profile_creation_intent()` commits a topic-fenced `profile_creation_op_id` and `profile_creation_uncertain = TRUE`.
   - Inspect `/uncertain`. If the bot's profile card exists in the customer's topic, **reply directly to that bot-generated profile card** with `/reconcileprofile [op_id]` (bare unverifiable message IDs, human/forwarded/unrelated messages, and wrong-customer cards are rejected). If no card exists, run `/reconcileprofile recreate [op_id]`.
   - Failed pins are tracked independently via `profile_pin_pending` / `profile_pinned_message_id` and automatically retried on subsequent profile refreshes without duplicating the profile message.

## 8. Credential Security & Resumable Legacy Migration

### Prior Exposure Disclosure

- Historical Telegram messages already sent inside shared staff topics, customer chats, staff devices, and prior PostgreSQL backups may already contain plaintext game passwords.
- Encryption at rest cannot retroactively erase prior exposures in Telegram history or older database backups. Rotate affected customer credentials and expire old unencrypted backups according to operational security policy.

### Default Runtime Posture & Resumable Migration

- `ACCOUNT_SECRET_STORAGE_ENABLED` defaults to `false`: new `/setaccount` and staff template captures save game usernames without storing plaintext passwords.
- If `ACCOUNT_SECRET_STORAGE_ENABLED=true` without a valid Fernet `ACCOUNT_ENCRYPTION_KEY`, secret writes fail closed while non-secret support and username saves continue working.
- Legacy plaintext rows in `wishwheel_accounts.account_password` are preserved non-destructively on deploy (and hidden from `/accounts`). When ready to migrate legacy credentials:
  1. Generate a Fernet key offline (`python -c "from security import generate_encryption_key; print(generate_encryption_key())"`) and store it only in Railway Variables as `ACCOUNT_ENCRYPTION_KEY`.
  2. Run `migrate_legacy_account_passwords(db, vault, clear_plaintext=False)` in a controlled one-off task to encrypt and verify every legacy row without clearing plaintext yet.
  3. Confirm `mismatched_ids == []` and verified count matches expectations.
  4. Only after explicit security approval, run `migrate_legacy_account_passwords(db, vault, clear_plaintext=True, approved_by=<authorized_admin_id>)`. Cleared batches are audited in `wishwheel_activity`.

## 9. Future Testing & Migration Rehearsal Requirements

Before deploying to production (`delightful-caring` / `Telebot-1`):

1. **Offline regression suite:** Execute `python -m compileall -q bot.py crm.py database.py delivery_types.py delivery_workers.py security.py settings.py telegram_errors.py tests` and `python -m pytest -q` in the authorized testing phase.
2. **PostgreSQL integration specifications:** Run `tests/test_postgres_integration_spec.py` against an isolated disposable PostgreSQL instance using `TEST_DATABASE_URL` (never production `DATABASE_URL`).
3. **Production-snapshot migration rehearsal:** Restore a sanitized or isolated clone of the WishWheel production backup (containing real legacy `users`, `topics`, `staff`, `wishwheel_accounts`, `wishwheel_outbox`, `wishwheel_broadcasts`, and `wishwheel_broadcasts_mirrors` rows) into a disposable PostgreSQL database, execute `Database.migrate()` twice to prove idempotency, verify row counts, primary keys, foreign keys, `queued_count_source`, historical broadcast state transitions, and zero mutation of historical delivery records.
4. **Post-deploy verification:** Confirm startup logs show all 4 workers started (`support-outbox`, `notification-outbox`, `staff-mirror-outbox`, `profile-maintenance`), then verify `/health`, `/staffcheck`, and `/bstatus` in the support group.

## 10. Rollback Compatibility Considerations

- Because every migration is strictly additive (`CREATE TABLE IF NOT EXISTS`, `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`), rolling the container image back to baseline `266786f46efc3bb7e679f2bd3765da72351ac6b1` will not break legacy table schemas (`users`, `topics`, `staff`, `wishwheel_*`), **subject to these limitations**:
  1. New outbox states (`skipped`, `uncertain`) and parent broadcast terminal states (`completed*`) written by this release are not recognized by legacy `/bstatus` display (though the legacy worker only claims `pending`/`processing` jobs and will **not** resend terminal jobs).
  2. Accounts saved exclusively in `account_password_encrypted` (with `account_password = NULL`) are not decryptable by the baseline release.
  3. Rolling back restores the legacy single combined outbox worker, auto-opt-in `/start`, immediate unconfirmed `/broadcast`, and plaintext `/accounts` exposure. Only roll back if addressing a severe startup failure, and restore the pre-deploy PostgreSQL snapshot only if a full point-in-time state rollback is required (accepting loss of data created after the snapshot).
