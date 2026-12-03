"""Independent support, notification, staff-mirror, and profile workers with shared rate coordination."""
import asyncio
import logging
import time
from collections import deque
from datetime import datetime, timezone

from telegram.error import RetryAfter, TelegramError

from crm import (
    classify_telegram_error,
    is_ambiguous_send_error,
    is_permanent_error,
    is_permission_error,
    is_source_message_missing,
    is_topic_closed,
    is_topic_definitively_missing,
    is_topic_missing,
    is_transient_network_error,
    is_unreachable_player,
    retry_after_seconds,
    retry_delay,
    sanitize_error,
)
from delivery_types import (
    AmbiguousDeliveryError,
    ClaimLostError,
    DeliveryOutcome,
    DeliveryResult,
    MIRROR_SKIP_CUSTOMER_BLOCKED,
    MIRROR_SKIP_CUSTOMER_DELETED,
    MIRROR_SKIP_TOPIC_CLOSED,
    MIRROR_SKIP_TOPIC_MISSING,
    NOTIFICATION_DIRECTIONS,
    PHASE_CLAIMED,
    STATE_DEAD,
    STATE_SENT,
    STATE_SKIPPED,
    STATE_UNCERTAIN,
    SUPPORT_DIRECTIONS,
)

log = logging.getLogger(__name__)

_OLD_BROADCAST_HEADER = "📢 WishWheel UPDATE\n\n"
_HEARTBEAT_INTERVAL_SECONDS = 60.0


def clean_broadcast_body(body):
    """Strip only the exact legacy generated prefix from historically queued broadcasts."""
    content = body or ""
    return content.removeprefix(_OLD_BROADCAST_HEADER)


async def _interruptible_sleep(seconds: float, shutdown_event: asyncio.Event | None) -> bool:
    """Sleep up to `seconds`, returning True early if shutdown_event is signaled."""
    if seconds <= 0:
        return bool(shutdown_event and shutdown_event.is_set())
    if shutdown_event is None:
        await asyncio.sleep(seconds)
        return False
    if shutdown_event.is_set():
        return True
    try:
        await asyncio.wait_for(shutdown_event.wait(), timeout=seconds)
        return True
    except asyncio.TimeoutError:
        return False


async def _wait_for_wakeup(
    wakeup_event: asyncio.Event,
    shutdown_event: asyncio.Event | None,
    timeout: float,
) -> None:
    """Wait until wakeup_event, shutdown_event, or timeout fires without leaking tasks."""
    if wakeup_event.is_set() or (shutdown_event and shutdown_event.is_set()):
        return
    if shutdown_event is None:
        try:
            await asyncio.wait_for(wakeup_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass
        return

    wake_task = asyncio.create_task(wakeup_event.wait())
    stop_task = asyncio.create_task(shutdown_event.wait())
    try:
        done, pending = await asyncio.wait(
            (wake_task, stop_task),
            timeout=timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            task.exception() if not task.cancelled() else None
    except asyncio.CancelledError:
        for task in (wake_task, stop_task):
            task.cancel()
        await asyncio.gather(wake_task, stop_task, return_exceptions=True)
        raise


class TelegramRateLimiter:
    """Shared conservative Telegram API flood-control coordinator across independent workers.

    Bulk notification pacing (broadcast_gap) is never applied to normal customer support.
    Flood-control responses (RetryAfter) are always respected conservatively.
    """

    def __init__(
        self,
        *,
        support_min_interval: float = 0.05,
        broadcast_gap: float = 1.0,
        mirror_gap: float = 0.5,
        profile_gap: float = 0.5,
    ):
        self.support_min_interval = max(0.0, float(support_min_interval))
        self.broadcast_gap = max(1.0, float(broadcast_gap))
        self.mirror_gap = max(0.1, float(mirror_gap))
        self.profile_gap = max(0.1, float(profile_gap))
        self._locks = {
            "support": asyncio.Lock(),
            "notification": asyncio.Lock(),
            "mirror": asyncio.Lock(),
            "profile": asyncio.Lock(),
        }
        self._last_lane_call = {k: 0.0 for k in self._locks}
        self._global_flood_until = 0.0
        self._group_flood_until = 0.0
        self._private_flood_until = 0.0
        self._issue_events = {
            "timeouts": deque(maxlen=500),
            "rate_limits": deque(maxlen=500),
            "permission_errors": deque(maxlen=500),
        }

    def note_retry_after(self, delay_seconds: float, *, scope: str = "global") -> None:
        now = time.monotonic()
        until = now + max(1.0, float(delay_seconds))
        if scope == "group":
            self._group_flood_until = max(self._group_flood_until, until)
        elif scope == "private":
            self._private_flood_until = max(self._private_flood_until, until)
        else:
            self._global_flood_until = max(self._global_flood_until, until)
        self.note_issue("rate_limits")

    def note_issue(self, category: str) -> None:
        bucket = self._issue_events.get(category)
        if bucket is not None:
            bucket.append(time.monotonic())

    def note_error(self, exc: BaseException) -> None:
        if hasattr(exc, "retry_after"):
            self.note_issue("rate_limits")
        elif is_permission_error(exc):
            self.note_issue("permission_errors")
        elif is_ambiguous_send_error(exc) or is_transient_network_error(exc):
            self.note_issue("timeouts")

    def recent_issues(self, window_seconds: float = 3600.0) -> dict:
        cutoff = time.monotonic() - max(60.0, float(window_seconds))
        counts = {}
        for key, dq in self._issue_events.items():
            while dq and dq[0] < cutoff:
                dq.popleft()
            counts[key] = len(dq)
        return counts

    def _lane_gap(self, lane: str) -> float:
        if lane == "notification":
            return self.broadcast_gap
        if lane == "mirror":
            return self.mirror_gap
        if lane == "profile":
            return self.profile_gap
        return self.support_min_interval

    async def acquire(
        self,
        lane: str,
        shutdown_event: asyncio.Event | None = None,
        *,
        scope: str = "global",
    ) -> bool:
        """Wait for lane pacing and any active Telegram flood-control cooldown.

        Returns False if interrupted by shutdown_event.
        """
        lock = self._locks.get(lane)
        if lock is None:
            lock = self._locks["support"]
        gap = self._lane_gap(lane)

        async with lock:
            while True:
                if shutdown_event and shutdown_event.is_set():
                    return False
                now = time.monotonic()
                flood_until = self._global_flood_until
                if scope == "group":
                    flood_until = max(flood_until, self._group_flood_until)
                elif scope == "private":
                    flood_until = max(flood_until, self._private_flood_until)

                lane_next = self._last_lane_call.get(lane, 0.0) + gap
                wait_until = max(flood_until, lane_next)
                delay = wait_until - now
                if delay <= 0:
                    self._last_lane_call[lane] = now
                    return True
                # Recheck after sleep: another worker may have recorded a newer cooldown.
                if await _interruptible_sleep(delay, shutdown_event):
                    return False


class WorkerTracker:
    """In-memory liveness, heartbeat, and support delivery telemetry for /health."""

    def __init__(self):
        self._workers = {}
        self.last_successful_support_delivery: datetime | None = None

    def _entry(self, name: str) -> dict:
        entry = self._workers.get(name)
        if entry is None:
            entry = {
                "state": "not_started",
                "last_heartbeat": None,
                "last_activity": None,
                "in_flight_job_id": None,
                "consecutive_errors": 0,
            }
            self._workers[name] = entry
        return entry

    def mark_state(self, name: str, state: str) -> None:
        entry = self._entry(name)
        entry["state"] = state
        entry["last_heartbeat"] = datetime.now(timezone.utc)

    def heartbeat(self, name: str) -> None:
        entry = self._entry(name)
        entry["last_heartbeat"] = datetime.now(timezone.utc)
        if entry["state"] in ("not_started", "starting"):
            entry["state"] = "running"

    def set_in_flight(self, name: str, job_id: int | None) -> None:
        entry = self._entry(name)
        entry["in_flight_job_id"] = job_id
        entry["last_activity"] = datetime.now(timezone.utc)

    def mark_success(self, name: str, *, is_support: bool = False) -> None:
        now = datetime.now(timezone.utc)
        entry = self._entry(name)
        entry["consecutive_errors"] = 0
        entry["last_activity"] = now
        entry["last_heartbeat"] = now
        if is_support:
            self.last_successful_support_delivery = now

    def mark_error(self, name: str) -> None:
        entry = self._entry(name)
        entry["consecutive_errors"] += 1
        entry["last_heartbeat"] = datetime.now(timezone.utc)

    def snapshot(self) -> dict:
        return {
            "workers": {k: dict(v) for k, v in self._workers.items()},
            "last_successful_support_delivery": self.last_successful_support_delivery,
        }


async def _call_with_timeout_and_lease(
    coro,
    *,
    timeout_seconds: float,
    lease_seconds: int,
    renew_fn=None,
):
    """Execute a Telegram API coroutine with a hard timeout and optional periodic lease renewal."""
    renew_task = None
    if renew_fn is not None and lease_seconds >= 30:
        renew_interval = max(10.0, lease_seconds * 0.5)

        async def _renew_loop():
            while True:
                await asyncio.sleep(renew_interval)
                try:
                    ok = await renew_fn()
                    if not ok:
                        return
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("lease_renewal_failed error=%s", sanitize_error(exc))

        renew_task = asyncio.create_task(_renew_loop())

    try:
        return await asyncio.wait_for(coro, timeout=max(1.0, float(timeout_seconds)))
    finally:
        if renew_task is not None:
            renew_task.cancel()
            await asyncio.gather(renew_task, return_exceptions=True)


class _PreSendSkipped(Exception):
    """Internal control-flow signal when transactional pre-send authorization skips a job."""

    def __init__(self, reason: str, *, already_recorded: bool = False):
        super().__init__(reason)
        self.reason = reason
        self.already_recorded = already_recorded


def _check_eligibility_row(row, direction: str) -> str | None:
    if not row:
        return "customer_not_found"
    if row.get("is_blocked"):
        return "customer_blocked"
    if direction == "broadcast":
        if row.get("marketing_opted_out"):
            return "customer_opted_out"
        if row.get("bot_blocked"):
            return "telegram_unreachable"
        if not row.get("marketing_opt_in"):
            return "consent_not_confirmed"
    return None


async def deliver_job(application, s, job, *, ensure_topic_fn=None) -> DeliveryResult:
    """Execute a single claimed outbox job and return an explicit DeliveryResult.

    - Re-checks live customer eligibility transactionally AFTER rate-limit waiting
      and immediately before every external Telegram API request.
    - Returns DeliveryResult(SKIPPED, reason) whenever delivery does not occur.
    - Returns DeliveryResult(SENT, telegram_message_id=...) ONLY after a confirmed Telegram API response.
    - Persists pre-send phase ('sending') before invoking Telegram send/copy operations.
      Note: once a Telegram HTTP request has been transmitted, it cannot necessarily be recalled.
    - Raises AmbiguousDeliveryError when post-transmission timeout/I/O errors leave outcome uncertain.
    """
    bot = application.bot
    uid = int(job["user_id"])
    direction = job["direction"]
    job_id = job.get("id")
    claim_token = job.get("claim_token")
    api_timeout = float(getattr(s.cfg, "telegram_api_call_timeout", 30.0))
    lease_seconds = int(getattr(s.cfg, "delivery_lease_seconds", 120))
    rate_limiter = getattr(s, "rate_limiter", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    lane = "notification" if direction == "broadcast" else "support"

    row = await s.db.user(uid)
    initial_skip = _check_eligibility_row(row, direction)
    if initial_skip is not None:
        return DeliveryResult(DeliveryOutcome.SKIPPED, initial_skip)

    async def _authorize_and_mark_sending():
        """Validate claim ownership and live customer eligibility immediately before Telegram send."""
        if job_id is not None and claim_token and hasattr(s.db, "outbox_authorize_and_mark_sending"):
            auth = await s.db.outbox_authorize_and_mark_sending(
                job_id,
                claim_token,
                lease_seconds=lease_seconds,
            )
            status = auth.get("status")
            if status == "claim_lost":
                raise ClaimLostError(f"Lost claim ownership before external send job_id={job_id}")
            if status == "skipped":
                raise _PreSendSkipped(
                    auth.get("skip_reason") or "skipped",
                    already_recorded=bool(auth.get("already_recorded")),
                )
            return

        # Fallback for simplified test doubles without outbox_authorize_and_mark_sending:
        # still re-read current user row right after waiting for the rate limiter.
        fresh = await s.db.user(uid)
        fresh_skip = _check_eligibility_row(fresh, direction)
        if fresh_skip is not None:
            raise _PreSendSkipped(fresh_skip, already_recorded=False)
        if job_id is not None and claim_token and hasattr(s.db, "outbox_mark_sending"):
            owned = await s.db.outbox_mark_sending(job_id, claim_token, lease_seconds=lease_seconds)
            if not owned:
                raise ClaimLostError(f"Lost claim ownership before external send job_id={job_id}")

    async def _reset_phase():
        if job_id is not None and claim_token and hasattr(s.db, "outbox_reset_phase"):
            try:
                await s.db.outbox_reset_phase(job_id, claim_token, PHASE_CLAIMED)
            except Exception as exc:
                log.warning("outbox_phase_reset_failed job_id=%s error=%s", job_id, sanitize_error(exc))

    renew_fn = None
    if job_id is not None and claim_token and hasattr(s.db, "outbox_renew_lease"):
        async def _renew():
            return await s.db.outbox_renew_lease(job_id, claim_token, lease_seconds=lease_seconds)
        renew_fn = _renew

    async def _execute_external_send(call_fn, *, scope: str):
        if rate_limiter is not None:
            proceed = await rate_limiter.acquire(lane, shutdown_event, scope=scope)
            if not proceed:
                raise asyncio.CancelledError("Shutdown requested before external send")
        # Transactional pre-send authorization AFTER rate-limit wait, immediately before API call.
        await _authorize_and_mark_sending()
        try:
            response = await _call_with_timeout_and_lease(
                call_fn(),
                timeout_seconds=api_timeout,
                lease_seconds=lease_seconds,
                renew_fn=renew_fn,
            )
            return getattr(response, "message_id", None)
        except asyncio.CancelledError:
            # External send was already initiated (delivery_phase='sending'): preserve uncertain state
            # instead of resetting to 'claimed' so shutdown never causes blind duplicate resends.
            if job_id is not None and claim_token and hasattr(s.db, "outbox_result"):
                try:
                    await asyncio.wait_for(
                        asyncio.shield(
                            s.db.outbox_result(
                                job_id,
                                claim_token,
                                STATE_UNCERTAIN,
                                error="Worker cancelled after external send initiated; delivery outcome uncertain",
                            )
                        ),
                        timeout=3.0,
                    )
                except Exception:
                    # Leave delivery_phase='sending' so reap_expired_sending_jobs marks it uncertain.
                    pass
            raise
        except Exception as exc:
            if hasattr(exc, "retry_after") or is_topic_missing(exc) or is_permanent_error(exc):
                await _reset_phase()
                raise
            if is_ambiguous_send_error(exc):
                raise AmbiguousDeliveryError(sanitize_error(exc), cause=exc) from exc
            await _reset_phase()
            raise

    try:
        if direction == "customer":
            tid = row.get("topic_id")
            if not tid or row.get("topic_status") == "closed":
                if ensure_topic_fn is None:
                    raise RuntimeError("Support topic resolver is not configured")
                tid = await ensure_topic_fn(s, bot, uid)
                if not tid:
                    return DeliveryResult(DeliveryOutcome.SKIPPED, "customer_not_found")

            try:
                msg_id = await _execute_external_send(
                    lambda: bot.copy_message(
                        chat_id=s.cfg.group_id,
                        message_thread_id=int(tid),
                        from_chat_id=int(job["source_chat_id"]),
                        message_id=int(job["source_message_id"]),
                    ),
                    scope="group",
                )
            except TelegramError as exc:
                if is_topic_missing(exc) and ensure_topic_fn is not None:
                    recovered_tid = await ensure_topic_fn(s, bot, uid, force_recover=True)
                    if not recovered_tid:
                        return DeliveryResult(DeliveryOutcome.SKIPPED, "customer_not_found")
                    msg_id = await _execute_external_send(
                        lambda: bot.copy_message(
                            chat_id=s.cfg.group_id,
                            message_thread_id=int(recovered_tid),
                            from_chat_id=int(job["source_chat_id"]),
                            message_id=int(job["source_message_id"]),
                        ),
                        scope="group",
                    )
                else:
                    raise
            return DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=msg_id)

        if direction == "staff":
            msg_id = await _execute_external_send(
                lambda: bot.copy_message(
                    chat_id=uid,
                    from_chat_id=int(job["source_chat_id"]),
                    message_id=int(job["source_message_id"]),
                ),
                scope="private",
            )
            return DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=msg_id)

        if direction == "shortcut":
            msg_id = await _execute_external_send(
                lambda: bot.send_message(chat_id=uid, text=job["body"]),
                scope="private",
            )
            return DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=msg_id)

        if direction == "broadcast":
            text = clean_broadcast_body(job["body"])
            msg_id = await _execute_external_send(
                lambda: bot.send_message(chat_id=uid, text=text),
                scope="private",
            )
            return DeliveryResult(DeliveryOutcome.SENT, telegram_message_id=msg_id)

        raise ValueError(f"Unsupported outbox direction: {direction}")
    except _PreSendSkipped as skipped:
        return DeliveryResult(
            DeliveryOutcome.SKIPPED,
            skipped.reason,
            already_recorded=skipped.already_recorded,
        )


async def _notify_staff_topic_best_effort(application, s, uid: int, text: str) -> None:
    try:
        row = await s.db.user(uid)
        if row and row.get("topic_id") and row.get("topic_status") != "closed":
            await asyncio.wait_for(
                application.bot.send_message(
                    chat_id=s.cfg.group_id,
                    message_thread_id=int(row["topic_id"]),
                    text=text[:3900],
                ),
                timeout=float(getattr(s.cfg, "telegram_api_call_timeout", 30.0)),
            )
    except Exception:
        pass


async def _notify_customer_failure_best_effort(application, s, uid: int, *, source_missing: bool = False) -> None:
    try:
        notice = (
            "⚠️ Your earlier message could not be delivered because the original message was deleted or became inaccessible. Please send it again."
            if source_missing
            else "⚠️ Your earlier message could not reach support. Please send it again."
        )
        await asyncio.wait_for(
            application.bot.send_message(chat_id=uid, text=notice),
            timeout=float(getattr(s.cfg, "telegram_api_call_timeout", 30.0)),
        )
    except Exception:
        pass


async def _reap_and_surface_uncertain_support(application, s) -> None:
    if not hasattr(s.db, "reap_expired_sending_jobs"):
        return
    try:
        reaped = await s.db.reap_expired_sending_jobs(SUPPORT_DIRECTIONS)
    except Exception as exc:
        log.warning("worker_iteration_failed worker=support phase=reap error=%s", sanitize_error(exc))
        return
    for item in reaped:
        log.warning(
            "support_delivery_uncertain job_id=%s direction=%s reason=lease_expired_during_send",
            item["id"],
            item["direction"],
        )
        await _notify_staff_topic_best_effort(
            application,
            s,
            int(item["user_id"]),
            (
                f"⚠️ Delivery outcome uncertain for support job #{item['id']} ({item['direction']}): "
                "worker lease expired after send started. Review with /uncertain or /resolvejob."
            ),
        )


async def support_worker(application, s, *, ensure_topic_fn=None) -> None:
    """Dedicated customer support lane processing ONLY customer, staff, and shortcut jobs."""
    worker_name = "support"
    tracker = getattr(s, "worker_tracker", None)
    rate_limiter = getattr(s, "rate_limiter", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    lease_seconds = int(getattr(s.cfg, "delivery_lease_seconds", 120))
    last_hb = 0.0
    last_reap = 0.0

    if tracker:
        tracker.mark_state(worker_name, "running")
    log.info("worker_heartbeat worker=%s status=started", worker_name)

    try:
        while not (shutdown_event and shutdown_event.is_set()):
            now_mono = time.monotonic()
            if now_mono - last_hb >= _HEARTBEAT_INTERVAL_SECONDS:
                last_hb = now_mono
                if tracker:
                    tracker.heartbeat(worker_name)
                log.info("worker_heartbeat worker=%s status=running", worker_name)
            if now_mono - last_reap >= 30.0:
                last_reap = now_mono
                await _reap_and_surface_uncertain_support(application, s)

            try:
                # Clear before claim to prevent lost wake-up signals.
                s.support_wakeup.clear()
                job = await s.db.outbox_claim(SUPPORT_DIRECTIONS, lease_seconds=lease_seconds)
                if job is None:
                    await _wait_for_wakeup(s.support_wakeup, shutdown_event, timeout=1.0)
                    continue

                job_id = int(job["id"])
                claim_token = job["claim_token"]
                direction = job["direction"]
                attempt = int(job.get("attempts") or 1)
                uid = int(job["user_id"])
                started_mono = time.monotonic()
                if tracker:
                    tracker.set_in_flight(worker_name, job_id)

                try:
                    result = await deliver_job(
                        application,
                        s,
                        job,
                        ensure_topic_fn=ensure_topic_fn,
                    )
                except ClaimLostError as exc:
                    log.warning(
                        "support_delivery_uncertain job_id=%s direction=%s error=%s",
                        job_id,
                        direction,
                        sanitize_error(exc),
                    )
                except RetryAfter as exc:
                    delay = retry_after_seconds(exc.retry_after)
                    if rate_limiter:
                        scope = "group" if direction == "customer" else "private"
                        rate_limiter.note_retry_after(delay, scope=scope)
                    log.warning(
                        "telegram_rate_limited worker=%s job_id=%s direction=%s attempt=%d retry_seconds=%d",
                        worker_name,
                        job_id,
                        direction,
                        attempt,
                        delay,
                    )
                    if attempt >= s.cfg.max_delivery_attempts:
                        reason = f"Rate limit retries exhausted after {attempt} attempts: {sanitize_error(exc)}"
                        await s.db.outbox_result(job_id, claim_token, STATE_DEAD, error=reason)
                        log.warning(
                            "support_delivery_failed job_id=%s direction=%s attempt=%d error_class=rate_limit_exhausted error=%s",
                            job_id,
                            direction,
                            attempt,
                            reason,
                        )
                        if direction == "customer":
                            await _notify_customer_failure_best_effort(application, s, uid)
                        await _notify_staff_topic_best_effort(
                            application,
                            s,
                            uid,
                            (
                                f"⚠️ Support job #{job_id} ({direction}) failed after {attempt} rate-limited attempts. "
                                f"Preserved for staff review (/uncertain or /resolvejob {job_id} retry|dismiss)."
                            ),
                        )
                    else:
                        await s.db.outbox_result(
                            job_id,
                            claim_token,
                            "retry",
                            error=sanitize_error(exc),
                            retry_seconds=delay,
                        )
                        log.info(
                            "support_delivery_retry job_id=%s direction=%s attempt=%d retry_seconds=%d error_class=rate_limit",
                            job_id,
                            direction,
                            attempt,
                            delay,
                        )
                except AmbiguousDeliveryError as exc:
                    if rate_limiter:
                        rate_limiter.note_issue("timeouts")
                    err_text = sanitize_error(exc)
                    await s.db.outbox_result(job_id, claim_token, STATE_UNCERTAIN, error=err_text)
                    log.warning(
                        "support_delivery_uncertain job_id=%s direction=%s attempt=%d error=%s",
                        job_id,
                        direction,
                        attempt,
                        err_text,
                    )
                    await _notify_staff_topic_best_effort(
                        application,
                        s,
                        uid,
                        (
                            f"⚠️ Uncertain delivery for support job #{job_id} ({direction}): {err_text}\n"
                            f"Review with /uncertain or resolve with /resolvejob {job_id} retry|dismiss."
                        ),
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if rate_limiter:
                        rate_limiter.note_error(exc)
                    err_class = classify_telegram_error(exc)
                    err_text = sanitize_error(exc)
                    permanent = is_permanent_error(exc)
                    if permanent or attempt >= s.cfg.max_delivery_attempts:
                        await s.db.outbox_result(job_id, claim_token, STATE_DEAD, error=err_text)
                        log.warning(
                            "support_delivery_failed job_id=%s direction=%s attempt=%d error_class=%s error=%s",
                            job_id,
                            direction,
                            attempt,
                            err_class,
                            err_text,
                        )
                        if direction == "customer":
                            await _notify_customer_failure_best_effort(
                                application,
                                s,
                                uid,
                                source_missing=is_source_message_missing(exc),
                            )
                        else:
                            if is_unreachable_player(exc):
                                try:
                                    await s.db.mark_bot_blocked(uid, True)
                                except Exception:
                                    pass
                            await _notify_staff_topic_best_effort(
                                application,
                                s,
                                uid,
                                f"⚠️ Delivery failed for support job #{job_id} ({direction}, {err_class}): {err_text[:180]}",
                            )
                    else:
                        delay = retry_delay(attempt)
                        await s.db.outbox_result(
                            job_id,
                            claim_token,
                            "retry",
                            error=err_text,
                            retry_seconds=delay,
                        )
                        log.warning(
                            "support_delivery_retry job_id=%s direction=%s attempt=%d retry_seconds=%d error_class=%s error=%s",
                            job_id,
                            direction,
                            attempt,
                            delay,
                            err_class,
                            err_text,
                        )
                else:
                    duration_ms = int((time.monotonic() - started_mono) * 1000)
                    queue_wait_ms = -1
                    created_at = job.get("created_at")
                    first_attempt_at = job.get("first_attempt_at")
                    if created_at is not None and first_attempt_at is not None:
                        queue_wait_ms = max(0, int((first_attempt_at - created_at).total_seconds() * 1000))

                    if result.outcome == DeliveryOutcome.SKIPPED:
                        if not result.already_recorded:
                            await s.db.outbox_result(
                                job_id,
                                claim_token,
                                STATE_SKIPPED,
                                skip_reason=result.reason,
                            )
                        log.info(
                            "support_delivery_completed job_id=%s direction=%s outcome=skipped skip_reason=%s queue_wait_ms=%d delivery_duration_ms=%d",
                            job_id,
                            direction,
                            result.reason,
                            queue_wait_ms,
                            duration_ms,
                        )
                    else:
                        owned = await s.db.outbox_result(
                            job_id,
                            claim_token,
                            STATE_SENT,
                            telegram_message_id=result.telegram_message_id,
                        )
                        if not owned:
                            log.warning(
                                "support_delivery_uncertain job_id=%s direction=%s reason=claim_lost_after_send telegram_message_id=%s",
                                job_id,
                                direction,
                                result.telegram_message_id,
                            )
                        else:
                            if tracker:
                                tracker.mark_success(worker_name, is_support=True)
                            log.info(
                                "support_delivery_completed job_id=%s direction=%s outcome=sent telegram_message_id=%s queue_wait_ms=%d delivery_duration_ms=%d",
                                job_id,
                                direction,
                                result.telegram_message_id,
                                queue_wait_ms,
                                duration_ms,
                            )
                finally:
                    if tracker:
                        tracker.set_in_flight(worker_name, None)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if tracker:
                    tracker.mark_error(worker_name)
                log.error(
                    "worker_iteration_failed worker=%s type=%s error=%s",
                    worker_name,
                    type(exc).__name__,
                    sanitize_error(exc),
                )
                await _interruptible_sleep(2.0, shutdown_event)
    finally:
        if tracker:
            tracker.mark_state(worker_name, "stopped")
        log.info("worker_heartbeat worker=%s status=stopped", worker_name)


async def notification_worker(application, s) -> None:
    """Dedicated bulk notification lane processing ONLY broadcast jobs and parent reconciliation."""
    worker_name = "notification"
    tracker = getattr(s, "worker_tracker", None)
    rate_limiter = getattr(s, "rate_limiter", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    lease_seconds = int(getattr(s.cfg, "delivery_lease_seconds", 120))
    reconcile_interval = float(getattr(s.cfg, "reconcile_interval", 60.0))
    last_hb = 0.0
    last_reconcile = 0.0

    if tracker:
        tracker.mark_state(worker_name, "running")
    log.info("worker_heartbeat worker=%s status=started", worker_name)

    try:
        while not (shutdown_event and shutdown_event.is_set()):
            now_mono = time.monotonic()
            if now_mono - last_hb >= _HEARTBEAT_INTERVAL_SECONDS:
                last_hb = now_mono
                if tracker:
                    tracker.heartbeat(worker_name)
                log.info("worker_heartbeat worker=%s status=running", worker_name)

            if now_mono - last_reconcile >= reconcile_interval:
                last_reconcile = now_mono
                try:
                    if hasattr(s.db, "reap_expired_sending_jobs"):
                        reaped = await s.db.reap_expired_sending_jobs(NOTIFICATION_DIRECTIONS)
                        for item in reaped:
                            log.warning(
                                "support_delivery_uncertain job_id=%s direction=broadcast broadcast_id=%s reason=lease_expired_during_send",
                                item["id"],
                                item.get("broadcast_id"),
                            )
                    if hasattr(s.db, "reconcile_open_broadcasts"):
                        await s.db.reconcile_open_broadcasts()
                except Exception as exc:
                    log.warning(
                        "worker_iteration_failed worker=%s phase=reconcile error=%s",
                        worker_name,
                        sanitize_error(exc),
                    )

            try:
                s.broadcast_wakeup.clear()
                job = await s.db.outbox_claim(NOTIFICATION_DIRECTIONS, lease_seconds=lease_seconds)
                if job is None:
                    await _wait_for_wakeup(s.broadcast_wakeup, shutdown_event, timeout=1.5)
                    continue

                job_id = int(job["id"])
                claim_token = job["claim_token"]
                broadcast_id = job.get("broadcast_id")
                attempt = int(job.get("attempts") or 1)
                uid = int(job["user_id"])
                if tracker:
                    tracker.set_in_flight(worker_name, job_id)

                try:
                    result = await deliver_job(application, s, job)
                except ClaimLostError as exc:
                    log.warning(
                        "support_delivery_uncertain job_id=%s direction=broadcast broadcast_id=%s error=%s",
                        job_id,
                        broadcast_id,
                        sanitize_error(exc),
                    )
                except RetryAfter as exc:
                    delay = retry_after_seconds(exc.retry_after)
                    if rate_limiter:
                        rate_limiter.note_retry_after(delay, scope="private")
                    log.warning(
                        "telegram_rate_limited worker=%s job_id=%s broadcast_id=%s attempt=%d retry_seconds=%d",
                        worker_name,
                        job_id,
                        broadcast_id,
                        attempt,
                        delay,
                    )
                    if attempt >= s.cfg.max_delivery_attempts:
                        reason = f"Rate limit retries exhausted after {attempt} attempts: {sanitize_error(exc)}"
                        await s.db.outbox_result(job_id, claim_token, STATE_DEAD, error=reason)
                        log.warning(
                            "notification_delivery_failed job_id=%s broadcast_id=%s attempt=%d error_class=rate_limit_exhausted error=%s",
                            job_id,
                            broadcast_id,
                            attempt,
                            reason,
                        )
                    else:
                        await s.db.outbox_result(
                            job_id,
                            claim_token,
                            "retry",
                            error=sanitize_error(exc),
                            retry_seconds=delay,
                        )
                except AmbiguousDeliveryError as exc:
                    # NEVER automatically resend uncertain bulk notifications.
                    if rate_limiter:
                        rate_limiter.note_issue("timeouts")
                    err_text = sanitize_error(exc)
                    await s.db.outbox_result(job_id, claim_token, STATE_UNCERTAIN, error=err_text)
                    log.warning(
                        "support_delivery_uncertain job_id=%s direction=broadcast broadcast_id=%s attempt=%d error=%s",
                        job_id,
                        broadcast_id,
                        attempt,
                        err_text,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if rate_limiter:
                        rate_limiter.note_error(exc)
                    err_class = classify_telegram_error(exc)
                    err_text = sanitize_error(exc)
                    permanent = is_permanent_error(exc)
                    if is_unreachable_player(exc):
                        try:
                            await s.db.mark_bot_blocked(uid, True)
                        except Exception as mark_exc:
                            log.warning(
                                "worker_iteration_failed worker=%s phase=mark_bot_blocked job_id=%s error=%s",
                                worker_name,
                                job_id,
                                sanitize_error(mark_exc),
                            )
                    if permanent or attempt >= s.cfg.max_delivery_attempts:
                        await s.db.outbox_result(job_id, claim_token, STATE_DEAD, error=err_text)
                        log.warning(
                            "notification_delivery_failed job_id=%s broadcast_id=%s attempt=%d error_class=%s error=%s",
                            job_id,
                            broadcast_id,
                            attempt,
                            err_class,
                            err_text,
                        )
                    else:
                        delay = retry_delay(attempt)
                        await s.db.outbox_result(
                            job_id,
                            claim_token,
                            "retry",
                            error=err_text,
                            retry_seconds=delay,
                        )
                else:
                    if result.outcome == DeliveryOutcome.SKIPPED:
                        if not result.already_recorded:
                            await s.db.outbox_result(
                                job_id,
                                claim_token,
                                STATE_SKIPPED,
                                skip_reason=result.reason,
                            )
                        log.info(
                            "notification_delivery_skipped job_id=%s broadcast_id=%s skip_reason=%s",
                            job_id,
                            broadcast_id,
                            result.reason,
                        )
                    else:
                        owned = await s.db.outbox_result(
                            job_id,
                            claim_token,
                            STATE_SENT,
                            telegram_message_id=result.telegram_message_id,
                        )
                        if owned:
                            if tracker:
                                tracker.mark_success(worker_name)
                            if hasattr(s, "mirror_wakeup"):
                                s.mirror_wakeup.set()
                        else:
                            log.warning(
                                "support_delivery_uncertain job_id=%s direction=broadcast broadcast_id=%s reason=claim_lost_after_send",
                                job_id,
                                broadcast_id,
                            )
                finally:
                    if tracker:
                        tracker.set_in_flight(worker_name, None)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if tracker:
                    tracker.mark_error(worker_name)
                log.error(
                    "worker_iteration_failed worker=%s type=%s error=%s",
                    worker_name,
                    type(exc).__name__,
                    sanitize_error(exc),
                )
                await _interruptible_sleep(2.0, shutdown_event)
    finally:
        if tracker:
            tracker.mark_state(worker_name, "stopped")
        log.info("worker_heartbeat worker=%s status=stopped", worker_name)


async def mirror_one_broadcast(application, s) -> bool:
    """Process one durable staff-topic broadcast mirror without ever resending to customers."""
    lease_seconds = int(getattr(s.cfg, "delivery_lease_seconds", 120))
    api_timeout = float(getattr(s.cfg, "telegram_api_call_timeout", 30.0))
    rate_limiter = getattr(s, "rate_limiter", None)
    shutdown_event = getattr(s, "shutdown_event", None)

    try:
        job = await s.db.outbox_claim_mirror(lease_seconds=lease_seconds)
    except TypeError:
        job = await s.db.outbox_claim_mirror()
    if job is None:
        return False

    job_id = int(job["id"])
    claim_token = job.get("claim_token")
    attempt = int(job.get("attempts") or 1)

    # Pre-send skip checks: never reopen closed topics or recreate deleted topics for mirrors.
    if "existing_user_id" in job and job.get("existing_user_id") is None:
        await s.db.outbox_mirror_result(
            job_id, claim_token, STATE_SKIPPED, skip_reason=MIRROR_SKIP_CUSTOMER_DELETED
        )
        log.info("staff_mirror_skipped job_id=%s skip_reason=%s", job_id, MIRROR_SKIP_CUSTOMER_DELETED)
        return True

    if job.get("is_blocked"):
        await s.db.outbox_mirror_result(
            job_id, claim_token, STATE_SKIPPED, skip_reason=MIRROR_SKIP_CUSTOMER_BLOCKED
        )
        log.info("staff_mirror_skipped job_id=%s skip_reason=%s", job_id, MIRROR_SKIP_CUSTOMER_BLOCKED)
        return True

    if not job.get("topic_id"):
        await s.db.outbox_mirror_result(
            job_id, claim_token, STATE_SKIPPED, skip_reason=MIRROR_SKIP_TOPIC_MISSING
        )
        log.info("staff_mirror_skipped job_id=%s skip_reason=%s", job_id, MIRROR_SKIP_TOPIC_MISSING)
        return True

    if job.get("topic_status") == "closed":
        await s.db.outbox_mirror_result(
            job_id, claim_token, STATE_SKIPPED, skip_reason=MIRROR_SKIP_TOPIC_CLOSED
        )
        log.info("staff_mirror_skipped job_id=%s skip_reason=%s", job_id, MIRROR_SKIP_TOPIC_CLOSED)
        return True

    if rate_limiter is not None:
        proceed = await rate_limiter.acquire("mirror", shutdown_event, scope="group")
        if not proceed:
            return False

    if claim_token and hasattr(s.db, "outbox_mirror_mark_sending"):
        owned = await s.db.outbox_mirror_mark_sending(job_id, claim_token, lease_seconds=lease_seconds)
        if not owned:
            return True

    text = ("📢 BROADCAST SENT\n\n" + clean_broadcast_body(job.get("body")))[:4000]
    try:
        response = await asyncio.wait_for(
            application.bot.send_message(
                chat_id=s.cfg.group_id,
                message_thread_id=int(job["topic_id"]),
                text=text,
                disable_notification=True,
            ),
            timeout=api_timeout,
        )
    except RetryAfter as exc:
        delay = retry_after_seconds(exc.retry_after)
        if rate_limiter:
            rate_limiter.note_retry_after(delay, scope="group")
        log.warning(
            "telegram_rate_limited worker=mirror job_id=%s attempt=%d retry_seconds=%d",
            job_id,
            attempt,
            delay,
        )
        if attempt >= s.cfg.max_delivery_attempts:
            reason = f"Rate limit retries exhausted after {attempt} attempts: {sanitize_error(exc)}"
            await s.db.outbox_mirror_result(job_id, claim_token, STATE_DEAD, error=reason)
            log.warning(
                "staff_mirror_failed job_id=%s attempt=%d error_class=rate_limit_exhausted error=%s",
                job_id,
                attempt,
                reason,
            )
        else:
            await s.db.outbox_mirror_result(
                job_id, claim_token, "retry", error=sanitize_error(exc), retry_seconds=delay
            )
    except Exception as exc:
        if rate_limiter:
            rate_limiter.note_error(exc)
        err_text = sanitize_error(exc)
        if is_topic_closed(exc):
            await s.db.outbox_mirror_result(
                job_id,
                claim_token,
                STATE_SKIPPED,
                error=err_text,
                skip_reason=MIRROR_SKIP_TOPIC_CLOSED,
            )
            log.info("staff_mirror_skipped job_id=%s skip_reason=%s", job_id, MIRROR_SKIP_TOPIC_CLOSED)
        elif is_topic_definitively_missing(exc):
            await s.db.outbox_mirror_result(
                job_id,
                claim_token,
                STATE_SKIPPED,
                error=err_text,
                skip_reason=MIRROR_SKIP_TOPIC_MISSING,
            )
            log.info("staff_mirror_skipped job_id=%s skip_reason=%s", job_id, MIRROR_SKIP_TOPIC_MISSING)
        elif is_ambiguous_send_error(exc):
            await s.db.outbox_mirror_result(job_id, claim_token, STATE_UNCERTAIN, error=err_text)
            log.warning("staff_mirror_failed job_id=%s outcome=uncertain error=%s", job_id, err_text)
        else:
            permanent = is_permanent_error(exc)
            if permanent or attempt >= s.cfg.max_delivery_attempts:
                await s.db.outbox_mirror_result(job_id, claim_token, STATE_DEAD, error=err_text)
                log.warning(
                    "staff_mirror_failed job_id=%s attempt=%d error_class=%s error=%s",
                    job_id,
                    attempt,
                    classify_telegram_error(exc),
                    err_text,
                )
            else:
                delay = retry_delay(attempt)
                await s.db.outbox_mirror_result(
                    job_id, claim_token, "retry", error=err_text, retry_seconds=delay
                )
    else:
        msg_id = getattr(response, "message_id", None)
        await s.db.outbox_mirror_result(
            job_id, claim_token, STATE_SENT, telegram_message_id=msg_id
        )
    return True


async def mirror_worker(application, s) -> None:
    """Dedicated staff-topic mirror lane completely decoupled from customer support."""
    worker_name = "mirror"
    tracker = getattr(s, "worker_tracker", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    last_hb = 0.0
    last_reap = 0.0

    if tracker:
        tracker.mark_state(worker_name, "running")
    log.info("worker_heartbeat worker=%s status=started", worker_name)

    try:
        while not (shutdown_event and shutdown_event.is_set()):
            now_mono = time.monotonic()
            if now_mono - last_hb >= _HEARTBEAT_INTERVAL_SECONDS:
                last_hb = now_mono
                if tracker:
                    tracker.heartbeat(worker_name)
                log.info("worker_heartbeat worker=%s status=running", worker_name)
            if now_mono - last_reap >= 60.0:
                last_reap = now_mono
                if hasattr(s.db, "reap_expired_sending_mirrors"):
                    try:
                        await s.db.reap_expired_sending_mirrors()
                    except Exception as exc:
                        log.warning("worker_iteration_failed worker=%s phase=reap error=%s", worker_name, sanitize_error(exc))

            try:
                s.mirror_wakeup.clear()
                did_work = await mirror_one_broadcast(application, s)
                if did_work:
                    if tracker:
                        tracker.mark_success(worker_name)
                    continue
                await _wait_for_wakeup(s.mirror_wakeup, shutdown_event, timeout=2.0)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if tracker:
                    tracker.mark_error(worker_name)
                log.error(
                    "worker_iteration_failed worker=%s type=%s error=%s",
                    worker_name,
                    type(exc).__name__,
                    sanitize_error(exc),
                )
                await _interruptible_sleep(2.0, shutdown_event)
    finally:
        if tracker:
            tracker.mark_state(worker_name, "stopped")
        log.info("worker_heartbeat worker=%s status=stopped", worker_name)


async def profile_worker(application, s, *, refresh_profile_fn) -> None:
    """Background profile maintenance lane so profile pins/edits never delay support delivery."""
    worker_name = "profile"
    tracker = getattr(s, "worker_tracker", None)
    rate_limiter = getattr(s, "rate_limiter", None)
    shutdown_event = getattr(s, "shutdown_event", None)
    last_hb = 0.0

    if tracker:
        tracker.mark_state(worker_name, "running")
    log.info("worker_heartbeat worker=%s status=started", worker_name)

    try:
        while not (shutdown_event and shutdown_event.is_set()):
            now_mono = time.monotonic()
            if now_mono - last_hb >= _HEARTBEAT_INTERVAL_SECONDS:
                last_hb = now_mono
                if tracker:
                    tracker.heartbeat(worker_name)
                log.info("worker_heartbeat worker=%s status=running", worker_name)

            try:
                s.profile_wakeup.clear()
                item = await s.db.profile_queue_claim()
                if item is None:
                    await _wait_for_wakeup(s.profile_wakeup, shutdown_event, timeout=3.0)
                    continue

                uid = int(item["user_id"])
                attempt = int(item.get("attempts") or 1)
                generation = item.get("generation")
                if tracker:
                    tracker.set_in_flight(worker_name, uid)

                async def _done():
                    try:
                        return await s.db.profile_queue_done(uid, generation=generation)
                    except TypeError:
                        return await s.db.profile_queue_done(uid)

                async def _retry(delay_s, err_msg):
                    try:
                        return await s.db.profile_queue_retry(uid, delay_s, err_msg, generation=generation)
                    except TypeError:
                        return await s.db.profile_queue_retry(uid, delay_s, err_msg)

                try:
                    if rate_limiter is not None:
                        proceed = await rate_limiter.acquire("profile", shutdown_event, scope="group")
                        if not proceed:
                            break
                    retry_after = await refresh_profile_fn(s, application.bot, uid)
                    if retry_after:
                        if attempt >= s.cfg.max_delivery_attempts:
                            log.warning(
                                "worker_iteration_failed worker=%s attempt=%d reason=retry_limit_exhausted",
                                worker_name,
                                attempt,
                            )
                            deleted = await _done()
                            if deleted is False:
                                s.profile_wakeup.set()
                        else:
                            updated = await _retry(retry_after, "Deferred profile refresh")
                            if updated is False:
                                s.profile_wakeup.set()
                    else:
                        deleted = await _done()
                        if deleted is False:
                            # A newer generation arrived during refresh; wake immediately.
                            s.profile_wakeup.set()
                        if tracker:
                            tracker.mark_success(worker_name)
                except RetryAfter as exc:
                    delay = retry_after_seconds(exc.retry_after)
                    if rate_limiter:
                        rate_limiter.note_retry_after(delay, scope="group")
                    log.warning(
                        "telegram_rate_limited worker=%s attempt=%d retry_seconds=%d",
                        worker_name,
                        attempt,
                        delay,
                    )
                    if attempt >= s.cfg.max_delivery_attempts:
                        log.warning(
                            "worker_iteration_failed worker=%s attempt=%d reason=rate_limit_exhausted",
                            worker_name,
                            attempt,
                        )
                        deleted = await _done()
                        if deleted is False:
                            s.profile_wakeup.set()
                    else:
                        updated = await _retry(delay, sanitize_error(exc))
                        if updated is False:
                            s.profile_wakeup.set()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if rate_limiter:
                        rate_limiter.note_error(exc)
                    if attempt >= s.cfg.max_delivery_attempts or is_permanent_error(exc):
                        deleted = await _done()
                        if deleted is False:
                            s.profile_wakeup.set()
                    else:
                        updated = await _retry(retry_delay(attempt), sanitize_error(exc))
                        if updated is False:
                            s.profile_wakeup.set()
                    log.warning(
                        "worker_iteration_failed worker=%s attempt=%d error=%s",
                        worker_name,
                        attempt,
                        sanitize_error(exc),
                    )
                finally:
                    if tracker:
                        tracker.set_in_flight(worker_name, None)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if tracker:
                    tracker.mark_error(worker_name)
                log.error(
                    "worker_iteration_failed worker=%s type=%s error=%s",
                    worker_name,
                    type(exc).__name__,
                    sanitize_error(exc),
                )
                await _interruptible_sleep(2.0, shutdown_event)
    finally:
        if tracker:
            tracker.mark_state(worker_name, "stopped")
        log.info("worker_heartbeat worker=%s status=stopped", worker_name)
