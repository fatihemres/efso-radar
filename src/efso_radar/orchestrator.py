"""Orchestrator for Efso Radar.

Coordinates news discovery, multi-level deduplication, AI editorial evaluation,
notification dispatch, and persistent state management with strict concurrency
and idempotency controls.
"""
from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timedelta
from typing import Callable, NamedTuple, Optional

from efso_radar.ai.client import (
    AIEvaluationError,
    AIEditorialEngine,
    GeminiEditorialEngine,
    detect_sensitive_health_content,
    detect_sensitive_tragedy_content,
)
from efso_radar.config import Settings
from efso_radar.deduplication.engine import DeduplicationEngine
from efso_radar.domain import (
    Article,
    DeliveryStatus,
    EditorialAssessment,
    EditorialDisposition,
    EditorialKind,
    NotificationRecord,
    Story,
    StoryUpdate,
    SuggestedFormat,
    StoryCategory,
    TelegramNotificationCategory,
    VerificationStatus,
    utc_now,
)
from efso_radar.notifications.base import NotificationChannel
from efso_radar.notifications.formatters import (
    compute_stable_digest_identity,
    format_telegram_alert,
    format_telegram_breaking,
    format_telegram_digest,
    format_telegram_sensitive_review,
    format_telegram_verification_hold,
)
from efso_radar.notifications.telegram import (
    TelegramDispatchOutcome,
    TelegramNotificationChannel,
    sanitize_telegram_text,
)
from efso_radar.repositories.base import StateRepository
from efso_radar.repositories.sqlite import SqliteStateRepository
from efso_radar.sources.base import NewsSource
from efso_radar.sources.google_news import GoogleNewsSource
from efso_radar.sources.models import DiscoveryMetrics
from efso_radar.sources.multi_source import MultiSourceDiscoveryEngine

logger = logging.getLogger("efso-radar.orchestrator")


class RadarRunResult(NamedTuple):
    success: bool
    sources_succeeded: int
    articles_collected: int
    candidates_evaluated: int
    picks_approved: int
    notifications_dispatched: int
    dry_run: bool
    duration_seconds: float
    message: str = ""
    discovery_metrics: Optional[DiscoveryMetrics] = None


class RadarOrchestrator:
    """Central pipeline coordinator for Efso Radar."""

    def __init__(
        self,
        settings: Settings,
        repository: Optional[StateRepository] = None,
        source: Optional[NewsSource] = None,
        ai_engine: Optional[AIEditorialEngine] = None,
        notifier: Optional[NotificationChannel] = None,
        clock: Optional[Callable[[], datetime]] = None,
    ):
        self.settings = settings
        self._clock = clock
        if repository is not None:
            self.repository = repository
        elif settings.storage_mode in ("turso", "cloud"):
            has_url = bool(settings.turso_database_url and settings.turso_database_url.strip())
            has_token = bool(settings.turso_auth_token and settings.turso_auth_token.strip())
            if not (has_url and has_token):
                raise ValueError(
                    "Cloud storage mode enabled (EFSO_STORAGE_MODE=turso) but Turso configuration is missing or incomplete. "
                    "Both TURSO_DATABASE_URL and TURSO_AUTH_TOKEN must be provided."
                )
            from efso_radar.repositories.turso import TursoStateRepository
            self.repository = TursoStateRepository(
                database_url=settings.turso_database_url,
                auth_token=settings.turso_auth_token,
            )
        elif settings.storage_mode == "auto":
            has_url = bool(settings.turso_database_url and settings.turso_database_url.strip())
            has_token = bool(settings.turso_auth_token and settings.turso_auth_token.strip())
            if has_url != has_token:
                raise ValueError(
                    "Partial Turso configuration detected: both TURSO_DATABASE_URL and TURSO_AUTH_TOKEN "
                    "must be provided together, or neither."
                )
            if has_url and has_token:
                from efso_radar.repositories.turso import TursoStateRepository
                self.repository = TursoStateRepository(
                    database_url=settings.turso_database_url,
                    auth_token=settings.turso_auth_token,
                )
            else:
                self.repository = SqliteStateRepository(settings.sqlite_db_path)
        else:
            self.repository = SqliteStateRepository(settings.sqlite_db_path)

        self.source = source or MultiSourceDiscoveryEngine(include_google_news=True)
        self.ai_engine = ai_engine or GeminiEditorialEngine(settings, repository=self.repository)
        self.notifier = notifier or TelegramNotificationChannel(settings, repository=self.repository)
        self.deduper = DeduplicationEngine(self.repository)

    def _current_time(self, base_now: datetime, base_monotonic: float) -> datetime:
        """Return actual current time using injectable clock when supplied or elapsed monotonic offset."""
        if self._clock is not None:
            return self._clock()
        elapsed = max(0.0, time.monotonic() - base_monotonic)
        return base_now + timedelta(seconds=elapsed)

    def run_scan_only(
        self,
        dry_run: bool = False,
        worker_id: Optional[str] = None,
        now: Optional[datetime] = None,
        run_id: Optional[str] = None,
    ) -> RadarRunResult:
        """Execute RSS discovery, deduplication, and durable backlog persistence without calling Gemini."""
        return self.run(dry_run=dry_run, worker_id=worker_id, now=now, scan_only=True, run_id=run_id)

    def is_digest_due(self, now: Optional[datetime] = None) -> bool:
        """Check if enough time has elapsed since the last consolidated digest delivery."""
        ref_now = now or utc_now()
        last_sent = self.repository.get_last_digest_sent_at()
        if last_sent is None:
            return True
        elapsed_minutes = (ref_now - last_sent).total_seconds() / 60.0
        return elapsed_minutes >= self.settings.digest_interval_minutes

    def flush_due_digest(
        self,
        dry_run: bool = False,
        now: Optional[datetime] = None,
        force: bool = False,
    ) -> int:
        """Flush queued digest notifications into a consolidated Telegram digest if due and outside quiet hours."""
        ref_now = now or utc_now()
        if self.settings.is_in_quiet_hours(ref_now):
            return 0
        if not force and not self.is_digest_due(ref_now):
            return 0

        sent_today = self.repository.get_daily_sent_message_count(now=ref_now)
        if sent_today >= self.settings.target_daily_telegram_messages:
            logger.info("Daily Telegram target (%d) reached; deferring queued digest to next window", self.settings.target_daily_telegram_messages)
            return 0

        queued = self.repository.get_queued_digest_notifications(
            max_age_hours=self.settings.effective_backlog_retention_hours(),
            now=ref_now,
        )
        if not queued:
            return 0

        batch = queued[: self.settings.max_items_per_digest]
        synthetic_assessments = [
            EditorialAssessment(
                article_ids=[q.story_id],
                score=q.score,
                kind=q.kind,
                headline_tr=q.headline_tr,
                cover_title_tr=q.headline_tr.upper()[:45],
                caption_idea_tr=q.message_text[:180] if q.message_text else q.headline_tr,
                why_efso_tr="Editoryal özet seçkisi",
                suggested_format=SuggestedFormat.POST,
                category=StoryCategory.YERLI,
            )
            for q in batch
        ]
        hours_label = max(1, self.settings.digest_interval_minutes // 60)
        digest_text = format_telegram_digest(
            synthetic_assessments,
            window_label=f"{hours_label} Saatlik Editoryal Özet",
        )

        stable_digest_id = compute_stable_digest_identity(synthetic_assessments)
        digest_notif_id = f"DIGEST-{stable_digest_id[:16]}"

        # External Delivery Activation Gate:
        # If running in dry_run mode, external delivery cannot occur.
        if dry_run:
            logger.info("Digest external delivery not active (dry_run=True); preserving queue")
            if hasattr(self.notifier, "send_digest_batch"):
                try:
                    self.notifier.send_digest_batch(
                        synthetic_assessments,
                        notification_id=digest_notif_id,
                        window_label=f"{hours_label} Saatlik Editoryal Özet",
                        dry_run=True,
                        now=ref_now,
                    )
                except Exception as preview_err:
                    logger.debug("Digest preview generation exception: %s", preview_err)
            return 0

        # When Telegram delivery is disabled for Telegram notification channels,
        # external delivery must never occur and queued records must remain untouched.
        is_telegram_channel = (
            isinstance(self.notifier, TelegramNotificationChannel)
            or hasattr(self.notifier, "_dispatch_telegram")
            or self.notifier.__class__.__name__ == "TelegramNotificationChannel"
        )
        if is_telegram_channel and not self.settings.telegram_delivery_enabled:
            logger.info("Digest external delivery not active (telegram_delivery_enabled=False); preserving queue")
            if hasattr(self.notifier, "send_digest_batch"):
                try:
                    self.notifier.send_digest_batch(
                        synthetic_assessments,
                        notification_id=digest_notif_id,
                        window_label=f"{hours_label} Saatlik Editoryal Özet",
                        dry_run=True,
                        now=ref_now,
                    )
                except Exception as preview_err:
                    logger.debug("Digest preview generation exception: %s", preview_err)
            return 0

        # Live external delivery path
        res: Optional[NotificationRecord] = None
        delivery_attempted = False

        if hasattr(self.notifier, "send_digest_batch"):
            delivery_attempted = True
            res = self.notifier.send_digest_batch(
                synthetic_assessments,
                notification_id=digest_notif_id,
                window_label=f"{hours_label} Saatlik Editoryal Özet",
                dry_run=False,
                now=ref_now,
            )
        elif self.settings.telegram_bot_token and hasattr(self.notifier, "_dispatch_telegram"):
            target_chat = self.settings.telegram_primary_editor_chat_id or ""
            if not target_chat:
                logger.error("No PRIMARY_EDITOR chat ID configured for editorial digest dispatch; preserving queue")
                return 0
            delivery_attempted = True
            try:
                res = self.notifier._dispatch_telegram(
                    digest_notif_id,
                    batch[0].story_id,
                    None,
                    None,
                    digest_text,
                    ref_now,
                    target_chat,
                    TelegramNotificationCategory.EDITORIAL_DIGEST,
                    "TELEGRAM_DIGEST",
                )
            except TypeError:
                res = self.notifier._dispatch_telegram(
                    digest_notif_id,
                    batch[0].story_id,
                    None,
                    None,
                    digest_text,
                    ref_now,
                )

        # 1. No valid notifier dispatch path executed -> return safely and preserve queue
        if not delivery_attempted or res is None:
            logger.warning("No valid notifier dispatch path executed for editorial digest; preserving queue")
            return 0

        # 2. A preview must not be interpreted as confirmed external delivery
        if getattr(res, "is_preview", False):
            logger.info("Digest dispatch returned preview record; external delivery not confirmed, preserving queue")
            return 0

        dispatch_meta = (
            getattr(self.notifier, "last_dispatch_result", None)
            if isinstance(self.notifier, TelegramNotificationChannel)
            else None
        )
        matching_meta = (
            dispatch_meta
            if (dispatch_meta is not None and dispatch_meta.record.notification_id == res.notification_id)
            else None
        )

        if matching_meta is not None and matching_meta.outcome == TelegramDispatchOutcome.PREVIEW_ONLY:
            logger.info("Digest dispatch outcome is PREVIEW_ONLY; preserving queue")
            return 0

        if matching_meta is not None and matching_meta.outcome == TelegramDispatchOutcome.DUPLICATE_ALREADY_SENT:
            logger.info("Digest already confirmed delivered in outbox; reconciling queue without counting new dispatch")
            self.repository.mark_digest_notifications_dispatched(
                [q.notification_id for q in batch],
                delivered_at=ref_now,
            )
            return 0

        # 3. Never mark queued records as dispatched unless an actual delivery was durably confirmed as SENT
        if res.status != DeliveryStatus.SENT:
            logger.warning(
                "Digest delivery not confirmed as SENT (status=%s, error=%s); preserving queue",
                res.status,
                res.error_message,
            )
            return 0

        if matching_meta is not None and not (
            matching_meta.confirmed_new_delivery
            and matching_meta.outcome == TelegramDispatchOutcome.CONFIRMED_SENT
        ):
            logger.warning(
                "Digest dispatch not confirmed as new SENT delivery (outcome=%s); preserving queue",
                matching_meta.outcome.value,
            )
            return 0

        # 4. Durably transition queued notifications to dispatched
        self.repository.mark_digest_notifications_dispatched(
            [q.notification_id for q in batch],
            delivered_at=ref_now,
        )
        return 1

    @staticmethod
    def _resolve_held_notification_category(held: NotificationRecord) -> TelegramNotificationCategory:
        """Resolve notification category for a held notification without mutating persisted rows."""
        if held.category is not None:
            return held.category
        channel_upper = (held.channel or "").strip().upper()
        if channel_upper == "TELEGRAM_OPS":
            return TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT
        if channel_upper == "TELEGRAM_DIGEST":
            return TelegramNotificationCategory.EDITORIAL_DIGEST
        if channel_upper == "TELEGRAM_SENSITIVE_REVIEW":
            return TelegramNotificationCategory.SENSITIVE_EDITORIAL_REVIEW
        if channel_upper == "TELEGRAM_HOLD_VERIFICATION":
            return TelegramNotificationCategory.HOLD_FOR_VERIFICATION
        return TelegramNotificationCategory.VERIFIED_BREAKING

    def _resolve_live_held_target(
        self,
        category: TelegramNotificationCategory,
    ) -> tuple[bool, str, str]:
        """Check live held-notification dispatch eligibility and resolve an authorized recipient pre-claim."""
        if not (
            isinstance(self.notifier, TelegramNotificationChannel)
            or hasattr(self.notifier, "_dispatch_telegram")
        ):
            return False, "", "Notifier does not support live Telegram dispatch"

        if hasattr(self.notifier, "resolve_live_dispatch_target"):
            eligibility = self.notifier.resolve_live_dispatch_target(category)
            return eligibility.eligible, eligibility.chat_id, eligibility.reason

        if not self.settings.telegram_delivery_enabled:
            return False, "", "TELEGRAM_DELIVERY_ENABLED is False"
        token = (self.settings.telegram_bot_token or "").strip()
        if not token:
            return False, "", "TELEGRAM_BOT_TOKEN is not configured"
        if self.settings.storage_mode in ("turso", "cloud") and self.repository is None:
            return False, "", "Authoritative StateRepository is required in cloud storage mode"

        expected_role = (
            "ADMIN"
            if category == TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT
            else "PRIMARY_EDITOR"
        )
        recipients = [
            r
            for r in self.settings.get_recipients_for_category(category)
            if r.get("role") == expected_role
        ]
        if not recipients:
            return False, "", f"No authorized {expected_role} recipient configured or allowlisted"
        target_chat = str(recipients[0]["chat_id"]).strip()
        if not target_chat or not self.settings.is_chat_id_allowed(target_chat):
            return False, "", "Resolved recipient is not allowlisted"
        if self.settings.get_recipient_role(target_chat) != expected_role:
            return False, "", f"Resolved recipient does not hold role {expected_role}"
        return True, target_chat, ""

    @staticmethod
    def derive_effective_assessment(
        pick: EditorialAssessment,
        candidate_map: dict[str, Article],
    ) -> tuple[EditorialAssessment, bool, bool, bool, bool]:
        """Derive an authoritative, normalized EditorialAssessment and safety flags.

        Evaluates source grounding against candidate_map, detects sensitive tragedy
        or health content, checks for unknown article IDs or unverified statuses,
        and enforces safety precedence:
        - SENSITIVE_REVIEW > HOLD > NON_ALERTABLE (IGNORE / RESERVE / DUPLICATE) > normal publishable
        - If held or sensitive, is_publishable is ALWAYS False and disposition is
          SENSITIVE_REVIEW or HOLD.
        - If non-alertable (kind IGNORE/DUPLICATE, disposition IGNORE/RESERVE, or not is_publishable),
          is_publishable is ALWAYS False and disposition is IGNORE or RESERVE.
        - supporting_articles and source_urls are derived from authoritative candidate_map
          articles (using canonical_url or url priority) to prevent engine spoofing or
          leaking unvalidated candidate data.
        """
        auth_articles = [candidate_map[aid] for aid in pick.article_ids if aid in candidate_map]
        has_unknown_id = any(aid not in candidate_map for aid in pick.article_ids) or not auth_articles
        engine_supporting = list(getattr(pick, "supporting_articles", []))
        # Always inspect authoritative candidate_map source text IN ADDITION to engine articles
        source_texts = (
            [f"{a.title} {a.snippet}" for a in auth_articles]
            + [f"{a.title} {a.snippet}" for a in engine_supporting]
        )

        is_sensitive_review = (
            getattr(pick, "disposition", None) == EditorialDisposition.SENSITIVE_REVIEW
            or (pick.uncertainties_tr and "SENSITIVE EDITORIAL REVIEW" in pick.uncertainties_tr)
            or detect_sensitive_tragedy_content(
                pick.headline_tr,
                pick.caption_idea_tr,
                pick.relevance_reason_tr,
                pick.why_efso_tr,
                *source_texts,
            )
        )
        is_sensitive_health = (
            (pick.uncertainties_tr and "SENSITIVE HEALTH REVIEW" in pick.uncertainties_tr)
            or detect_sensitive_health_content(
                pick.headline_tr,
                pick.caption_idea_tr,
                pick.relevance_reason_tr,
                pick.why_efso_tr,
                *source_texts,
            )
        )
        is_explicit_non_alertable = (
            pick.kind in (EditorialKind.IGNORE, EditorialKind.DUPLICATE)
            or getattr(pick, "disposition", None) in (EditorialDisposition.IGNORE, EditorialDisposition.RESERVE)
        )
        is_unverified = (
            not getattr(pick, "is_publishable", True)
            or getattr(pick, "disposition", None) == EditorialDisposition.HOLD
            or is_sensitive_health
            or has_unknown_id
            or pick.verification_status in (
                VerificationStatus.UNVERIFIED_RUMOR,
                VerificationStatus.SPECULATION,
                VerificationStatus.ATTRIBUTED_CLAIM,
            )
        )

        # Precedence:
        # 1. Absolute non-alertable veto: kind IGNORE/DUPLICATE or disposition IGNORE/RESERVE
        #    cannot enter any notification or hold queue, regardless of concurrent flags.
        if is_explicit_non_alertable:
            effective_is_publishable = False
            is_non_alertable = True
            is_unverified = False
            is_sensitive_review = False
            is_sensitive_health = False

            if getattr(pick, "disposition", None) == EditorialDisposition.RESERVE:
                effective_disposition = EditorialDisposition.RESERVE
                effective_uncertainties = pick.uncertainties_tr or "RESERVE: İsteğe bağlı yedek içerik; doğrudan bildirim veya bültene gönderilmez."
            elif pick.kind == EditorialKind.DUPLICATE:
                effective_disposition = EditorialDisposition.IGNORE
                effective_uncertainties = pick.uncertainties_tr or "SUPPRESSED (DUPLICATE): Mükerrer haber bildirime gönderilmez."
            else:
                effective_disposition = EditorialDisposition.IGNORE
                effective_uncertainties = pick.uncertainties_tr or "SUPPRESSED: Uygunsuz veya eşik altı içerik genel bildirimden çıkarıldı."

        # 2. Alertable candidates: SENSITIVE_REVIEW > HOLD > normal publishable
        elif is_sensitive_review:
            effective_is_publishable = False
            effective_disposition = EditorialDisposition.SENSITIVE_REVIEW
            is_non_alertable = False
            if pick.uncertainties_tr:
                if "SENSITIVE EDITORIAL REVIEW" not in pick.uncertainties_tr:
                    effective_uncertainties = f"SENSITIVE EDITORIAL REVIEW: {pick.uncertainties_tr}"
                else:
                    effective_uncertainties = pick.uncertainties_tr
            else:
                effective_uncertainties = "SENSITIVE EDITORIAL REVIEW: Hassas trajedi/vefat içeriği Product Owner açık onayı gerektirir."

        elif is_unverified:
            effective_is_publishable = False
            effective_disposition = EditorialDisposition.HOLD
            is_non_alertable = False
            if is_sensitive_health:
                if pick.uncertainties_tr:
                    if "SENSITIVE HEALTH REVIEW" not in pick.uncertainties_tr:
                        effective_uncertainties = f"SENSITIVE HEALTH REVIEW: {pick.uncertainties_tr}"
                    else:
                        effective_uncertainties = pick.uncertainties_tr
                else:
                    effective_uncertainties = "SENSITIVE HEALTH REVIEW: Kişisel sağlık/tedavi durumu editoryal inceleme gerektirir."
            elif has_unknown_id:
                if pick.uncertainties_tr:
                    effective_uncertainties = f"HOLD (Geçersiz aday ID): {pick.uncertainties_tr}"
                else:
                    effective_uncertainties = "HOLD: Aday havuzunda bulunmayan makale ID'si tespit edildi."
            else:
                effective_uncertainties = pick.uncertainties_tr or "Teyit bekliyor: Doğrulanmamış söylenti veya iddia."

        else:
            effective_is_publishable = True
            effective_disposition = pick.disposition or EditorialDisposition.DIGEST
            effective_uncertainties = pick.uncertainties_tr
            is_non_alertable = False
            is_unverified = False

        # Authoritative candidates replace engine-supplied copies, preferring canonical_url over url
        if auth_articles:
            effective_supporting = list(auth_articles)
            effective_urls = [
                ((a.canonical_url or "").strip() or (a.url or "").strip())
                for a in auth_articles
                if ((a.canonical_url or "").strip() or (a.url or "").strip())
            ]
        else:
            effective_supporting = []
            effective_urls = [] if has_unknown_id else list(getattr(pick, "source_urls", []))

        effective_assessment = pick.model_copy(
            update={
                "is_publishable": effective_is_publishable,
                "disposition": effective_disposition,
                "uncertainties_tr": effective_uncertainties,
                "supporting_articles": effective_supporting,
                "source_urls": effective_urls,
            }
        )
        return effective_assessment, is_sensitive_review, is_sensitive_health, is_unverified, is_non_alertable

    @staticmethod
    def is_out_of_scope_candidate(article: Article, reasons: list[str]) -> bool:
        """Identify unequivocally out-of-scope noise candidates for pre-AI filtering.

        Harmonizes exact 'out_of_scope_or_grim_news_dampened' and annotated reason
        variants (e.g. politics_policy, religion_clerical, sports_watch_guide,
        non_celebrity_blotter_or_geo, generic_essay_or_b2b).

        Defends against indiscriminate bulk-dropping of editorially relevant tragic,
        health, or celebrity legal news:
        - Excludes 'tragic_local_mortality' from noise dropping so genuine tragedy
          reaches AI evaluation or SENSITIVE_REVIEW / HOLD safety paths.
        - Counterexample veto: Any candidate with detected sensitive tragedy or
          sensitive health content is NEVER dropped as noise.
        - Celebrity legal veto: Editorially relevant celebrity legal developments
          grounded in affinity entities or core entertainment verticals containing
          incidental policy terminology (e.g. 'vergi düzenlemesi') are preserved
          for AI evaluation and not dropped as unrelated politics/policy noise.
        """
        has_noise_reason = any(
            r == "out_of_scope_or_grim_news_dampened"
            or (
                r.startswith("out_of_scope_or_grim_news_dampened(")
                and not r.endswith("(tragic_local_mortality)")
            )
            for r in reasons
        )
        if not has_noise_reason:
            return False

        # Guard against falsely discarding sensitive tragedy or health content
        if detect_sensitive_tragedy_content(article.title, article.snippet):
            return False
        if detect_sensitive_health_content(article.title, article.snippet):
            return False

        # Guard against falsely discarding relevant celebrity legal developments containing incidental policy phrasing
        is_celebrity_legal = any("celebrity_statement_legal" in r for r in reasons) and (
            any(r.startswith("high_affinity_entity") for r in reasons)
            or any(r in ("core_turkish_entertainment", "core_global_entertainment") for r in reasons)
        )
        if is_celebrity_legal:
            return False

        return True

    def run(
        self,
        dry_run: bool = False,
        worker_id: Optional[str] = None,
        now: Optional[datetime] = None,
        scan_only: bool = False,
        use_hybrid_digest: bool = False,
        run_id: Optional[str] = None,
    ) -> RadarRunResult:
        start_time = time.monotonic()
        run_now = now or (self._clock() if self._clock is not None else utc_now())
        now = run_now
        worker = worker_id or f"worker-{run_now.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
        active_run_id = run_id or f"run_{run_now.strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}"
        effective_age_hours = self.settings.effective_max_age_hours()
        effective_backlog_hours = self.settings.effective_backlog_retention_hours()

        # 1. Idempotency & Concurrency: Acquire mutual exclusion lock
        if not dry_run and not self.repository.acquire_run_lock(worker, timeout_minutes=self.settings.lock_timeout_minutes):
            msg = f"Another execution is currently in progress. Worker {worker} yielding gracefully."
            logger.warning(msg)
            return RadarRunResult(
                success=True,
                sources_succeeded=0,
                articles_collected=0,
                candidates_evaluated=0,
                picks_approved=0,
                notifications_dispatched=0,
                dry_run=dry_run,
                duration_seconds=time.monotonic() - start_time,
                message=msg,
            )

        try:
            if not dry_run:
                self.repository.record_scheduled_execution_start(
                    run_id=active_run_id,
                    run_type="SCAN_ONLY" if scan_only else "CRON",
                    worker_id=worker,
                    started_at=run_now,
                )
                self.repository.save_recovery_state(
                    stage="RADAR_PIPELINE",
                    worker_id=worker,
                    state_payload={
                        "stage": "INITIATED",
                        "run_id": active_run_id,
                        "worker_id": worker,
                        "scan_only": scan_only,
                        "dry_run": dry_run,
                    },
                    batch_id=active_run_id,
                )

            # 2. Maintenance: Purge old processed records and expire stale backlog
            if not dry_run:
                purged = self.repository.purge_expired_records(retention_days=35)
                if purged > 0:
                    logger.info("Purged %d expired article records from repository", purged)
                expired_backlog = self.repository.expire_stale_backlog_candidates(
                    max_age_hours=effective_backlog_hours,
                    now=now,
                    min_update_priority=self.settings.min_discovery_priority_for_ai,
                )
                if expired_backlog > 0:
                    logger.info(
                        "Expired %d stale candidates from backlog (>%dh old)",
                        expired_backlog,
                        effective_backlog_hours,
                    )

            # 3. Load recent context stories
            recent_stories = self.repository.get_recent_stories(limit=80, days=30)

            # 3b. Deliver queued quiet-hours notifications if now outside quiet hours
            # In scan-only mode, notification processing and external dispatch are strictly bypassed.
            notifications_dispatched = 0
            if not scan_only:
                if not dry_run:
                    # Recover expired dispatch claims to DELIVERY_UNCERTAIN (never blindly retryable FAILED)
                    recovered = self.repository.recover_expired_dispatch_claims(
                        now=self._current_time(run_now, start_time)
                    )
                    if recovered > 0:
                        logger.warning(
                            "Recovered %d orphaned/expired dispatch claims to DELIVERY_UNCERTAIN",
                            recovered,
                        )

                    # Expire stale held notifications older than freshness window
                    try:
                        expired = self.repository.expire_stale_held_notifications(
                            self.settings.max_quiet_hours_hold_age_hours,
                            now=self._current_time(run_now, start_time),
                        )
                    except TypeError:
                        expired = self.repository.expire_stale_held_notifications(
                            self.settings.max_quiet_hours_hold_age_hours
                        )
                    if expired > 0:
                        logger.info(
                            "Expired %d stale quiet-hours notifications (>%dh old)",
                            expired,
                            self.settings.max_quiet_hours_hold_age_hours,
                        )

                if not self.settings.is_in_quiet_hours(run_now):
                    try:
                        held_records = self.repository.get_held_notifications(
                            max_age_hours=self.settings.max_quiet_hours_hold_age_hours, now=run_now
                        )
                    except TypeError:
                        held_records = self.repository.get_held_notifications(
                            max_age_hours=self.settings.max_quiet_hours_hold_age_hours
                        )
                    if held_records:
                        logger.info("Found %d queued quiet-hours notifications to evaluate for drain", len(held_records))
                        for held in held_records:
                            if dry_run:
                                logger.info(
                                    "[DRY-RUN] Held quiet-hours alert %s preserved (0 HTTP, 0 dispatched)",
                                    held.story_id,
                                )
                                continue

                            held_cat = self._resolve_held_notification_category(held)
                            eligible, target_chat_id, eligibility_reason = self._resolve_live_held_target(held_cat)
                            if not eligible:
                                logger.info(
                                    "Preserving held notification %s without claim or dispatch (%s)",
                                    held.notification_id,
                                    eligibility_reason,
                                )
                                continue

                            # Pre-claim check of authoritative recipient-scoped delivery outbox
                            existing_delivery = self.repository.get_telegram_delivery(
                                target_chat_id,
                                held.notification_id,
                            )
                            if existing_delivery is not None:
                                reconcile_now = self._current_time(run_now, start_time)
                                if existing_delivery.status == DeliveryStatus.DELIVERY_UNCERTAIN:
                                    logger.warning(
                                        "Held notification %s has authoritative DELIVERY_UNCERTAIN record; preserving uncertainty without retry",
                                        held.notification_id,
                                    )
                                    reconciled = self.repository.record_notification_failure(
                                        held.notification_id,
                                        existing_delivery.error_message
                                        or "Authoritative delivery record is DELIVERY_UNCERTAIN",
                                        status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                        now=reconcile_now,
                                        expected_status=DeliveryStatus.HELD_QUIET_HOURS,
                                    )
                                    if not reconciled:
                                        logger.info(
                                            "Skipped held DELIVERY_UNCERTAIN reconciliation for %s due to concurrent state change",
                                            held.notification_id,
                                        )
                                    continue
                                if existing_delivery.status == DeliveryStatus.SENT:
                                    logger.info(
                                        "Held notification %s already delivered in authoritative outbox; reconciling without resend",
                                        held.notification_id,
                                    )
                                    reconciled = self.repository.mark_notification_delivered(
                                        held.notification_id,
                                        existing_delivery.sent_at or reconcile_now,
                                        now=reconcile_now,
                                        expected_status=DeliveryStatus.HELD_QUIET_HOURS,
                                    )
                                    if not reconciled:
                                        logger.info(
                                            "Skipped held SENT reconciliation for %s due to concurrent state change",
                                            held.notification_id,
                                        )
                                    continue
                                if existing_delivery.status == DeliveryStatus.DISPATCHING:
                                    logger.info(
                                        "Held notification %s has in-flight outbox claim; skipping without reclaim",
                                        held.notification_id,
                                    )
                                    continue

                            claim_now = self._current_time(run_now, start_time)
                            # Claim notification with lease only after confirming dispatch eligibility
                            claimed = self.repository.claim_notification_for_dispatch(
                                notification_id=held.notification_id,
                                story_id=held.story_id,
                                kind=held.kind,
                                headline_tr=held.headline_tr,
                                score=held.score,
                                message_text=held.message_text,
                                worker_id=worker,
                                lease_seconds=180,
                                now=claim_now,
                            )
                            if not claimed:
                                logger.info("Notification %s not claimable or held by another worker; skipping", held.notification_id)
                                continue

                            try:
                                dispatch_res = self.notifier._dispatch_telegram(
                                    held.notification_id,
                                    held.story_id,
                                    held.update_id,
                                    None,
                                    held.message_text,
                                    claim_now,
                                    target_chat_id,
                                    held_cat,
                                    held.channel or "TELEGRAM",
                                )
                            except Exception as exc:
                                finalize_now = self._current_time(run_now, start_time)
                                sanitized_err = sanitize_telegram_text(
                                    str(exc),
                                    self.settings.telegram_bot_token,
                                )
                                logger.error(
                                    "Unexpected exception during held notification %s dispatch; latching DELIVERY_UNCERTAIN: %s",
                                    held.notification_id,
                                    sanitized_err,
                                )
                                self.repository.record_notification_failure(
                                    held.notification_id,
                                    f"Uncertain post-claim dispatch exception: {sanitized_err}",
                                    status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                    worker_id=worker,
                                    now=finalize_now,
                                )
                                continue

                            finalize_now = self._current_time(run_now, start_time)
                            dispatch_meta = (
                                getattr(self.notifier, "last_dispatch_result", None)
                                if isinstance(self.notifier, TelegramNotificationChannel)
                                else None
                            )
                            matching_meta = (
                                dispatch_meta
                                if (
                                    dispatch_meta is not None
                                    and dispatch_meta.record.notification_id == held.notification_id
                                )
                                else None
                            )
                            is_preview_res = bool(getattr(dispatch_res, "is_preview", False)) or (
                                matching_meta is not None
                                and matching_meta.outcome == TelegramDispatchOutcome.PREVIEW_ONLY
                            )

                            if is_preview_res:
                                logger.info(
                                    "Held notification %s returned preview-only result; restoring HELD_QUIET_HOURS",
                                    held.notification_id,
                                )
                                restored = self.repository.record_notification_failure(
                                    held.notification_id,
                                    "Preview-only dispatch result; held queue preserved",
                                    status=DeliveryStatus.HELD_QUIET_HOURS,
                                    worker_id=worker,
                                    now=finalize_now,
                                )
                                if not restored:
                                    logger.warning(
                                        "Skipped stale-owner HELD_QUIET_HOURS restore for %s (worker=%s); latching DELIVERY_UNCERTAIN",
                                        held.notification_id,
                                        worker,
                                    )
                                    self.repository.record_notification_failure(
                                        held.notification_id,
                                        "Lease expired before preview-only hold restoration; latching DELIVERY_UNCERTAIN",
                                        status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                        worker_id=worker,
                                        now=finalize_now,
                                    )
                            elif (
                                matching_meta is not None
                                and matching_meta.outcome == TelegramDispatchOutcome.DUPLICATE_ALREADY_SENT
                            ):
                                marked_dup = self.repository.mark_notification_delivered(
                                    held.notification_id,
                                    finalize_now,
                                    worker_id=worker,
                                    now=finalize_now,
                                )
                                if not marked_dup:
                                    logger.warning(
                                        "Skipped stale-owner duplicate SENT reconciliation for %s (worker=%s); latching DELIVERY_UNCERTAIN",
                                        held.notification_id,
                                        worker,
                                    )
                                    self.repository.record_notification_failure(
                                        held.notification_id,
                                        "Lease expired before duplicate SENT reconciliation; latching DELIVERY_UNCERTAIN",
                                        status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                        worker_id=worker,
                                        now=finalize_now,
                                    )
                            elif (
                                dispatch_res.status == DeliveryStatus.SENT
                                and (
                                    matching_meta is None
                                    or (
                                        matching_meta.outcome == TelegramDispatchOutcome.CONFIRMED_SENT
                                        and matching_meta.confirmed_new_delivery
                                    )
                                )
                            ):
                                marked = self.repository.mark_notification_delivered(
                                    held.notification_id,
                                    finalize_now,
                                    worker_id=worker,
                                    now=finalize_now,
                                )
                                if marked:
                                    notifications_dispatched += 1
                                else:
                                    logger.warning(
                                        "Skipped stale-owner SENT finalization for %s (worker=%s); latching DELIVERY_UNCERTAIN",
                                        held.notification_id,
                                        worker,
                                    )
                                    self.repository.record_notification_failure(
                                        held.notification_id,
                                        "Lease expired during dispatch before SENT confirmation; latching DELIVERY_UNCERTAIN",
                                        status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                        worker_id=worker,
                                        now=finalize_now,
                                    )
                            elif (
                                dispatch_res.status in (DeliveryStatus.DELIVERY_UNCERTAIN, DeliveryStatus.DISPATCHING)
                                or (
                                    matching_meta is not None
                                    and matching_meta.outcome
                                    in (
                                        TelegramDispatchOutcome.DELIVERY_UNCERTAIN,
                                        TelegramDispatchOutcome.BLOCKED_UNCERTAIN,
                                        TelegramDispatchOutcome.BLOCKED_IN_FLIGHT,
                                    )
                                )
                            ):
                                self.repository.record_notification_failure(
                                    held.notification_id,
                                    dispatch_res.error_message or "Ambiguous delivery outcome",
                                    status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                    worker_id=worker,
                                    now=finalize_now,
                                )
                            else:
                                recorded_fail = self.repository.record_notification_failure(
                                    held.notification_id,
                                    dispatch_res.error_message or "Unknown dispatch failure",
                                    status=DeliveryStatus.FAILED,
                                    worker_id=worker,
                                    now=finalize_now,
                                )
                                if not recorded_fail:
                                    logger.warning(
                                        "Skipped stale-owner FAILED finalization for %s (worker=%s); latching DELIVERY_UNCERTAIN",
                                        held.notification_id,
                                        worker,
                                    )
                                    self.repository.record_notification_failure(
                                        held.notification_id,
                                        "Lease expired before FAILED finalization; latching DELIVERY_UNCERTAIN",
                                        status=DeliveryStatus.DELIVERY_UNCERTAIN,
                                        worker_id=worker,
                                        now=finalize_now,
                                    )

            # 4. Ingestion: Fetch candidates from external news sources (interval-resilient freshness)
            articles, successes = self.source.fetch_candidates(now, max_age_hours=effective_age_hours)
            discovery_metrics = getattr(self.source, "last_metrics", None)
            if successes == 0:
                msg = "All news feeds failed to respond; aborting run to prevent state corruption."
                logger.error(msg)
                if not dry_run:
                    self.repository.save_recovery_state(
                        stage="RADAR_PIPELINE",
                        worker_id=worker,
                        state_payload={"stage": "FEED_DISCOVERY_FAILED", "error": msg, "run_id": active_run_id},
                        batch_id=active_run_id,
                    )
                    self.repository.record_scheduled_execution_finish(
                        run_id=active_run_id,
                        status="FAILED",
                        articles_collected=0,
                        candidates_evaluated=0,
                        notifications_dispatched=notifications_dispatched,
                        error_message=msg,
                        finished_at=utc_now(),
                    )
                return RadarRunResult(
                    success=False,
                    sources_succeeded=0,
                    articles_collected=0,
                    candidates_evaluated=0,
                    picks_approved=0,
                    notifications_dispatched=notifications_dispatched,
                    dry_run=dry_run,
                    duration_seconds=time.monotonic() - start_time,
                    message=msg,
                    discovery_metrics=discovery_metrics,
                )

            # 4b. Retrieve unexpired pending candidates from durable backlog to prevent feed-rotation loss
            if not scan_only:
                effective_backlog_limit = self.settings.max_candidates * 2
                pending_backlog = self.repository.get_pending_candidates(
                    max_age_hours=effective_backlog_hours,
                    now=now,
                    limit=effective_backlog_limit,
                    min_update_priority=self.settings.min_discovery_priority_for_ai,
                )
                if pending_backlog:
                    logger.info("Retrieved %d pending candidates from durable backlog", len(pending_backlog))
                    seen_ids = {a.id for a in articles}
                    for back_item in pending_backlog:
                        if back_item.id not in seen_ids:
                            articles.append(back_item)
                            seen_ids.add(back_item.id)

            # 5. Deduplication, cross-publisher clustering, and candidate prioritization
            candidates = self.deduper.filter_fresh_candidates(
                articles, max_candidates=self.settings.max_candidates
            )
            deprioritized = getattr(self.deduper, "last_deprioritized", [])

            if not dry_run:
                self.repository.save_recovery_state(
                    stage="RADAR_PIPELINE",
                    worker_id=worker,
                    state_payload={
                        "stage": "DISCOVERY_COMPLETED",
                        "run_id": active_run_id,
                        "articles_count": len(articles),
                        "candidates_count": len(candidates),
                    },
                    batch_id=active_run_id,
                )

            # 5b. Scan-Only / Decoupled Discovery Mode: persist all fresh candidates to backlog without calling Gemini
            if scan_only or not self.settings.ai_evaluation_enabled:
                all_to_queue = list(candidates) + list(deprioritized)
                if not dry_run and all_to_queue:
                    self.repository.save_pending_candidates(all_to_queue)
                if not dry_run:
                    self.repository.clear_recovery_state("RADAR_PIPELINE")
                    self.repository.record_scheduled_execution_finish(
                        run_id=active_run_id,
                        status="SUCCESS",
                        articles_collected=len(articles),
                        candidates_evaluated=0,
                        notifications_dispatched=0 if scan_only else notifications_dispatched,
                        finished_at=utc_now(),
                    )
                duration = time.monotonic() - start_time
                return RadarRunResult(
                    success=True,
                    sources_succeeded=successes,
                    articles_collected=len(articles),
                    candidates_evaluated=0,
                    picks_approved=0,
                    notifications_dispatched=0 if scan_only else notifications_dispatched,
                    dry_run=dry_run,
                    duration_seconds=duration,
                    message=f"Scan-only completed: queued {len(all_to_queue)} candidates in backlog (0 Gemini calls).",
                    discovery_metrics=discovery_metrics,
                )

            # Filter out explicitly dampened out-of-scope / grim news before AI evaluation to save tokens.
            # Distinct outcomes (Issue #75 Option A):
            # 1. Hard rejection: Confirmed out-of-scope candidates retain suppression and are marked processed.
            # 2. Soft deferral: In-scope candidates excluded solely due to volume (> ai_batch_size) and low priority
            #    (< min_discovery_priority_for_ai) enter the existing durable candidate_backlog as QUEUED without
            #    prematurely marking them processed, preserving an evaluation opportunity within the 24h retention window.
            ai_candidates: list[Article] = []
            hard_rejected: list[Article] = []
            soft_deferred: list[Article] = []
            for c in candidates:
                reasons = c.raw_metadata.get("priority_reasons", [])
                p_score = float(c.raw_metadata.get("priority_score", 10.0))
                if self.is_out_of_scope_candidate(c, reasons):
                    hard_rejected.append(c)
                elif (
                    len(candidates) > self.settings.ai_batch_size
                    and p_score < self.settings.min_discovery_priority_for_ai
                ):
                    soft_deferred.append(c)
                else:
                    ai_candidates.append(c)

            if hard_rejected and not dry_run:
                self.repository.mark_articles_processed(hard_rejected)

            candidates = ai_candidates

            # Persist deprioritized candidates and soft-deferred candidates into durable backlog
            # so they survive RSS feed expiration without premature marking as processed.
            backlog_to_save: list[Article] = []
            seen_backlog_ids: set[str] = set()
            for item in list(deprioritized) + list(soft_deferred):
                if item.id not in seen_backlog_ids:
                    seen_backlog_ids.add(item.id)
                    backlog_to_save.append(item)

            if not dry_run and backlog_to_save:
                self.repository.save_pending_candidates(backlog_to_save)

            if discovery_metrics:
                discovery_metrics.story_clusters_formed = getattr(self.deduper, "last_clusters_count", len(candidates))
                discovery_metrics.selected_for_ai = len(candidates)
                discovery_metrics.deprioritized_by_limit = len(deprioritized)
                logger.info("Updated %s", discovery_metrics.summary())

            logger.info(
                "Feeds responded: %d, Articles gathered: %d, Fresh candidates for AI: %d",
                successes,
                len(articles),
                len(candidates),
            )

            # If no fresh candidates exist, check if a periodic digest is due, then remain silent
            if not candidates:
                if use_hybrid_digest or self.settings.notification_strategy == "DIGEST_ONLY":
                    notifications_dispatched += self.flush_due_digest(dry_run=dry_run, now=now)
                return RadarRunResult(
                    success=True,
                    sources_succeeded=successes,
                    articles_collected=len(articles),
                    candidates_evaluated=0,
                    picks_approved=0,
                    notifications_dispatched=notifications_dispatched,
                    dry_run=dry_run,
                    duration_seconds=time.monotonic() - start_time,
                    message="No new candidates found. Remained silent.",
                    discovery_metrics=discovery_metrics,
                )

            # Lease renewal before AI call to prevent lock expiry during model generation
            if not dry_run:
                renewed = self.repository.renew_run_lock(worker, extend_minutes=self.settings.lock_timeout_minutes)
                if not renewed:
                    msg = f"Worker {worker} lost its run lock lease; aborting run immediately to prevent split-brain processing."
                    logger.error(msg)
                    return RadarRunResult(
                        success=False,
                        sources_succeeded=successes,
                        articles_collected=len(articles),
                        candidates_evaluated=len(candidates),
                        picks_approved=0,
                        notifications_dispatched=notifications_dispatched,
                        dry_run=dry_run,
                        duration_seconds=time.monotonic() - start_time,
                        message=msg,
                    )

            # 6. AI Editorial Evaluation
            try:
                picks = self.ai_engine.evaluate(candidates, recent_stories, now)
            except AIEvaluationError as exc:
                msg = f"AI editorial evaluation aborted: {exc}"
                logger.error(msg)
                return RadarRunResult(
                    success=False,
                    sources_succeeded=successes,
                    articles_collected=len(articles),
                    candidates_evaluated=len(candidates),
                    picks_approved=0,
                    notifications_dispatched=notifications_dispatched,
                    dry_run=dry_run,
                    duration_seconds=time.monotonic() - start_time,
                    message=msg,
                    discovery_metrics=discovery_metrics,
                )
            logger.info("Editorial evaluation approved %d stories", len(picks))
            candidate_map = {a.id: a for a in candidates}

            for pick in picks:
                # 7. Derive authoritative, normalized EditorialAssessment and safety flags
                (
                    effective_assessment,
                    is_sensitive_review,
                    is_sensitive_health,
                    is_unverified,
                    is_non_alertable,
                ) = self.derive_effective_assessment(pick, candidate_map)

                if effective_assessment.kind == EditorialKind.UPDATE and effective_assessment.parent_story_id:
                    story_id = effective_assessment.parent_story_id
                    update_id = f"UPD-{now.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4]}"
                else:
                    primary_article_id = effective_assessment.article_ids[0][:8]
                    story_id = f"EFSO-{now.strftime('%Y%m%d')}-{primary_article_id}"
                    update_id = None

                # Non-alertable boundary guard: IGNORE/DUPLICATE kinds and IGNORE/RESERVE dispositions
                # must NOT enter immediate notifications, verification hold alerts, or queued digests.
                if is_non_alertable:
                    logger.info(
                        "Pick %s is non-alertable (kind=%s, disposition=%s); suppressing notification",
                        story_id,
                        effective_assessment.kind,
                        effective_assessment.disposition,
                    )
                    if not dry_run:
                        self.repository.record_editorial_assessment(effective_assessment, story_id)
                        self.repository.mark_articles_processed(effective_assessment.supporting_articles)
                    continue

                # Idempotency check: Guard against duplicate alert if already notified or in-flight
                if effective_assessment.kind == EditorialKind.UPDATE:
                    if self.repository.has_story_been_alerted(story_id, kind=EditorialKind.UPDATE, development_tr=effective_assessment.development_tr):
                        logger.info("Development for story %s already alerted; skipping duplicate", story_id)
                        continue
                else:
                    if self.repository.has_story_been_alerted(story_id, kind=EditorialKind.NEW):
                        logger.info("Story %s has already been alerted; skipping duplicate notification", story_id)
                        continue

                should_queue_digest = (
                    (use_hybrid_digest or self.settings.notification_strategy == "DIGEST_ONLY")
                    and not is_unverified
                    and not is_sensitive_review
                    and (
                        self.settings.notification_strategy == "DIGEST_ONLY"
                        or effective_assessment.score < self.settings.breaking_alert_min_score
                    )
                )

                is_preview_record = False
                if is_sensitive_review:
                    notif_suffix = update_id if update_id else story_id
                    record = NotificationRecord(
                        notification_id=f"HOLD-SENSITIVE-{notif_suffix}",
                        story_id=story_id,
                        update_id=update_id,
                        kind=effective_assessment.kind,
                        channel="TELEGRAM_SENSITIVE_REVIEW",
                        sent_at=now,
                        status=DeliveryStatus.HELD_FOR_SENSITIVE_REVIEW,
                        message_text=format_telegram_sensitive_review(effective_assessment),
                        headline_tr=effective_assessment.headline_tr,
                        score=effective_assessment.score,
                        error_message="Held for sensitive review: requires explicit Product Owner approval",
                        category=TelegramNotificationCategory.SENSITIVE_EDITORIAL_REVIEW,
                    )
                elif is_unverified:
                    notif_suffix = update_id if update_id else story_id
                    record = NotificationRecord(
                        notification_id=f"HOLD-VERIF-{notif_suffix}",
                        story_id=story_id,
                        update_id=update_id,
                        kind=effective_assessment.kind,
                        channel="TELEGRAM",
                        sent_at=now,
                        status=DeliveryStatus.HELD_FOR_VERIFICATION,
                        message_text=format_telegram_verification_hold(effective_assessment),
                        headline_tr=effective_assessment.headline_tr,
                        score=effective_assessment.score,
                        error_message=(
                            "Held for sensitive health review: personal medical condition requires human editorial review"
                            if is_sensitive_health
                            else "Held for verification: unverified rumor or attributed claim"
                        ),
                        category=TelegramNotificationCategory.HOLD_FOR_VERIFICATION,
                    )
                elif should_queue_digest:
                    notif_suffix = update_id if update_id else story_id
                    record = NotificationRecord(
                        notification_id=f"DIGEST-Q-{notif_suffix}",
                        story_id=story_id,
                        update_id=update_id,
                        kind=effective_assessment.kind,
                        channel="TELEGRAM_DIGEST",
                        sent_at=now,
                        status=DeliveryStatus.QUEUED_FOR_DIGEST,
                        message_text=format_telegram_alert(effective_assessment),
                        headline_tr=effective_assessment.headline_tr,
                        score=effective_assessment.score,
                        category=TelegramNotificationCategory.EDITORIAL_DIGEST,
                    )
                else:
                    try:
                        record = self.notifier.send(
                            effective_assessment,
                            story_id,
                            update_id=update_id,
                            category=TelegramNotificationCategory.VERIFIED_BREAKING,
                            dry_run=dry_run,
                            now=now,
                        )
                    except TypeError:
                        try:
                            record = self.notifier.send(effective_assessment, story_id, update_id=update_id, dry_run=dry_run, now=now)
                        except TypeError:
                            record = self.notifier.send(effective_assessment, story_id, dry_run=dry_run, now=now)

                    dispatch_meta = (
                        getattr(self.notifier, "last_dispatch_result", None)
                        if isinstance(self.notifier, TelegramNotificationChannel)
                        else None
                    )
                    matching_meta = (
                        dispatch_meta
                        if (dispatch_meta is not None and dispatch_meta.record.notification_id == record.notification_id)
                        else None
                    )
                    is_preview_record = bool(getattr(record, "is_preview", False)) or (
                        matching_meta is not None
                        and matching_meta.outcome == TelegramDispatchOutcome.PREVIEW_ONLY
                    )
                    is_confirmed_new_send = (
                        not dry_run
                        and not is_preview_record
                        and record.status == DeliveryStatus.SENT
                        and (
                            matching_meta is None
                            or (
                                matching_meta.confirmed_new_delivery
                                and matching_meta.outcome == TelegramDispatchOutcome.CONFIRMED_SENT
                            )
                        )
                    )
                    if is_confirmed_new_send:
                        notifications_dispatched += 1

                # 8. Record in state repository atomically
                if not dry_run:
                    if not is_preview_record:
                        self.repository.record_notification(record)
                    self.repository.record_editorial_assessment(effective_assessment, story_id)

                    if effective_assessment.kind == EditorialKind.NEW:
                        story = Story(
                            story_id=story_id,
                            headline_tr=effective_assessment.headline_tr,
                            category=effective_assessment.category,
                            first_seen_at=now,
                            last_updated_at=now,
                            article_ids=effective_assessment.article_ids,
                            update_count=0,
                            is_active=True,
                        )
                        self.repository.record_new_story(story, effective_assessment)
                    elif effective_assessment.kind == EditorialKind.UPDATE and effective_assessment.parent_story_id and update_id:
                        update = StoryUpdate(
                            update_id=update_id,
                            story_id=effective_assessment.parent_story_id,
                            development_tr=effective_assessment.development_tr or "",
                            detected_at=now,
                            article_ids=effective_assessment.article_ids,
                            significance_score=effective_assessment.score,
                        )
                        self.repository.record_story_update(update, effective_assessment)

                    # Mark supporting articles as processed immediately
                    self.repository.mark_articles_processed(effective_assessment.supporting_articles)

            # 8b. Flush consolidated digest if due
            if use_hybrid_digest or self.settings.notification_strategy == "DIGEST_ONLY":
                notifications_dispatched += self.flush_due_digest(dry_run=dry_run, now=now)

            # 9. Mark evaluated candidates as processed and transition backlog state
            if not dry_run and candidates:
                self.repository.mark_articles_processed(candidates)
                self.repository.mark_candidates_evaluated([c.id for c in candidates])

            if not dry_run:
                self.repository.clear_recovery_state("RADAR_PIPELINE")
                self.repository.record_scheduled_execution_finish(
                    run_id=active_run_id,
                    status="SUCCESS",
                    articles_collected=len(articles),
                    candidates_evaluated=len(candidates),
                    notifications_dispatched=notifications_dispatched,
                    finished_at=utc_now(),
                )

            duration = time.monotonic() - start_time
            return RadarRunResult(
                success=True,
                sources_succeeded=successes,
                articles_collected=len(articles),
                candidates_evaluated=len(candidates),
                picks_approved=len(picks),
                notifications_dispatched=notifications_dispatched,
                dry_run=dry_run,
                duration_seconds=duration,
                message=f"Completed successfully in {duration:.2f}s",
                discovery_metrics=discovery_metrics,
            )

        except Exception as exc:
            if not dry_run:
                try:
                    self.repository.save_recovery_state(
                        stage="RADAR_PIPELINE",
                        worker_id=worker,
                        state_payload={"stage": "FAILED", "run_id": active_run_id, "error": str(exc)},
                        batch_id=active_run_id,
                    )
                except Exception as save_err:
                    logger.warning("Failed recording failure recovery state: %s", save_err)

                try:
                    self.repository.record_scheduled_execution_finish(
                        run_id=active_run_id,
                        status="FAILED",
                        articles_collected=len(articles) if "articles" in locals() else 0,
                        candidates_evaluated=len(candidates) if "candidates" in locals() else 0,
                        notifications_dispatched=notifications_dispatched if "notifications_dispatched" in locals() else 0,
                        error_message=str(exc),
                        finished_at=utc_now(),
                    )
                except Exception as finish_err:
                    logger.warning("Failed recording execution finish status: %s", finish_err)
            raise

        finally:
            if not dry_run:
                try:
                    self.repository.release_run_lock(worker)
                except Exception as release_err:
                    logger.warning("Failed releasing run lock for worker %s: %s", worker, release_err)


