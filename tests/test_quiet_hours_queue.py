"""Tests for quiet-hours queuing, draining, run-lock lease renewal, and alert idempotency."""
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

from efso_radar.ai.client import AIEditorialEngine
from efso_radar.config import Settings
from efso_radar.domain import (
    Article,
    DeliveryStatus,
    EditorialAssessment,
    EditorialKind,
    NotificationRecord,
    StoryCategory,
    SuggestedFormat,
    TelegramNotificationCategory,
    utc_now,
)
from efso_radar.notifications.base import NotificationChannel
from efso_radar.notifications.telegram import TelegramNotificationChannel
from efso_radar.orchestrator import RadarOrchestrator
from efso_radar.repositories.sqlite import SqliteStateRepository
from efso_radar.repositories.turso import TursoStateRepository
from efso_radar.sources.base import NewsSource
from tests.test_repository_parity import create_mock_hrana_transport


class MockNewsSource(NewsSource):
    def __init__(self, articles=None):
        self.articles = articles or []

    def fetch_candidates(self, now, max_age_hours):
        return self.articles, 1


class MockAIEngine(AIEditorialEngine):
    def __init__(self, picks=None):
        self.picks = picks or []

    def evaluate(self, candidates, recent_stories, now):
        return self.picks


class MockNotifier(NotificationChannel):
    def __init__(self):
        self.sent_records = []

    def send(self, assessment, story_id, dry_run=False):
        record = NotificationRecord(
            notification_id=f"NOTIF-MOCK-{len(self.sent_records)}",
            story_id=story_id,
            kind=assessment.kind,
            sent_at=utc_now(),
            status=DeliveryStatus.SENT,
            message_text=f"Mock alert for {assessment.headline_tr}",
            headline_tr=assessment.headline_tr,
            score=assessment.score,
        )
        self.sent_records.append(record)
        return record


class TestQuietHoursQueueAndIdempotency(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "queue_test.db"
        self.repo = SqliteStateRepository(self.db_path)
        self.now = datetime(2026, 10, 11, 10, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_run_lock_lease_renewal(self):
        worker = "worker-heartbeat"
        # Acquire lock for 5 minutes
        self.assertTrue(self.repo.acquire_run_lock(worker, timeout_minutes=5))

        # Active worker extends lease by 15 minutes
        self.assertTrue(self.repo.renew_run_lock(worker, extend_minutes=15))

        # Different worker cannot renew or acquire
        self.assertFalse(self.repo.renew_run_lock("worker-intruder", extend_minutes=15))
        self.assertFalse(self.repo.acquire_run_lock("worker-intruder", timeout_minutes=15))

    def test_has_story_been_alerted_idempotency(self):
        self.assertFalse(self.repo.has_story_been_alerted("EFSO-20261011-1234"))

        # Pre-record notification
        record = NotificationRecord(
            notification_id="NOTIF-1",
            story_id="EFSO-20261011-1234",
            kind=EditorialKind.NEW,
            channel="TELEGRAM",
            sent_at=self.now,
            status=DeliveryStatus.SENT,
            message_text="Alert text",
            headline_tr="Headline",
            score=90,
        )
        self.repo.record_notification(record)

        self.assertTrue(self.repo.has_story_been_alerted("EFSO-20261011-1234"))

    def _make_held_record(
        self,
        notification_id: str = "NOTIF-HELD-001",
        story_id: str = "EFSO-20261011-HELD01",
        sent_at: datetime | None = None,
        category: TelegramNotificationCategory = TelegramNotificationCategory.VERIFIED_BREAKING,
        channel: str = "TELEGRAM",
    ) -> NotificationRecord:
        return NotificationRecord(
            notification_id=notification_id,
            story_id=story_id,
            kind=EditorialKind.NEW,
            channel=channel,
            sent_at=sent_at or datetime(2026, 10, 11, 23, 0, tzinfo=timezone.utc),
            status=DeliveryStatus.HELD_QUIET_HOURS,
            message_text="<b>Gece Haberi</b>",
            headline_tr="Gece Yarısı Gelişmesi",
            score=93,
            category=category,
        )

    def _get_notification_row(self, notification_id: str, repo: SqliteStateRepository | TursoStateRepository | None = None):
        target_repo = repo or self.repo
        if hasattr(target_repo, "_connection"):
            with target_repo._connection() as conn:
                row = conn.execute(
                    "SELECT status, delivered_at, lease_worker_id, lease_expires_at, error_message "
                    "FROM notifications WHERE notification_id = ?",
                    (notification_id,),
                ).fetchone()
                return dict(row) if row else None
        res = target_repo.client.execute(
            "SELECT status, delivered_at, lease_worker_id, lease_expires_at, error_message "
            "FROM notifications WHERE notification_id = ?",
            [notification_id],
        )
        return res.fetchone()

    def test_quiet_hours_hold_and_subsequent_drain(self):
        article = Article.create("Gece Haberi", "https://news.com/gece", "Kaynak", self.now)
        pick = EditorialAssessment(
            article_ids=[article.id],
            score=89,
            kind=EditorialKind.NEW,
            headline_tr="Gece Yarısı Bomba Gelişme",
            cover_title_tr="GECE BOMBASI",
            caption_idea_tr="Gece saatlerinde önemli haber.",
            why_efso_tr="Büyük pop kültürü haberi.",
            suggested_format=SuggestedFormat.POST,
            category=StoryCategory.GLOBAL,
            supporting_articles=[article],
        )
        editor_chat = "2220000002"
        bot_token = "123456:SYNTHETIC-TEST-TOKEN-QUIET"

        # Run 1: Quiet hours ENABLED (simulating nighttime 23:00 UTC) with enabled PRIMARY_EDITOR
        night_time = datetime(2026, 10, 11, 23, 0, tzinfo=timezone.utc)
        night_http_calls: list[httpx.Request] = []

        def night_handler(request: httpx.Request) -> httpx.Response:
            night_http_calls.append(request)
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 100}})

        night_settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=True,
            quiet_hours_start_utc="21:00",
            quiet_hours_end_utc="05:30",
            quiet_hours_behavior="HOLD",
            telegram_delivery_enabled=True,
            telegram_bot_token=bot_token,
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_retry_backoff_base=0.0,
        )
        orch_night = RadarOrchestrator(
            settings=night_settings,
            repository=self.repo,
            source=MockNewsSource([article]),
            ai_engine=MockAIEngine([pick]),
            notifier=TelegramNotificationChannel(
                settings=night_settings,
                transport=httpx.MockTransport(night_handler),
                repository=self.repo,
            ),
        )

        # Run at night: zero HTTP requests, zero dispatched count, held in queue
        result_night = orch_night.run(now=night_time)
        self.assertTrue(result_night.success)
        self.assertEqual(result_night.notifications_dispatched, 0)
        self.assertEqual(len(night_http_calls), 0)

        held_list = self.repo.get_held_notifications()
        self.assertEqual(len(held_list), 1)
        self.assertEqual(held_list[0].status, DeliveryStatus.HELD_QUIET_HOURS)
        held_id = held_list[0].notification_id

        # Run 2a: Morning outside quiet hours, but delivery DISABLED -> queue preserved, 0 dispatched
        morning_time = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        disabled_settings = night_settings.model_copy(update={"telegram_delivery_enabled": False})
        orch_disabled = RadarOrchestrator(
            settings=disabled_settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=disabled_settings,
                transport=httpx.MockTransport(night_handler),
                repository=self.repo,
            ),
        )
        res_disabled = orch_disabled.run(now=morning_time)
        self.assertTrue(res_disabled.success)
        self.assertEqual(res_disabled.notifications_dispatched, 0)
        self.assertEqual(len(night_http_calls), 0)
        self.assertEqual(len(self.repo.get_held_notifications(now=morning_time)), 1)

        # Run 2b: Morning outside quiet hours with enabled PRIMARY_EDITOR-only (no ADMIN ID)
        morning_http_calls: list[httpx.Request] = []

        def morning_handler(request: httpx.Request) -> httpx.Response:
            morning_http_calls.append(request)
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 201}})

        reconstructed_repo = SqliteStateRepository(self.db_path)
        orch_morning = RadarOrchestrator(
            settings=night_settings,
            repository=reconstructed_repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=night_settings,
                transport=httpx.MockTransport(morning_handler),
                repository=reconstructed_repo,
            ),
        )

        result_morning = orch_morning.run(now=morning_time)
        self.assertTrue(result_morning.success)
        self.assertEqual(result_morning.notifications_dispatched, 1)
        self.assertEqual(len(morning_http_calls), 1)
        body = json.loads(morning_http_calls[0].content.decode("utf-8"))
        self.assertEqual(body["chat_id"], editor_chat)

        # Queue is now empty and both notifications & outbox tables are durably SENT
        self.assertEqual(len(reconstructed_repo.get_held_notifications()), 0)
        row_after = self._get_notification_row(held_id, reconstructed_repo)
        self.assertIsNotNone(row_after)
        self.assertEqual(row_after["status"], DeliveryStatus.SENT.value)
        self.assertIsNotNone(row_after["delivered_at"])
        self.assertIsNone(row_after["lease_worker_id"])
        deliv = reconstructed_repo.get_telegram_delivery(editor_chat, held_id)
        self.assertIsNotNone(deliv)
        self.assertEqual(deliv.status, DeliveryStatus.SENT)

        # Subsequent run (with newly reconstructed instance) must NOT re-dispatch
        reconstructed_repo_2 = SqliteStateRepository(self.db_path)
        orch_afternoon = RadarOrchestrator(
            settings=night_settings,
            repository=reconstructed_repo_2,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=night_settings,
                transport=httpx.MockTransport(morning_handler),
                repository=reconstructed_repo_2,
            ),
        )
        result_afternoon = orch_afternoon.run(now=morning_time + timedelta(hours=2))
        self.assertEqual(result_afternoon.notifications_dispatched, 0)
        self.assertEqual(len(morning_http_calls), 1)

    def test_missing_token_preserves_held_notification_without_claim_or_http(self):
        held = self._make_held_record("NOTIF-HELD-NOTOKEN")
        self.repo.record_notification(held)

        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
        )
        editor_chat = "2220000002"
        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
        )
        orch = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(settings=settings, transport=transport, repository=self.repo),
        )
        res = orch.run(now=datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc))
        self.assertTrue(res.success)
        self.assertEqual(res.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 0)

        row = self._get_notification_row(held.notification_id)
        self.assertEqual(row["status"], DeliveryStatus.HELD_QUIET_HOURS.value)
        self.assertIsNone(row["lease_worker_id"])

    def test_disabled_delivery_preserves_fresh_held_and_expires_stale_held(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        fresh = self._make_held_record("NOTIF-HELD-FRESH", sent_at=morning - timedelta(hours=2))
        stale = self._make_held_record("NOTIF-HELD-STALE", sent_at=morning - timedelta(hours=20))
        self.repo.record_notification(fresh)
        self.repo.record_notification(stale)

        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
        )
        editor_chat = "2220000002"
        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            max_quiet_hours_hold_age_hours=12,
            telegram_delivery_enabled=False,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
        )
        orch = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(settings=settings, transport=transport, repository=self.repo),
        )
        res = orch.run(now=morning)
        self.assertTrue(res.success)
        self.assertEqual(res.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 0)

        fresh_row = self._get_notification_row(fresh.notification_id)
        stale_row = self._get_notification_row(stale.notification_id)
        self.assertEqual(fresh_row["status"], DeliveryStatus.HELD_QUIET_HOURS.value)
        self.assertIsNone(fresh_row["lease_worker_id"])
        self.assertEqual(stale_row["status"], DeliveryStatus.EXPIRED_STALE.value)

    def test_dry_run_preserves_held_queue_with_zero_http_and_zero_count(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        held = self._make_held_record("NOTIF-HELD-DRYRUN", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held)

        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
        )
        editor_chat = "2220000002"
        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
        )
        orch = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(settings=settings, transport=transport, repository=self.repo),
        )
        res = orch.run(dry_run=True, now=morning)
        self.assertTrue(res.success)
        self.assertEqual(res.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 0)
        row = self._get_notification_row(held.notification_id)
        self.assertEqual(row["status"], DeliveryStatus.HELD_QUIET_HOURS.value)
        self.assertIsNone(row["lease_worker_id"])

    def test_missing_unauthorized_or_wrong_role_recipient_fails_closed_before_claim(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        held = self._make_held_record("NOTIF-HELD-RECIP", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held)

        cases = [
            (
                "missing_primary_editor",
                Settings(
                    sqlite_db_path=self.db_path,
                    ai_evaluation_enabled=True,
                    quiet_hours_enabled=False,
                    telegram_delivery_enabled=True,
                    telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
                    telegram_primary_editor_chat_id="",
                    telegram_chat_id="1110000001",
                    telegram_allowed_chat_ids=["1110000001"],
                ),
            ),
            (
                "unallowlisted_primary_editor",
                Settings(
                    sqlite_db_path=self.db_path,
                    ai_evaluation_enabled=True,
                    quiet_hours_enabled=False,
                    telegram_delivery_enabled=True,
                    telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
                    telegram_primary_editor_chat_id="2220000002",
                    telegram_chat_id="1110000001",
                    telegram_allowed_chat_ids=["1110000001"],
                ),
            ),
            (
                "group_chat_primary_editor",
                Settings(
                    sqlite_db_path=self.db_path,
                    ai_evaluation_enabled=True,
                    quiet_hours_enabled=False,
                    telegram_delivery_enabled=True,
                    telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
                    telegram_primary_editor_chat_id="-1002220000002",
                    telegram_allowed_chat_ids=["-1002220000002"],
                ),
            ),
        ]

        for label, cfg in cases:
            with self.subTest(case=label):
                http_calls: list[httpx.Request] = []
                transport = httpx.MockTransport(
                    lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
                )
                orch = RadarOrchestrator(
                    settings=cfg,
                    repository=self.repo,
                    source=MockNewsSource([]),
                    ai_engine=MockAIEngine([]),
                    notifier=TelegramNotificationChannel(settings=cfg, transport=transport, repository=self.repo),
                )
                res = orch.run(now=morning)
                self.assertTrue(res.success)
                self.assertEqual(res.notifications_dispatched, 0)
                self.assertEqual(len(http_calls), 0)
                row = self._get_notification_row(held.notification_id)
                self.assertEqual(row["status"], DeliveryStatus.HELD_QUIET_HOURS.value)
                self.assertIsNone(row["lease_worker_id"])

    def test_ambiguous_outcomes_preserve_delivery_uncertain_and_block_resend_across_restarts(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        editor_chat = "2220000002"
        bot_token = "123456:SYNTHETIC-TEST-TOKEN"

        def make_timeout(req: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("Simulated read timeout", request=req)

        def make_transport_err(req: httpx.Request) -> httpx.Response:
            raise httpx.RemoteProtocolError("Connection closed mid-response", request=req)

        def make_500(req: httpx.Request) -> httpx.Response:
            return httpx.Response(500, text="Internal Server Error")

        def make_504(req: httpx.Request) -> httpx.Response:
            return httpx.Response(504, json={"ok": False, "description": "Gateway Timeout"})

        scenarios = [
            ("timeout", make_timeout),
            ("transport_error", make_transport_err),
            ("http_500", make_500),
            ("http_504", make_504),
        ]

        for idx, (label, handler_fn) in enumerate(scenarios):
            with self.subTest(scenario=label):
                db_sub = Path(self.temp_dir.name) / f"unc_{idx}.db"
                repo1 = SqliteStateRepository(db_sub)
                notif_id = f"NOTIF-UNC-{idx}"
                repo1.record_notification(self._make_held_record(notif_id, story_id=f"STORY-UNC-{idx}", sent_at=morning - timedelta(hours=1)))

                http_calls: list[httpx.Request] = []

                def wrapped_handler(req: httpx.Request, fn=handler_fn, calls=http_calls) -> httpx.Response:
                    calls.append(req)
                    return fn(req)

                settings = Settings(
                    sqlite_db_path=db_sub,
                    ai_evaluation_enabled=True,
                    quiet_hours_enabled=False,
                    telegram_delivery_enabled=True,
                    telegram_bot_token=bot_token,
                    telegram_primary_editor_chat_id=editor_chat,
                    telegram_allowed_chat_ids=[editor_chat],
                    telegram_max_retries=3,
                    telegram_retry_backoff_base=0.0,
                )
                orch1 = RadarOrchestrator(
                    settings=settings,
                    repository=repo1,
                    source=MockNewsSource([]),
                    ai_engine=MockAIEngine([]),
                    notifier=TelegramNotificationChannel(
                        settings=settings,
                        transport=httpx.MockTransport(wrapped_handler),
                        repository=repo1,
                    ),
                )
                res1 = orch1.run(now=morning)
                self.assertTrue(res1.success)
                self.assertEqual(res1.notifications_dispatched, 0)
                self.assertEqual(len(http_calls), 1)

                row1 = self._get_notification_row(notif_id, repo1)
                self.assertEqual(row1["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)
                self.assertIsNone(row1["lease_worker_id"])
                deliv1 = repo1.get_telegram_delivery(editor_chat, notif_id)
                self.assertIsNotNone(deliv1)
                self.assertEqual(deliv1.status, DeliveryStatus.DELIVERY_UNCERTAIN)

                # Repeat run on same & reconstructed repository/orchestrator must send 0 HTTP requests
                repo2 = SqliteStateRepository(db_sub)
                orch2 = RadarOrchestrator(
                    settings=settings,
                    repository=repo2,
                    source=MockNewsSource([]),
                    ai_engine=MockAIEngine([]),
                    notifier=TelegramNotificationChannel(
                        settings=settings,
                        transport=httpx.MockTransport(wrapped_handler),
                        repository=repo2,
                    ),
                )
                res2 = orch2.run(now=morning + timedelta(minutes=15))
                self.assertTrue(res2.success)
                self.assertEqual(res2.notifications_dispatched, 0)
                self.assertEqual(len(http_calls), 1)
                row2 = self._get_notification_row(notif_id, repo2)
                self.assertEqual(row2["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)

    def test_expired_dispatch_lease_recovers_to_uncertain_without_blind_retransmission(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        editor_chat = "2220000002"
        held = self._make_held_record("NOTIF-ORPHAN-LEASE", sent_at=morning - timedelta(hours=2))
        self.repo.record_notification(held)

        # Simulate crashed worker that claimed the notification 10 minutes ago (180s lease expired)
        claimed = self.repo.claim_notification_for_dispatch(
            notification_id=held.notification_id,
            story_id=held.story_id,
            kind=held.kind,
            headline_tr=held.headline_tr,
            score=held.score,
            message_text=held.message_text,
            worker_id="crashed-worker-1",
            lease_seconds=180,
            now=morning - timedelta(minutes=10),
        )
        self.assertTrue(claimed)

        http_calls: list[httpx.Request] = []
        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_retry_backoff_base=0.0,
        )
        orch = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(
                    lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
                ),
                repository=self.repo,
            ),
        )
        res = orch.run(now=morning)
        self.assertTrue(res.success)
        self.assertEqual(res.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 0)

        row = self._get_notification_row(held.notification_id)
        self.assertEqual(row["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)
        self.assertIsNone(row["lease_worker_id"])

    def test_known_pre_delivery_http_403_distinguished_from_uncertain(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        editor_chat = "2220000002"
        held = self._make_held_record("NOTIF-403-FAIL", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held)

        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (
                http_calls.append(req),
                httpx.Response(403, json={"ok": False, "description": "Forbidden: bot was blocked"}),
            )[1]
        )
        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_retry_backoff_base=0.0,
        )
        orch = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(settings=settings, transport=transport, repository=self.repo),
        )
        res = orch.run(now=morning)
        self.assertTrue(res.success)
        self.assertEqual(res.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 1)
        row = self._get_notification_row(held.notification_id)
        self.assertEqual(row["status"], DeliveryStatus.FAILED.value)
        deliv = self.repo.get_telegram_delivery(editor_chat, held.notification_id)
        self.assertIsNotNone(deliv)
        self.assertEqual(deliv.status, DeliveryStatus.FAILED)

    def test_turso_mock_hrana_held_drain_and_uncertain_parity(self):
        conn = sqlite3.connect(":memory:")
        try:
            hrana_transport = create_mock_hrana_transport(conn)
            turso_repo = TursoStateRepository(
                database_url="libsql://efso-test.turso.io",
                auth_token="mock-turso-token",
                transport=hrana_transport,
                init_schema=True,
            )
            morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
            editor_chat = "2220000002"

            held_ok = self._make_held_record("NOTIF-TURSO-OK", story_id="STORY-T-OK", sent_at=morning - timedelta(hours=1))
            held_unc = self._make_held_record("NOTIF-TURSO-UNC", story_id="STORY-T-UNC", sent_at=morning - timedelta(minutes=30))
            turso_repo.record_notification(held_ok)
            turso_repo.record_notification(held_unc)

            # 1. Disabled delivery preserves both held records
            disabled_cfg = Settings(
                storage_mode="turso",
                turso_database_url="libsql://efso-test.turso.io",
                turso_auth_token="mock-turso-token",
                ai_evaluation_enabled=True,
                quiet_hours_enabled=False,
                telegram_delivery_enabled=False,
                telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
                telegram_primary_editor_chat_id=editor_chat,
                telegram_allowed_chat_ids=[editor_chat],
            )
            tg_calls: list[httpx.Request] = []
            tg_transport_disabled = httpx.MockTransport(
                lambda req: (tg_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
            )
            orch_dis = RadarOrchestrator(
                settings=disabled_cfg,
                repository=turso_repo,
                source=MockNewsSource([]),
                ai_engine=MockAIEngine([]),
                notifier=TelegramNotificationChannel(settings=disabled_cfg, transport=tg_transport_disabled, repository=turso_repo),
            )
            res_dis = orch_dis.run(now=morning)
            self.assertEqual(res_dis.notifications_dispatched, 0)
            self.assertEqual(len(tg_calls), 0)
            self.assertEqual(len(turso_repo.get_held_notifications(now=morning)), 2)

            # 2. Enabled delivery: first item succeeds (200), second times out (DELIVERY_UNCERTAIN)
            enabled_cfg = disabled_cfg.model_copy(update={"telegram_delivery_enabled": True, "telegram_retry_backoff_base": 0.0})

            def mixed_handler(req: httpx.Request) -> httpx.Response:
                tg_calls.append(req)
                if len(tg_calls) == 1:
                    return httpx.Response(200, json={"ok": True, "result": {"message_id": 701}})
                raise httpx.ReadTimeout("Simulated Turso-backed Telegram timeout", request=req)

            orch_live = RadarOrchestrator(
                settings=enabled_cfg,
                repository=turso_repo,
                source=MockNewsSource([]),
                ai_engine=MockAIEngine([]),
                notifier=TelegramNotificationChannel(
                    settings=enabled_cfg,
                    transport=httpx.MockTransport(mixed_handler),
                    repository=turso_repo,
                ),
            )
            res_live = orch_live.run(now=morning)
            self.assertEqual(res_live.notifications_dispatched, 1)
            self.assertEqual(len(tg_calls), 2)

            row_ok = self._get_notification_row(held_ok.notification_id, turso_repo)
            row_unc = self._get_notification_row(held_unc.notification_id, turso_repo)
            self.assertEqual(row_ok["status"], DeliveryStatus.SENT.value)
            self.assertEqual(row_unc["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)

            # 3. Reconstructed TursoStateRepository + Orchestrator sends 0 additional HTTP requests
            turso_repo_reconstructed = TursoStateRepository(
                database_url="libsql://efso-test.turso.io",
                auth_token="mock-turso-token",
                transport=hrana_transport,
                init_schema=False,
            )
            orch_reconstructed = RadarOrchestrator(
                settings=enabled_cfg,
                repository=turso_repo_reconstructed,
                source=MockNewsSource([]),
                ai_engine=MockAIEngine([]),
                notifier=TelegramNotificationChannel(
                    settings=enabled_cfg,
                    transport=httpx.MockTransport(mixed_handler),
                    repository=turso_repo_reconstructed,
                ),
            )
            res_repeat = orch_reconstructed.run(now=morning + timedelta(minutes=10))
            self.assertEqual(res_repeat.notifications_dispatched, 0)
            self.assertEqual(len(tg_calls), 2)
        finally:
            conn.close()

    def test_malformed_200_ack_during_held_drain_latches_uncertain_and_blocks_restart_resend(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        editor_chat = "2220000002"
        held = self._make_held_record("NOTIF-HELD-BADACK", story_id="STORY-HELD-BADACK", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held)

        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_retry_backoff_base=0.0,
        )
        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": "false", "result": {"message_id": 1}}))[1]
        )
        orch = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(settings=settings, transport=transport, repository=self.repo),
        )
        res1 = orch.run(now=morning)
        self.assertEqual(res1.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 1)
        row = self._get_notification_row(held.notification_id)
        self.assertEqual(row["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)
        self.assertEqual(self.repo.get_telegram_delivery(editor_chat, held.notification_id).status, DeliveryStatus.DELIVERY_UNCERTAIN)

        reopened = SqliteStateRepository(self.db_path)
        orch_restart = RadarOrchestrator(
            settings=settings,
            repository=reopened,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(
                    lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 99}}))[1]
                ),
                repository=reopened,
            ),
        )
        res2 = orch_restart.run(now=morning + timedelta(minutes=5))
        self.assertEqual(res2.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 1)

    def test_lease_expiry_during_mocked_http_dispatch_rejects_stale_finalization_and_latches_uncertain(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        editor_chat = "2220000002"
        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_retry_backoff_base=0.0,
        )

        # Case A: lease expires during HTTP 200 dispatch (elapsed 240s > 180s lease)
        held_200 = self._make_held_record("NOTIF-EXP-HTTP200", story_id="STORY-EXP-200", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held_200)
        clock_state = {"now": morning}
        http_calls: list[httpx.Request] = []

        def slow_200_handler(req: httpx.Request) -> httpx.Response:
            http_calls.append(req)
            clock_state["now"] = clock_state["now"] + timedelta(seconds=240)
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 555}})

        orch_slow_200 = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(slow_200_handler),
                repository=self.repo,
            ),
            clock=lambda: clock_state["now"],
        )
        res_slow = orch_slow_200.run(now=None)
        self.assertEqual(res_slow.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 1)
        row_200 = self._get_notification_row(held_200.notification_id)
        self.assertEqual(row_200["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)
        self.assertIsNone(row_200["delivered_at"])

        # Restart does not retransmit
        reopened = SqliteStateRepository(self.db_path)
        res_restart = RadarOrchestrator(
            settings=settings,
            repository=reopened,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(
                    lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 556}}))[1]
                ),
                repository=reopened,
            ),
        ).run(now=morning + timedelta(minutes=10))
        self.assertEqual(res_restart.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 1)

        # Case B: lease expires during HTTP 403 dispatch -> cannot finalize as FAILED after expiry; latches DELIVERY_UNCERTAIN
        held_403 = self._make_held_record("NOTIF-EXP-HTTP403", story_id="STORY-EXP-403", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held_403)
        clock_403 = {"now": morning + timedelta(minutes=20)}

        def slow_403_handler(req: httpx.Request) -> httpx.Response:
            http_calls.append(req)
            clock_403["now"] = clock_403["now"] + timedelta(seconds=240)
            return httpx.Response(403, json={"ok": False, "description": "Forbidden"})

        res_403 = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(slow_403_handler),
                repository=self.repo,
            ),
            clock=lambda: clock_403["now"],
        ).run(now=None)
        self.assertEqual(res_403.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 2)
        self.assertEqual(self._get_notification_row(held_403.notification_id)["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)

    def test_preclaim_reconciliation_race_preserves_competing_dispatch_claim(self):
        morning = datetime(2026, 10, 12, 9, 0, tzinfo=timezone.utc)
        editor_chat = "2220000002"
        from efso_radar.domain import TelegramDeliveryRecord

        held = self._make_held_record("NOTIF-RECON-RACE-ORCH", story_id="STORY-RECON-ORCH", sent_at=morning - timedelta(hours=1))
        self.repo.record_notification(held)
        self.repo.record_telegram_delivery(
            TelegramDeliveryRecord(
                delivery_id=f"DELIV-{held.notification_id}",
                message_key=held.notification_id,
                recipient_role="PRIMARY_EDITOR",
                recipient_chat_id=editor_chat,
                category=TelegramNotificationCategory.VERIFIED_BREAKING,
                status=DeliveryStatus.SENT,
                attempt_count=1,
                max_attempts=1,
                created_at=morning - timedelta(minutes=5),
                updated_at=morning - timedelta(minutes=5),
                sent_at=morning - timedelta(minutes=5),
            )
        )

        # Wrap get_telegram_delivery to simulate a competing worker claiming the held row right before reconciliation updates it
        orig_get_delivery = self.repo.get_telegram_delivery

        def racing_get_delivery(chat_id: str, msg_key: str):
            res = orig_get_delivery(chat_id, msg_key)
            if msg_key == held.notification_id:
                self.repo.claim_notification_for_dispatch(
                    notification_id=held.notification_id,
                    story_id=held.story_id,
                    kind=held.kind,
                    headline_tr=held.headline_tr,
                    score=held.score,
                    message_text=held.message_text,
                    worker_id="competing-worker",
                    lease_seconds=300,
                    now=morning,
                )
            return res

        self.repo.get_telegram_delivery = racing_get_delivery  # type: ignore[method-assign]

        settings = Settings(
            sqlite_db_path=self.db_path,
            ai_evaluation_enabled=True,
            quiet_hours_enabled=False,
            telegram_delivery_enabled=True,
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
        )
        http_calls: list[httpx.Request] = []
        res = RadarOrchestrator(
            settings=settings,
            repository=self.repo,
            source=MockNewsSource([]),
            ai_engine=MockAIEngine([]),
            notifier=TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(
                    lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
                ),
                repository=self.repo,
            ),
        ).run(now=morning)

        self.assertEqual(res.notifications_dispatched, 0)
        self.assertEqual(len(http_calls), 0)
        row = self._get_notification_row(held.notification_id)
        self.assertEqual(row["status"], DeliveryStatus.DISPATCHING.value)
        self.assertEqual(row["lease_worker_id"], "competing-worker")
        self.assertIsNotNone(row["lease_expires_at"])


if __name__ == "__main__":
    unittest.main()
