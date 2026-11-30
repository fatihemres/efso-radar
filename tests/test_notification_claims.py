"""Tests for durable notification claims, lease management, recovery, and quiet-hours staleness pruning.

Verifies mutual exclusion during dispatch, recovery of orphaned in-flight claims,
and pruning of stale overnight notifications across both SQLite and Turso repositories.
"""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from efso_radar.domain import DeliveryStatus, EditorialKind, NotificationRecord, utc_now
from efso_radar.repositories.sqlite import SqliteStateRepository
from efso_radar.repositories.turso import TursoStateRepository
from tests.test_repository_parity import create_mock_hrana_transport


class NotificationClaimsContractMixin:
    """Contract tests for notification claiming and reliability."""

    now: datetime
    repo: Any

    def test_claim_lease_mutual_exclusion(self):
        notif_id = "NOTIF-TEST-1"
        story_id = "EFSO-STORY-1"

        # Worker 1 successfully claims notification
        claimed_w1 = self.repo.claim_notification_for_dispatch(
            notification_id=notif_id,
            story_id=story_id,
            kind=EditorialKind.NEW,
            headline_tr="Büyük Haber Başlığı",
            score=95,
            message_text="Alert text",
            worker_id="worker-alpha",
            lease_seconds=300,
        )
        self.assertTrue(claimed_w1)

        # Worker 2 attempts to claim while Worker 1 lease is active -> denied
        claimed_w2 = self.repo.claim_notification_for_dispatch(
            notification_id=notif_id,
            story_id=story_id,
            kind=EditorialKind.NEW,
            headline_tr="Büyük Haber Başlığı",
            score=95,
            message_text="Alert text",
            worker_id="worker-beta",
            lease_seconds=300,
        )
        self.assertFalse(claimed_w2)

        # Worker 1 confirms successful delivery
        self.repo.mark_notification_delivered(notif_id, self.now)

        # Worker 2 cannot claim an already SENT notification
        claimed_w2_again = self.repo.claim_notification_for_dispatch(
            notification_id=notif_id,
            story_id=story_id,
            kind=EditorialKind.NEW,
            headline_tr="Büyük Haber Başlığı",
            score=95,
            message_text="Alert text",
            worker_id="worker-beta",
            lease_seconds=300,
        )
        self.assertFalse(claimed_w2_again)

    def test_record_notification_failure(self):
        notif_id = "NOTIF-TEST-FAIL"
        story_id = "EFSO-STORY-FAIL"

        self.repo.claim_notification_for_dispatch(
            notification_id=notif_id,
            story_id=story_id,
            kind=EditorialKind.NEW,
            headline_tr="Hata Test Başlığı",
            score=88,
            message_text="Alert text",
            worker_id="worker-1",
            lease_seconds=120,
        )

        self.repo.record_notification_failure(notif_id, "Telegram HTTP 429 Too Many Requests")

        # Notification can now be re-claimed after failure if appropriate
        claimed_retry = self.repo.claim_notification_for_dispatch(
            notification_id=notif_id,
            story_id=story_id,
            kind=EditorialKind.NEW,
            headline_tr="Hata Test Başlığı",
            score=88,
            message_text="Alert text",
            worker_id="worker-2",
            lease_seconds=120,
        )
        self.assertTrue(claimed_retry)

    def _fetch_notif_row(self, notif_id: str, repo: Any = None):
        target = repo or self.repo
        if hasattr(target, "_connection"):
            with target._connection() as conn:
                row = conn.execute(
                    "SELECT status, delivered_at, lease_worker_id, lease_expires_at, error_message "
                    "FROM notifications WHERE notification_id = ?",
                    (notif_id,),
                ).fetchone()
                return dict(row) if row else None
        res = target.client.execute(
            "SELECT status, delivered_at, lease_worker_id, lease_expires_at, error_message "
            "FROM notifications WHERE notification_id = ?",
            [notif_id],
        )
        return res.fetchone()

    def test_recover_orphaned_dispatch_claims(self):
        notif_id = "NOTIF-TEST-ORPHAN"
        story_id = "EFSO-STORY-ORPHAN"

        # Claim with very short lease (simulating lease in the past)
        expired_time = (utc_now() - timedelta(minutes=10)).isoformat()
        if hasattr(self.repo, "_connection"):
            with self.repo._connection() as conn:
                conn.execute(
                    """
                    INSERT INTO notifications
                    (notification_id, story_id, kind, channel, sent_at, status,
                     message_text, headline_tr, score, lease_worker_id, lease_expires_at)
                    VALUES (?, ?, 'NEW', 'TELEGRAM', ?, 'DISPATCHING', 'Msg', 'Title', 90, 'crashed-worker', ?)
                    """,
                    (notif_id, story_id, utc_now().isoformat(), expired_time),
                )
        else:
            self.repo.client.execute(
                """
                INSERT INTO notifications
                (notification_id, story_id, kind, channel, sent_at, status,
                 message_text, headline_tr, score, lease_worker_id, lease_expires_at)
                VALUES (?, ?, 'NEW', 'TELEGRAM', ?, 'DISPATCHING', 'Msg', 'Title', 90, 'crashed-worker', ?)
                """,
                [notif_id, story_id, utc_now().isoformat(), expired_time],
            )

        recovered = self.repo.recover_expired_dispatch_claims()
        self.assertEqual(recovered, 1)

        row = self._fetch_notif_row(notif_id)
        self.assertEqual(row["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)
        self.assertIsNone(row["lease_worker_id"])
        self.assertIsNone(row["lease_expires_at"])

        # Expired-lease recovery into DELIVERY_UNCERTAIN must block blind reclaim
        self.assertFalse(
            self.repo.claim_notification_for_dispatch(
                notification_id=notif_id,
                story_id=story_id,
                kind=EditorialKind.NEW,
                headline_tr="Title",
                score=90,
                message_text="Msg",
                worker_id="worker-next",
                lease_seconds=300,
            )
        )

    def test_non_claimable_states_cannot_be_reclaimed_by_same_or_competing_worker(self):
        non_claimable_statuses = [
            DeliveryStatus.SENT,
            DeliveryStatus.DELIVERY_UNCERTAIN,
            DeliveryStatus.DISPATCHING,
            DeliveryStatus.EXPIRED_STALE,
            DeliveryStatus.SKIPPED_BELOW_THRESHOLD,
            DeliveryStatus.QUEUED_FOR_DIGEST,
            DeliveryStatus.HELD_FOR_VERIFICATION,
            DeliveryStatus.HELD_FOR_SENSITIVE_REVIEW,
        ]
        for idx, st in enumerate(non_claimable_statuses):
            with self.subTest(status=st.value):
                notif_id = f"NOTIF-NONCLAIM-{idx}"
                self.repo.record_notification(
                    NotificationRecord(
                        notification_id=notif_id,
                        story_id=f"STORY-NONCLAIM-{idx}",
                        kind=EditorialKind.NEW,
                        sent_at=self.now,
                        status=st,
                        message_text="Msg",
                        headline_tr="Title",
                        score=90,
                    )
                )
                for worker in ("worker-alpha", "worker-beta"):
                    self.assertFalse(
                        self.repo.claim_notification_for_dispatch(
                            notification_id=notif_id,
                            story_id=f"STORY-NONCLAIM-{idx}",
                            kind=EditorialKind.NEW,
                            headline_tr="Title",
                            score=90,
                            message_text="Msg",
                            worker_id=worker,
                            lease_seconds=300,
                            now=self.now,
                        )
                    )
                row = self._fetch_notif_row(notif_id)
                self.assertEqual(row["status"], st.value)

    def test_expired_dispatching_lease_cannot_be_blindly_reclaimed_by_any_worker(self):
        notif_id = "NOTIF-EXPIRED-DISPATCH"
        story_id = "STORY-EXPIRED-DISPATCH"
        t0 = self.now - timedelta(minutes=10)
        self.assertTrue(
            self.repo.claim_notification_for_dispatch(
                notification_id=notif_id,
                story_id=story_id,
                kind=EditorialKind.NEW,
                headline_tr="Title",
                score=90,
                message_text="Msg",
                worker_id="worker-alpha",
                lease_seconds=60,
                now=t0,
            )
        )
        # Even after lease expiry, neither worker-alpha nor worker-beta may blindly reclaim a DISPATCHING row
        for worker in ("worker-alpha", "worker-beta"):
            self.assertFalse(
                self.repo.claim_notification_for_dispatch(
                    notification_id=notif_id,
                    story_id=story_id,
                    kind=EditorialKind.NEW,
                    headline_tr="Title",
                    score=90,
                    message_text="Msg",
                    worker_id=worker,
                    lease_seconds=120,
                    now=self.now,
                )
            )

    def test_stale_owner_and_wrong_worker_finalization_rejected(self):
        notif_id = "NOTIF-STALE-OWNER"
        story_id = "STORY-STALE-OWNER"
        t0 = self.now
        self.assertTrue(
            self.repo.claim_notification_for_dispatch(
                notification_id=notif_id,
                story_id=story_id,
                kind=EditorialKind.NEW,
                headline_tr="Title",
                score=90,
                message_text="Msg",
                worker_id="worker-owner",
                lease_seconds=60,
                now=t0,
            )
        )

        # Wrong worker cannot mark delivered or record failure while lease is active
        self.assertFalse(
            self.repo.mark_notification_delivered(
                notif_id, t0, worker_id="worker-intruder", now=t0 + timedelta(seconds=10)
            )
        )
        self.assertFalse(
            self.repo.record_notification_failure(
                notif_id,
                "Intruder failure",
                status=DeliveryStatus.FAILED,
                worker_id="worker-intruder",
                now=t0 + timedelta(seconds=10),
            )
        )

        # After lease expires (at t0 + 120s), stale owner cannot finalize as SENT or downgrade to retryable FAILED
        t_expired = t0 + timedelta(seconds=120)
        self.assertFalse(
            self.repo.mark_notification_delivered(
                notif_id, t_expired, worker_id="worker-owner", now=t_expired
            )
        )
        self.assertFalse(
            self.repo.record_notification_failure(
                notif_id,
                "Stale owner downgrade",
                status=DeliveryStatus.FAILED,
                worker_id="worker-owner",
                now=t_expired,
            )
        )

        # Recovery transitions expired claim to DELIVERY_UNCERTAIN
        recovered = self.repo.recover_expired_dispatch_claims(now=t_expired)
        self.assertEqual(recovered, 1)
        row = self._fetch_notif_row(notif_id)
        self.assertEqual(row["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)

        # Even without worker_id, SENT/FAILED/record_notification cannot overwrite DELIVERY_UNCERTAIN
        self.assertFalse(self.repo.mark_notification_delivered(notif_id, t_expired))
        self.assertFalse(self.repo.record_notification_failure(notif_id, "Downgrade", status=DeliveryStatus.FAILED))
        self.repo.record_notification(
            NotificationRecord(
                notification_id=notif_id,
                story_id=story_id,
                kind=EditorialKind.NEW,
                sent_at=t_expired,
                status=DeliveryStatus.FAILED,
                message_text="Msg",
                headline_tr="Title",
                score=90,
            )
        )
        self.assertEqual(self._fetch_notif_row(notif_id)["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)

        # Reconstructed repository preserves DELIVERY_UNCERTAIN and blocks reclaim
        fresh_repo = self._reopen_repo()
        self.assertEqual(self._fetch_notif_row(notif_id, fresh_repo)["status"], DeliveryStatus.DELIVERY_UNCERTAIN.value)
        self.assertFalse(
            fresh_repo.claim_notification_for_dispatch(
                notification_id=notif_id,
                story_id=story_id,
                kind=EditorialKind.NEW,
                headline_tr="Title",
                score=90,
                message_text="Msg",
                worker_id="worker-restarted",
                lease_seconds=300,
                now=t_expired + timedelta(minutes=5),
            )
        )

    def test_record_notification_skips_preview_and_preserves_sent(self):
        preview_rec = NotificationRecord(
            notification_id="NOTIF-PREVIEW-SKIP",
            story_id="STORY-PREVIEW-SKIP",
            kind=EditorialKind.NEW,
            sent_at=self.now,
            status=DeliveryStatus.SENT,
            message_text="Preview",
            headline_tr="Preview",
            score=90,
            is_preview=True,
        )
        self.repo.record_notification(preview_rec)
        self.assertIsNone(self._fetch_notif_row("NOTIF-PREVIEW-SKIP"))

        real_rec = preview_rec.model_copy(update={"notification_id": "NOTIF-REAL-SENT", "is_preview": False})
        self.repo.record_notification(real_rec)
        self.assertEqual(self._fetch_notif_row("NOTIF-REAL-SENT")["status"], DeliveryStatus.SENT.value)

        # Attempting to overwrite SENT with FAILED via record_notification is ignored
        self.repo.record_notification(real_rec.model_copy(update={"status": DeliveryStatus.FAILED, "error_message": "bad"}))
        self.assertEqual(self._fetch_notif_row("NOTIF-REAL-SENT")["status"], DeliveryStatus.SENT.value)

    def test_stale_quiet_hours_notifications_expire(self):
        old_time = utc_now() - timedelta(hours=10)
        fresh_time = utc_now() - timedelta(hours=2)

        stale_record = NotificationRecord(
            notification_id="NOTIF-STALE",
            story_id="STORY-STALE",
            kind=EditorialKind.NEW,
            sent_at=old_time,
            status=DeliveryStatus.HELD_QUIET_HOURS,
            message_text="Eski magazin haberi",
            headline_tr="10 saat önceki haber",
            score=85,
        )
        fresh_record = NotificationRecord(
            notification_id="NOTIF-FRESH",
            story_id="STORY-FRESH",
            kind=EditorialKind.NEW,
            sent_at=fresh_time,
            status=DeliveryStatus.HELD_QUIET_HOURS,
            message_text="Taze magazin haberi",
            headline_tr="2 saat önceki haber",
            score=91,
        )

        self.repo.record_notification(stale_record)
        self.repo.record_notification(fresh_record)

        held_before = self.repo.get_held_notifications()
        self.assertEqual(len(held_before), 2)

        # Expire notifications older than 8 hours
        expired_count = self.repo.expire_stale_held_notifications(max_age_hours=8)
        self.assertEqual(expired_count, 1)

        held_after = self.repo.get_held_notifications()
        self.assertEqual(len(held_after), 1)
        self.assertEqual(held_after[0].notification_id, "NOTIF-FRESH")


class TestSqliteNotificationClaims(unittest.TestCase, NotificationClaimsContractMixin):
    def setUp(self):
        self.now = datetime(2026, 10, 11, 10, 0, tzinfo=timezone.utc)
        self.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.tmp.close()
        self.repo = SqliteStateRepository(Path(self.tmp.name))

    def _reopen_repo(self) -> SqliteStateRepository:
        return SqliteStateRepository(Path(self.tmp.name))

    def tearDown(self):
        try:
            Path(self.tmp.name).unlink(missing_ok=True)
        except Exception:
            pass


class TestTursoNotificationClaims(unittest.TestCase, NotificationClaimsContractMixin):
    def setUp(self):
        self.now = datetime(2026, 10, 11, 10, 0, tzinfo=timezone.utc)
        self.sqlite_conn = sqlite3.connect(":memory:")
        self.mock_transport = create_mock_hrana_transport(self.sqlite_conn)
        self.repo = TursoStateRepository(
            database_url="libsql://efso-test.turso.io",
            auth_token="mock-token-xyz",
            transport=self.mock_transport,
            init_schema=True,
        )

    def _reopen_repo(self) -> TursoStateRepository:
        return TursoStateRepository(
            database_url="libsql://efso-test.turso.io",
            auth_token="mock-token-xyz",
            transport=self.mock_transport,
            init_schema=False,
        )

    def tearDown(self):
        try:
            self.sqlite_conn.close()
        except Exception:
            pass
