"""Tests for notification formatters and Telegram channel."""
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import httpx

from efso_radar.config import Settings
from efso_radar.domain import (
    Article,
    DeliveryStatus,
    EditorialAssessment,
    EditorialKind,
    StoryCategory,
    SuggestedFormat,
    TelegramNotificationCategory,
)
from efso_radar.notifications.formatters import format_telegram_alert
from efso_radar.notifications.telegram import (
    TelegramDispatchOutcome,
    TelegramNotificationChannel,
)
from efso_radar.repositories.sqlite import SqliteStateRepository


class TestNotifications(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 10, 11, 10, 0, tzinfo=timezone.utc)
        self.article = Article.create("Sample Title", "https://news.com/art", "Test Source", self.now)
        self.assessment = EditorialAssessment(
            article_ids=[self.article.id],
            score=91,
            kind=EditorialKind.NEW,
            headline_tr="Harika <script>alert(1)</script> Haber",
            cover_title_tr="KAPAK & DETAY",
            caption_idea_tr="Caption metni 'alinti' içeriyor.",
            why_efso_tr="Neden değerli?",
            suggested_format=SuggestedFormat.POST,
            category=StoryCategory.GLOBAL,
            supporting_articles=[self.article],
        )

    def test_telegram_html_escaping(self):
        text = format_telegram_alert(self.assessment)
        self.assertNotIn("<script>", text)
        self.assertIn("&lt;script&gt;", text)
        self.assertIn("&amp;", text)

    def test_telegram_update_development_block(self):
        update_assessment = EditorialAssessment(
            article_ids=[self.article.id],
            score=93,
            kind=EditorialKind.UPDATE,
            parent_story_id="STORY-1",
            development_tr="Önemli yeni gelişme yaşandı.",
            headline_tr="Gelişme Başlığı",
            cover_title_tr="GELİŞME KAPAĞI",
            caption_idea_tr="Caption metni.",
            why_efso_tr="Neden değerli?",
            suggested_format=SuggestedFormat.POST,
            category=StoryCategory.GLOBAL,
            supporting_articles=[self.article],
        )
        text = format_telegram_alert(update_assessment)
        self.assertIn("Ne değişti?", text)
        self.assertIn("Önemli yeni gelişme yaşandı.", text)

    def test_telegram_dry_run_dispatch(self):
        settings = Settings(telegram_bot_token="", telegram_chat_id="")
        channel = TelegramNotificationChannel(settings)
        record = channel.send(self.assessment, "STORY-123", dry_run=True)
        self.assertEqual(record.status, DeliveryStatus.SENT)
        self.assertTrue(record.is_preview)
        self.assertEqual(record.story_id, "STORY-123")
        self.assertIsNotNone(channel.last_dispatch_result)
        self.assertEqual(channel.last_dispatch_result.outcome, TelegramDispatchOutcome.PREVIEW_ONLY)
        self.assertFalse(channel.last_dispatch_result.confirmed_new_delivery)

    def test_primary_editor_only_live_delivery_without_admin_chat_id(self):
        """send() and send_digest_batch() succeed with PRIMARY_EDITOR only and empty ADMIN telegram_chat_id."""
        editor_chat = "2220000002"
        bot_token = "123456:SYNTHETIC-TEST-TOKEN-EDITOR-ONLY"
        settings = Settings(
            telegram_bot_token=bot_token,
            telegram_chat_id="",  # No ADMIN ID configured
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_delivery_enabled=True,
            telegram_retry_backoff_base=0.0,
        )
        http_calls: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            http_calls.append(request)
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 500 + len(http_calls)}})

        with tempfile.TemporaryDirectory() as tmpdir:
            repo = SqliteStateRepository(Path(tmpdir) / "pe_only.db")
            channel = TelegramNotificationChannel(
                settings=settings,
                transport=httpx.MockTransport(handler),
                repository=repo,
            )

            rec1 = channel.send(
                assessment=self.assessment,
                story_id="STORY-PE-ONLY-1",
                category=TelegramNotificationCategory.VERIFIED_BREAKING,
                dry_run=False,
                now=self.now,
            )
            self.assertEqual(rec1.status, DeliveryStatus.SENT)
            self.assertFalse(rec1.is_preview)
            self.assertEqual(channel.last_dispatch_result.outcome, TelegramDispatchOutcome.CONFIRMED_SENT)
            self.assertTrue(channel.last_dispatch_result.confirmed_new_delivery)
            self.assertEqual(len(http_calls), 1)
            self.assertEqual(json.loads(http_calls[0].content.decode("utf-8"))["chat_id"], editor_chat)

            rec2 = channel.send_digest_batch(
                assessments=[self.assessment],
                notification_id="DIGEST-PE-ONLY-1",
                dry_run=False,
                now=self.now,
            )
            self.assertEqual(rec2.status, DeliveryStatus.SENT)
            self.assertFalse(rec2.is_preview)
            self.assertEqual(channel.last_dispatch_result.outcome, TelegramDispatchOutcome.CONFIRMED_SENT)
            self.assertEqual(len(http_calls), 2)
            self.assertEqual(json.loads(http_calls[1].content.decode("utf-8"))["chat_id"], editor_chat)

    def test_send_none_assessment_preview_and_rejection_paths(self):
        """send(assessment=None) returns safe structured preview and rejection records without AttributeError."""
        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
        )

        # 1. Operational health preview with empty settings and assessment=None
        empty_channel = TelegramNotificationChannel(Settings(telegram_bot_token="", telegram_chat_id=""), transport=transport)
        rec_empty_preview = empty_channel.send(
            assessment=None,
            story_id="SYS-HEALTH-1",
            category=TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT,
            dry_run=True,
            now=self.now,
        )
        self.assertEqual(rec_empty_preview.status, DeliveryStatus.SENT)
        self.assertTrue(rec_empty_preview.is_preview)
        self.assertEqual(rec_empty_preview.kind, EditorialKind.NEW)
        self.assertEqual(rec_empty_preview.headline_tr, "Efso Radar Bildirimi")
        self.assertEqual(rec_empty_preview.score, 100)
        self.assertEqual(rec_empty_preview.category, TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT)
        self.assertIn("Operational Health Report", rec_empty_preview.message_text)

        # 2. Operational health preview with disabled delivery & ADMIN configured
        admin_chat = "1110000001"
        editor_chat = "2220000002"
        disabled_settings = Settings(
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_chat_id=admin_chat,
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[admin_chat, editor_chat],
            telegram_delivery_enabled=False,
        )
        ch_dis = TelegramNotificationChannel(disabled_settings, transport=transport)
        rec_admin_preview = ch_dis.send(
            assessment=None,
            story_id="SYS-HEALTH-2",
            category=TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT,
            dry_run=False,
            now=self.now,
            custom_message="<b>Health Preview</b>",
        )
        self.assertEqual(rec_admin_preview.status, DeliveryStatus.SENT)
        self.assertTrue(rec_admin_preview.is_preview)
        self.assertEqual(rec_admin_preview.channel, "TELEGRAM_OPS")
        self.assertEqual(ch_dis.last_dispatch_result.outcome, TelegramDispatchOutcome.PREVIEW_ONLY)

        # 3. Rejection: unauthorized chat_id with assessment=None
        live_settings = disabled_settings.model_copy(update={"telegram_delivery_enabled": True})
        ch_live = TelegramNotificationChannel(live_settings, transport=transport)
        rec_unauth = ch_live.send(
            assessment=None,
            story_id="SYS-HEALTH-3",
            category=TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT,
            target_chat_id="999999999",
            dry_run=False,
            now=self.now,
        )
        self.assertEqual(rec_unauth.status, DeliveryStatus.FAILED)
        self.assertFalse(rec_unauth.is_preview)
        self.assertIn("Unauthorized recipient", rec_unauth.error_message or "")
        self.assertEqual(ch_live.last_dispatch_result.outcome, TelegramDispatchOutcome.FAILED_PRE_DISPATCH)

        # 4. Rejection: PRIMARY_EDITOR targeted with OPERATIONAL_HEALTH_REPORT and assessment=None
        rec_wrong_role = ch_live.send(
            assessment=None,
            story_id="SYS-HEALTH-4",
            category=TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT,
            target_chat_id=editor_chat,
            dry_run=False,
            now=self.now,
        )
        self.assertEqual(rec_wrong_role.status, DeliveryStatus.FAILED)
        self.assertIn("Recipient separation violation", rec_wrong_role.error_message or "")

        # 5. Rejection: Missing ADMIN when routing OPERATIONAL_HEALTH_REPORT with assessment=None
        no_admin_settings = Settings(
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_chat_id="",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_delivery_enabled=True,
        )
        ch_no_admin = TelegramNotificationChannel(no_admin_settings, transport=transport)
        rec_no_admin = ch_no_admin.send(
            assessment=None,
            story_id="SYS-HEALTH-5",
            category=TelegramNotificationCategory.OPERATIONAL_HEALTH_REPORT,
            dry_run=False,
            now=self.now,
        )
        self.assertEqual(rec_no_admin.status, DeliveryStatus.FAILED)
        self.assertIn("No authorized ADMIN recipient", rec_no_admin.error_message or "")
        self.assertEqual(len(http_calls), 0)

    def test_direct_dispatch_missing_token_fails_closed_before_claim_and_http(self):
        editor_chat = "2220000002"
        settings = Settings(
            telegram_bot_token="   ",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_delivery_enabled=True,
        )
        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}))[1]
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            repo = SqliteStateRepository(Path(tmpdir) / "notoken.db")
            channel = TelegramNotificationChannel(settings, transport=transport, repository=repo)
            rec = channel._dispatch_telegram(
                notification_id="NOTIF-NO-TOKEN-DIRECT",
                story_id="STORY-1",
                update_id=None,
                assessment=self.assessment,
                message_text="Hello",
                now=self.now,
                target_chat_id=editor_chat,
                category=TelegramNotificationCategory.VERIFIED_BREAKING,
                channel_name="TELEGRAM",
            )
            self.assertEqual(rec.status, DeliveryStatus.FAILED)
            self.assertEqual(len(http_calls), 0)
            self.assertIsNone(repo.get_telegram_delivery(editor_chat, "NOTIF-NO-TOKEN-DIRECT"))
            self.assertEqual(channel.last_dispatch_result.outcome, TelegramDispatchOutcome.FAILED_PRE_DISPATCH)

    def test_malformed_200_response_preserves_delivery_uncertain(self):
        editor_chat = "2220000002"
        settings = Settings(
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_delivery_enabled=True,
            telegram_max_retries=3,
            telegram_retry_backoff_base=0.0,
        )
        http_calls: list[httpx.Request] = []
        transport = httpx.MockTransport(
            lambda req: (http_calls.append(req), httpx.Response(200, content=b"not-valid-json"))[1]
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            repo = SqliteStateRepository(Path(tmpdir) / "badjson.db")
            channel = TelegramNotificationChannel(settings, transport=transport, repository=repo)
            rec = channel.send(
                assessment=self.assessment,
                story_id="STORY-BADJSON",
                dry_run=False,
                now=self.now,
            )
            self.assertEqual(rec.status, DeliveryStatus.DELIVERY_UNCERTAIN)
            self.assertEqual(len(http_calls), 1)
            self.assertEqual(channel.last_dispatch_result.outcome, TelegramDispatchOutcome.DELIVERY_UNCERTAIN)
            stored = repo.get_telegram_delivery(editor_chat, rec.notification_id)
            self.assertIsNotNone(stored)
            self.assertEqual(stored.status, DeliveryStatus.DELIVERY_UNCERTAIN)

    def test_strict_telegram_acknowledgement_validation_matrix(self):
        """Strict HTTP 200 acknowledgement validation classifies incomplete/malformed/contradictory payloads as DELIVERY_UNCERTAIN."""
        editor_chat = "2220000002"
        base_settings = Settings(
            telegram_bot_token="123456:SYNTHETIC-TEST-TOKEN",
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[editor_chat],
            telegram_delivery_enabled=True,
            telegram_max_retries=3,
            telegram_retry_backoff_base=0.0,
        )

        uncertain_cases = [
            ("empty_dict", 200, {}),
            ("missing_ok", 200, {"result": {"message_id": 123}}),
            ("ok_str_true", 200, {"ok": "true", "result": {"message_id": 123}}),
            ("ok_str_false", 200, {"ok": "false", "result": {"message_id": 123}}),
            ("ok_int_one", 200, {"ok": 1, "result": {"message_id": 123}}),
            ("ok_int_zero", 200, {"ok": 0}),
            ("ok_none", 200, {"ok": None, "result": {"message_id": 123}}),
            ("missing_result", 200, {"ok": True}),
            ("null_result", 200, {"ok": True, "result": None}),
            ("list_result", 200, {"ok": True, "result": [{"message_id": 1}]}),
            ("str_result", 200, {"ok": True, "result": "ok"}),
            ("missing_message_id", 200, {"ok": True, "result": {}}),
            ("null_message_id", 200, {"ok": True, "result": {"message_id": None}}),
            ("bool_true_message_id", 200, {"ok": True, "result": {"message_id": True}}),
            ("bool_false_message_id", 200, {"ok": True, "result": {"message_id": False}}),
            ("str_message_id", 200, {"ok": True, "result": {"message_id": "123"}}),
            ("zero_message_id", 200, {"ok": True, "result": {"message_id": 0}}),
            ("negative_message_id", 200, {"ok": True, "result": {"message_id": -7}}),
            ("ok_true_with_error_code", 200, {"ok": True, "error_code": 500, "result": {"message_id": 5}}),
            ("bare_ok_false", 200, {"ok": False}),
            ("ok_false_with_result", 200, {"ok": False, "error_code": 400, "description": "bad", "result": {"message_id": 9}}),
            ("ok_false_with_5xx_code", 200, {"ok": False, "error_code": 502, "description": "Bad gateway"}),
            ("http_202_accepted", 202, {"ok": True, "result": {"message_id": 123}}),
            ("http_408_timeout", 408, {"ok": False, "error_code": 408, "description": "Request Timeout"}),
        ]

        for idx, (label, status_code, body) in enumerate(uncertain_cases):
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory() as tmpdir:
                    db_path = Path(tmpdir) / f"{label}.db"
                    repo = SqliteStateRepository(db_path)
                    calls: list[httpx.Request] = []
                    transport = httpx.MockTransport(
                        lambda req, sc=status_code, b=body, c=calls: (c.append(req), httpx.Response(sc, json=b))[1]
                    )
                    channel = TelegramNotificationChannel(base_settings, transport=transport, repository=repo)
                    story_id = f"STORY-ACK-{idx}"
                    rec = channel.send(assessment=self.assessment, story_id=story_id, dry_run=False, now=self.now)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(rec.status, DeliveryStatus.DELIVERY_UNCERTAIN)
                    self.assertEqual(channel.last_dispatch_result.outcome, TelegramDispatchOutcome.DELIVERY_UNCERTAIN)
                    self.assertFalse(channel.last_dispatch_result.confirmed_new_delivery)
                    outbox = repo.get_telegram_delivery(editor_chat, rec.notification_id)
                    self.assertIsNotNone(outbox)
                    self.assertEqual(outbox.status, DeliveryStatus.DELIVERY_UNCERTAIN)

                    # Reconstructed repository + channel blocks resend with 0 additional HTTP requests
                    repo_reopened = SqliteStateRepository(db_path)
                    channel_reopened = TelegramNotificationChannel(
                        base_settings,
                        transport=httpx.MockTransport(
                            lambda req, c=calls: (c.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 999}}))[1]
                        ),
                        repository=repo_reopened,
                    )
                    rec_repeat = channel_reopened.send(assessment=self.assessment, story_id=story_id, dry_run=False, now=self.now)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(rec_repeat.status, DeliveryStatus.DELIVERY_UNCERTAIN)
                    self.assertEqual(channel_reopened.last_dispatch_result.outcome, TelegramDispatchOutcome.BLOCKED_UNCERTAIN)

        # Valid explicit failure on HTTP 200 -> FAILED (FAILED_DELIVERY, not SENT)
        with tempfile.TemporaryDirectory() as tmpdir:
            repo_fail = SqliteStateRepository(Path(tmpdir) / "explicit_fail.db")
            calls_fail: list[httpx.Request] = []
            ch_fail = TelegramNotificationChannel(
                base_settings,
                transport=httpx.MockTransport(
                    lambda req: (
                        calls_fail.append(req),
                        httpx.Response(200, json={"ok": False, "error_code": 400, "description": "Bad Request: chat not found"}),
                    )[1]
                ),
                repository=repo_fail,
            )
            rec_fail = ch_fail.send(assessment=self.assessment, story_id="STORY-ACK-FAIL", dry_run=False, now=self.now)
            self.assertEqual(len(calls_fail), 1)
            self.assertEqual(rec_fail.status, DeliveryStatus.FAILED)
            self.assertEqual(ch_fail.last_dispatch_result.outcome, TelegramDispatchOutcome.FAILED_DELIVERY)
            self.assertFalse(ch_fail.last_dispatch_result.confirmed_new_delivery)
            self.assertEqual(repo_fail.get_telegram_delivery(editor_chat, rec_fail.notification_id).status, DeliveryStatus.FAILED)

        # Valid successful acknowledgement -> CONFIRMED_SENT and duplicate suppression on restart
        with tempfile.TemporaryDirectory() as tmpdir:
            db_ok = Path(tmpdir) / "valid_ok.db"
            repo_ok = SqliteStateRepository(db_ok)
            calls_ok: list[httpx.Request] = []
            ch_ok = TelegramNotificationChannel(
                base_settings,
                transport=httpx.MockTransport(
                    lambda req: (
                        calls_ok.append(req),
                        httpx.Response(200, json={"ok": True, "result": {"message_id": 4242}}),
                    )[1]
                ),
                repository=repo_ok,
            )
            rec_ok = ch_ok.send(assessment=self.assessment, story_id="STORY-ACK-OK", dry_run=False, now=self.now)
            self.assertEqual(len(calls_ok), 1)
            self.assertEqual(rec_ok.status, DeliveryStatus.SENT)
            self.assertEqual(ch_ok.last_dispatch_result.outcome, TelegramDispatchOutcome.CONFIRMED_SENT)
            self.assertTrue(ch_ok.last_dispatch_result.confirmed_new_delivery)
            outbox_ok = repo_ok.get_telegram_delivery(editor_chat, rec_ok.notification_id)
            self.assertEqual(outbox_ok.status, DeliveryStatus.SENT)
            self.assertEqual(outbox_ok.payload.get("message_id"), 4242)

            repo_ok_reopened = SqliteStateRepository(db_ok)
            ch_ok_reopened = TelegramNotificationChannel(
                base_settings,
                transport=httpx.MockTransport(
                    lambda req: (
                        calls_ok.append(req),
                        httpx.Response(200, json={"ok": True, "result": {"message_id": 9999}}),
                    )[1]
                ),
                repository=repo_ok_reopened,
            )
            rec_dup = ch_ok_reopened.send(assessment=self.assessment, story_id="STORY-ACK-OK", dry_run=False, now=self.now)
            self.assertEqual(len(calls_ok), 1)
            self.assertEqual(rec_dup.status, DeliveryStatus.SENT)
            self.assertEqual(ch_ok_reopened.last_dispatch_result.outcome, TelegramDispatchOutcome.DUPLICATE_ALREADY_SENT)
            self.assertFalse(ch_ok_reopened.last_dispatch_result.confirmed_new_delivery)


if __name__ == "__main__":
    unittest.main()
