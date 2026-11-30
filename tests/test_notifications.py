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


if __name__ == "__main__":
    unittest.main()
