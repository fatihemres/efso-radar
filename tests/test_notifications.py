"""Tests for notification formatters and Telegram channel."""
import json
import sqlite3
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
    deliver_one_shot_editorial_digest,
    run_one_shot_connectivity_test,
)
from efso_radar.repositories.sqlite import SqliteStateRepository
from efso_radar.repositories.turso import TursoStateRepository
from tests.test_repository_parity import create_mock_hrana_transport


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

    def test_one_shot_editorial_digest_ambiguous_outcomes_json_ledger_and_repositories(self):
        """One-shot digest classifies 408, 202, malformed 200, and post-POST exceptions as DELIVERY_UNCERTAIN and blocks resend on JSON ledger & repo paths."""
        admin_chat = "1110000001"
        editor_chat = "2220000002"
        bot_token = "123456:SYNTHETIC-ONESHOT-TOKEN"
        base_settings = Settings(
            telegram_bot_token=bot_token,
            telegram_chat_id=admin_chat,
            telegram_primary_editor_chat_id=editor_chat,
            telegram_allowed_chat_ids=[admin_chat, editor_chat],
            telegram_delivery_enabled=True,
        )
        masked_editor = base_settings.get_masked_chat_id(editor_chat)

        def make_assessments(tag: str) -> list[EditorialAssessment]:
            items = []
            for idx in range(3):
                art = Article.create(f"OneShot {tag} {idx}", f"https://example.invalid/{tag}-{idx}", "Kaynak", self.now)
                items.append(
                    EditorialAssessment(
                        article_ids=[art.id],
                        score=92 - idx,
                        kind=EditorialKind.NEW,
                        headline_tr=f"Bülten Haber {tag} {idx}",
                        cover_title_tr=f"KAPAK {tag} {idx}",
                        caption_idea_tr="Özet",
                        why_efso_tr="Test",
                        suggested_format=SuggestedFormat.POST,
                        category=StoryCategory.YERLI,
                        supporting_articles=[art],
                    )
                )
            return items

        class RaisingJsonResponse(httpx.Response):
            def json(self):
                raise RuntimeError("unexpected post-POST response decode failure")

        def _raise_direct_post_runtime_error(req: httpx.Request) -> httpx.Response:
            raise RuntimeError("simulated post-POST client.post failure")

        ambiguous_handlers = [
            ("http_408", lambda req: httpx.Response(408, json={"ok": False, "error_code": 408, "description": "Request Timeout"})),
            ("http_202_accepted", lambda req: httpx.Response(202, json={"ok": True, "result": {"message_id": 123}})),
            ("malformed_200_missing_result", lambda req: httpx.Response(200, json={"ok": True})),
            ("malformed_200_ok_str_false", lambda req: httpx.Response(200, json={"ok": "false", "result": {"message_id": 1}})),
            ("malformed_200_json_decode_runtime_error", lambda req: RaisingJsonResponse(200, content=b"{}")),
            ("direct_post_runtime_error", _raise_direct_post_runtime_error),
        ]

        # 1. Legacy initialized JSON ledger path (repository=None) + reload replay check
        for label, handler in ambiguous_handlers:
            with self.subTest(mode="json_ledger", case=label):
                with tempfile.TemporaryDirectory() as tmpdir:
                    ledger_path = Path(tmpdir) / "oneshot_ledger.json"
                    ledger_path.write_text(json.dumps({"deliveries": {}}), encoding="utf-8")
                    items = make_assessments(f"json-{label}")
                    calls: list[httpx.Request] = []

                    res1 = deliver_one_shot_editorial_digest(
                        settings=base_settings,
                        assessments=items,
                        dry_run=False,
                        ledger_path=ledger_path,
                        transport=httpx.MockTransport(lambda req, h=handler, c=calls: (c.append(req), h(req))[1]),
                        target_recipient_role="PRIMARY_EDITOR",
                        repository=None,
                        timestamp=self.now,
                    )
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(res1["status"], "DELIVERY_UNCERTAIN")
                    self.assertTrue(res1["attempt_made"])
                    self.assertEqual(res1["attempts_count"], 1)
                    self.assertEqual(res1["masked_chat_id"], masked_editor)
                    self.assertNotIn(editor_chat, json.dumps(res1))
                    self.assertNotIn(bot_token, json.dumps(res1))
                    if label == "malformed_200_json_decode_runtime_error":
                        self.assertIn("Invalid JSON acknowledgement", res1["error"])
                    elif label == "direct_post_runtime_error":
                        self.assertIn("Ambiguous post-POST exception", res1["error"])

                    reloaded_ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
                    can_key = f"{editor_chat}:{res1['canonical_outbox_key']}"
                    self.assertEqual(reloaded_ledger["deliveries"][can_key]["status"], "DELIVERY_UNCERTAIN")

                    # Second invocation against reloaded JSON ledger makes 0 HTTP requests
                    res2 = deliver_one_shot_editorial_digest(
                        settings=base_settings,
                        assessments=items,
                        dry_run=False,
                        ledger_path=ledger_path,
                        transport=httpx.MockTransport(
                            lambda req, c=calls: (c.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 999}}))[1]
                        ),
                        target_recipient_role="PRIMARY_EDITOR",
                        repository=None,
                        timestamp=self.now,
                    )
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(res2["status"], "DUPLICATE_DELIVERY_PREVENTED")
                    self.assertFalse(res2["attempt_made"])
                    self.assertEqual(res2["attempts_count"], 0)
                    self.assertNotIn(editor_chat, json.dumps(res2))

        # 2. Repository-backed paths (SQLite and mock-Hrana Turso) + reconstruction replay check
        for backend in ("sqlite", "turso"):
            for label, handler in ambiguous_handlers:
                with self.subTest(mode=backend, case=label):
                    with tempfile.TemporaryDirectory() as tmpdir:
                        conn = sqlite3.connect(":memory:") if backend == "turso" else None
                        hrana = create_mock_hrana_transport(conn) if conn is not None else None
                        db_path = Path(tmpdir) / "oneshot_repo.db"
                        try:
                            if backend == "sqlite":
                                repo1 = SqliteStateRepository(db_path)
                            else:
                                repo1 = TursoStateRepository(
                                    database_url="libsql://efso-test.turso.io",
                                    auth_token="mock-turso-token",
                                    transport=hrana,
                                    init_schema=True,
                                )

                            items = make_assessments(f"{backend}-{label}")
                            calls: list[httpx.Request] = []
                            res1 = deliver_one_shot_editorial_digest(
                                settings=base_settings,
                                assessments=items,
                                dry_run=False,
                                ledger_path=Path(tmpdir) / "ephemeral_1.json",
                                transport=httpx.MockTransport(lambda req, h=handler, c=calls: (c.append(req), h(req))[1]),
                                target_recipient_role="PRIMARY_EDITOR",
                                repository=repo1,
                                timestamp=self.now,
                            )
                            self.assertEqual(len(calls), 1)
                            self.assertEqual(res1["status"], "DELIVERY_UNCERTAIN")
                            self.assertTrue(res1["attempt_made"])
                            self.assertEqual(res1["attempts_count"], 1)
                            self.assertEqual(res1["masked_chat_id"], masked_editor)
                            self.assertNotIn(editor_chat, json.dumps(res1))
                            self.assertNotIn(bot_token, json.dumps(res1))
                            if label == "malformed_200_json_decode_runtime_error":
                                self.assertIn("Invalid JSON acknowledgement", res1["error"])
                            elif label == "direct_post_runtime_error":
                                self.assertIn("Ambiguous post-POST exception", res1["error"])

                            outbox = repo1.get_telegram_delivery(editor_chat, res1["canonical_outbox_key"])
                            self.assertIsNotNone(outbox)
                            self.assertEqual(outbox.status, DeliveryStatus.DELIVERY_UNCERTAIN)

                            # Reconstruct repository + fresh empty ledger path -> 0 additional HTTP requests
                            if backend == "sqlite":
                                repo2 = SqliteStateRepository(db_path)
                            else:
                                repo2 = TursoStateRepository(
                                    database_url="libsql://efso-test.turso.io",
                                    auth_token="mock-turso-token",
                                    transport=hrana,
                                    init_schema=False,
                                )
                            empty_ledger2 = Path(tmpdir) / "ephemeral_2_empty.json"
                            empty_ledger2.write_text(json.dumps({"deliveries": {}}), encoding="utf-8")
                            res2 = deliver_one_shot_editorial_digest(
                                settings=base_settings,
                                assessments=items,
                                dry_run=False,
                                ledger_path=empty_ledger2,
                                transport=httpx.MockTransport(
                                    lambda req, c=calls: (c.append(req), httpx.Response(200, json={"ok": True, "result": {"message_id": 999}}))[1]
                                ),
                                target_recipient_role="PRIMARY_EDITOR",
                                repository=repo2,
                                timestamp=self.now,
                            )
                            self.assertEqual(len(calls), 1)
                            self.assertEqual(res2["status"], "DUPLICATE_DELIVERY_PREVENTED")
                            self.assertFalse(res2["attempt_made"])
                            self.assertEqual(res2["attempts_count"], 0)
                            self.assertNotIn(editor_chat, json.dumps(res2))
                        finally:
                            if conn is not None:
                                conn.close()

        # 3. Deterministic rejection & valid success controls on one-shot digest (JSON ledger & SQLite)
        with tempfile.TemporaryDirectory() as tmpdir:
            rej_ledger = Path(tmpdir) / "rej_ledger.json"
            rej_ledger.write_text(json.dumps({"deliveries": {}}), encoding="utf-8")
            rej_repo = SqliteStateRepository(Path(tmpdir) / "rej.db")
            rej_items = make_assessments("reject-ctrl")
            rej_calls: list[httpx.Request] = []
            res_rej = deliver_one_shot_editorial_digest(
                settings=base_settings,
                assessments=rej_items,
                dry_run=False,
                ledger_path=rej_ledger,
                transport=httpx.MockTransport(
                    lambda req: (
                        rej_calls.append(req),
                        httpx.Response(403, json={"ok": False, "description": "Forbidden: bot blocked"}),
                    )[1]
                ),
                target_recipient_role="PRIMARY_EDITOR",
                repository=rej_repo,
                timestamp=self.now,
            )
            self.assertEqual(len(rej_calls), 1)
            self.assertEqual(res_rej["status"], "ACCESS_DENIED")
            self.assertEqual(res_rej["attempts_count"], 1)
            self.assertEqual(rej_repo.get_telegram_delivery(editor_chat, res_rej["canonical_outbox_key"]).status, DeliveryStatus.FAILED)

            ok_ledger = Path(tmpdir) / "ok_ledger.json"
            ok_ledger.write_text(json.dumps({"deliveries": {}}), encoding="utf-8")
            ok_repo = SqliteStateRepository(Path(tmpdir) / "ok.db")
            ok_items = make_assessments("success-ctrl")
            ok_calls: list[httpx.Request] = []
            res_ok = deliver_one_shot_editorial_digest(
                settings=base_settings,
                assessments=ok_items,
                dry_run=False,
                ledger_path=ok_ledger,
                transport=httpx.MockTransport(
                    lambda req: (
                        ok_calls.append(req),
                        httpx.Response(200, json={"ok": True, "result": {"message_id": 7777}}),
                    )[1]
                ),
                target_recipient_role="PRIMARY_EDITOR",
                repository=ok_repo,
                timestamp=self.now,
            )
            self.assertEqual(len(ok_calls), 1)
            self.assertEqual(res_ok["status"], "DELIVERY_SUCCESS")
            self.assertEqual(res_ok["message_id"], 7777)
            self.assertEqual(ok_repo.get_telegram_delivery(editor_chat, res_ok["canonical_outbox_key"]).status, DeliveryStatus.SENT)

            ok_repo_reopened = SqliteStateRepository(Path(tmpdir) / "ok.db")
            empty_ok_ledger2 = Path(tmpdir) / "ok_empty2.json"
            empty_ok_ledger2.write_text(json.dumps({"deliveries": {}}), encoding="utf-8")
            res_ok_dup = deliver_one_shot_editorial_digest(
                settings=base_settings,
                assessments=ok_items,
                dry_run=False,
                ledger_path=empty_ok_ledger2,
                transport=httpx.MockTransport(
                    lambda req: (
                        ok_calls.append(req),
                        httpx.Response(200, json={"ok": True, "result": {"message_id": 8888}}),
                    )[1]
                ),
                target_recipient_role="PRIMARY_EDITOR",
                repository=ok_repo_reopened,
                timestamp=self.now,
            )
            self.assertEqual(len(ok_calls), 1)
            self.assertEqual(res_ok_dup["status"], "DUPLICATE_DELIVERY_PREVENTED")
            self.assertFalse(res_ok_dup["attempt_made"])

    def test_connectivity_helper_strict_ack_and_legacy_server_error_contract(self):
        """Connectivity helper returns DELIVERY_UNCERTAIN on 408/202/malformed 200 while preserving historical HTTP 500 SERVER_ERROR."""
        admin_chat = "1110000001"
        settings = Settings(
            telegram_bot_token="123456:SYNTHETIC-CONN-TOKEN",
            telegram_chat_id=admin_chat,
            telegram_allowed_chat_ids=[admin_chat],
            telegram_delivery_enabled=True,
        )
        cases = [
            ("http_408", 408, {"ok": False, "error_code": 408, "description": "Timeout"}, "DELIVERY_UNCERTAIN"),
            ("http_202", 202, {"ok": True, "result": {"message_id": 1}}, "DELIVERY_UNCERTAIN"),
            ("malformed_200", 200, {"ok": True}, "DELIVERY_UNCERTAIN"),
            ("http_500_compat", 500, {"ok": False, "description": "Server Error"}, "SERVER_ERROR"),
            ("http_200_valid", 200, {"ok": True, "result": {"message_id": 4321}}, "DELIVERY_SUCCESS"),
        ]
        for label, status_code, body, expected_status in cases:
            with self.subTest(case=label):
                calls: list[httpx.Request] = []
                res = run_one_shot_connectivity_test(
                    settings,
                    transport=httpx.MockTransport(
                        lambda req, sc=status_code, b=body, c=calls: (c.append(req), httpx.Response(sc, json=b))[1]
                    ),
                    dry_run=False,
                )
                self.assertEqual(len(calls), 1)
                self.assertEqual(res["status"], expected_status)
                self.assertTrue(res["attempt_made"])
                self.assertEqual(res["attempts_count"], 1)
                self.assertNotIn(admin_chat, json.dumps(res))

        # Direct post-POST RuntimeError raised by transport exercises connectivity helper outer exception branch
        conn_exc_calls: list[httpx.Request] = []

        def _raise_conn_post_exc(req: httpx.Request) -> httpx.Response:
            conn_exc_calls.append(req)
            raise RuntimeError("simulated post-POST connectivity failure")

        res_conn_exc = run_one_shot_connectivity_test(
            settings,
            transport=httpx.MockTransport(_raise_conn_post_exc),
            dry_run=False,
        )
        self.assertEqual(len(conn_exc_calls), 1)
        self.assertEqual(res_conn_exc["status"], "DELIVERY_UNCERTAIN")
        self.assertTrue(res_conn_exc["attempt_made"])
        self.assertEqual(res_conn_exc["attempts_count"], 1)
        self.assertIn("Ambiguous post-POST error", res_conn_exc["error"])
        self.assertNotIn(admin_chat, json.dumps(res_conn_exc))
        self.assertNotIn("123456:SYNTHETIC-CONN-TOKEN", json.dumps(res_conn_exc))


if __name__ == "__main__":
    unittest.main()
