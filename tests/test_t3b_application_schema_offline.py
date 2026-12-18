"""Hermetic T3B.1a offline verification suite for Application Schema v7 and atomic migration foundation.

Covers strictly in-memory/temp SQLite fixtures and explicitly pinned httpx.MockTransport Hrana
simulations (zero network I/O, zero real Turso/AI/Telegram calls, zero operational path access):
- Exact Historical Schema v6 profile (15/129/15 vs MIGRATIONS[:6]) and default v6 preservation
- Fresh Application Schema v7 initialization (16/151/20, NOT NULL batch_id, UNIQUE constraints, no staging_run_journal)
- Genuine Historical v6 -> Application v7 atomic upgrade (SQLite BEGIN IMMEDIATE & Turso execute_transaction)
- Preservation of historical v6 rows with NULL new columns and zero fabricated metadata
- Idempotent v7 reopening with verified ownership/inode identity and zero DDL/DML writes
- Strict payload/slot/date contract validation and constraints (NULL PK, window_id, uq_assessments_notification_id)
- Structural drift rejection even when object counts match 16/151/20
- Default-v6 refusal of unready v7 and mixed candidate-journal schemas
- Lexical, symlink/alias, non-temp, ownership, read-only, and MockTransport pinning before any I/O
- Stale preflight / competing migration TOCTOU fences, mid-migration statement rollback, pre_commit_validator
  verified rollback vs unconfirmed rollback/ambiguous COMMIT (TursoAmbiguousTransactionError), zero blind retries
- Compatibility checks: staging schema phase gate, v6 preflight, backup/restore default gate, synthetic snapshot rollback
"""
from __future__ import annotations

import base64
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import tempfile
import unittest
from unittest.mock import patch

import httpx

from efso_radar.backup.creator import create_backup
from efso_radar.backup.restore import (
    SUPPORTED_BACKUP_SCHEMA_VERSIONS,
    RestoreVerificationError,
    verify_restore_archive,
    verify_staging_database,
)
from efso_radar.domain import (
    Article,
    DeliveryStateError,
    EditorialAssessment,
    EditorialDisposition,
    EditorialKind,
    Market,
    StoryCategory,
    SuggestedFormat,
    VerificationStatus,
    utc_now,
)
from efso_radar.repositories import (
    APPLICATION_SCHEMA_V7_VERSION,
    CURRENT_SCHEMA_VERSION,
    HISTORICAL_SCHEMA_V6_VERSION,
    SchemaMigrationError,
    SchemaPayloadValidationError,
    SchemaProfileState,
    SqliteStateRepository,
    SyntheticFixtureOwnership,
    TursoAmbiguousTransactionError,
    TursoHTTPClient,
    TursoReadOnlyStateRepository,
    TursoStateRepository,
)
from efso_radar.repositories.schema import (
    MIGRATIONS,
    classify_observed_schema,
    compute_digest_snapshot_sha256,
    get_all_init_statements,
    get_application_v7_init_statements,
    get_canonical_application_v7_profile,
    get_canonical_historical_v6_profile,
    get_column_migrations,
    get_schema_v6_init_statements,
    get_v6_to_v7_column_migrations,
    get_v6_to_v7_index_statements,
    validate_candidate_metadata_payload,
    validate_digest_batch_member_ids,
    validate_digest_batch_snapshot_payload,
    validate_editorial_assessment_payload,
    validate_fixed_slot_window_id,
    validate_slot_istanbul_date,
)
from efso_radar.repositories.turso_client import TursoClientError, deserialize_hrana_value
from efso_radar.staging.journal import apply_candidate_schema_v7
from efso_radar.staging.preflight import CloudPreflightValidator
from efso_radar.staging.schema_phase_gate import (
    SchemaPhase,
    evaluate_offline_schema_phase_gate,
)


class MockHranaFaultTransport(httpx.MockTransport):
    """Deterministic local SQLite-backed Hrana v2 MockTransport with request counting and fault injection."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        fail_sql_substring: str | None = None,
        mutate_on_request_index: int | None = None,
        mutate_sql: str | None = None,
        rollback_mode: str = "normal",
        commit_mode: str = "normal",
        omit_begin_baton: bool = False,
        omit_stage2_baton: bool = False,
        truncate_results_on_sql_substring: str | None = None,
        truncate_only_in_tx: bool = False,
        on_request_callback: object | None = None,
        response_mutator: object | None = None,
    ):
        self.conn = conn
        self.fail_sql_substring = fail_sql_substring
        self.mutate_on_request_index = mutate_on_request_index
        self.mutate_sql = mutate_sql
        self.rollback_mode = rollback_mode
        self.commit_mode = commit_mode
        self.omit_begin_baton = omit_begin_baton
        self.omit_stage2_baton = omit_stage2_baton
        self.truncate_results_on_sql_substring = truncate_results_on_sql_substring
        self.truncate_only_in_tx = truncate_only_in_tx
        self.on_request_callback = on_request_callback
        self.response_mutator = response_mutator

        self.request_count = 0
        self.commit_requests = 0
        self.rollback_requests = 0
        self.executed_sqls: list[str] = []
        self.write_sqls: list[str] = []
        super().__init__(self._handle_request)

    def _exec_sqlite_stmt(self, sql: str, args: list[object], in_baton: str | None, requests_list: list[dict]) -> dict:
        cur = self.conn.cursor()
        upper = sql.upper()
        if upper == "BEGIN":
            try:
                cur.execute("BEGIN")
            except sqlite3.OperationalError:
                pass
        elif upper == "COMMIT":
            self.conn.commit()
        elif upper == "ROLLBACK":
            self.conn.rollback()
        else:
            first_kw = upper.split(None, 1)[0] if upper else ""
            if first_kw in ("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "REPLACE"):
                self.write_sqls.append(sql)
            cur.execute(sql, args)
            if not in_baton and not any(
                str(r.get("stmt", {}).get("sql", "")).strip().upper() == "BEGIN" for r in requests_list
            ):
                self.conn.commit()

        cols = [{"name": desc[0]} for desc in (cur.description or [])]
        rows: list[list[dict]] = []
        if cur.description:
            for row in cur.fetchall():
                row_cells = []
                for cell in row:
                    if cell is None:
                        row_cells.append({"type": "null"})
                    elif isinstance(cell, bool):
                        row_cells.append({"type": "integer", "value": "1" if cell else "0"})
                    elif isinstance(cell, int):
                        row_cells.append({"type": "integer", "value": str(cell)})
                    elif isinstance(cell, float):
                        row_cells.append({"type": "float", "value": cell})
                    elif isinstance(cell, (bytes, bytearray)):
                        row_cells.append({"type": "blob", "base64": base64.b64encode(cell).decode("ascii")})
                    else:
                        row_cells.append({"type": "text", "value": str(cell)})
                rows.append(row_cells)

        affected = cur.rowcount if cur.rowcount >= 0 else 0
        return {
            "type": "ok",
            "response": {
                "type": "execute",
                "result": {
                    "cols": cols,
                    "rows": rows,
                    "affected_row_count": affected,
                    "last_insert_rowid": cur.lastrowid,
                },
            },
        }

    def _handle_request(self, request: httpx.Request) -> httpx.Response:
        self.request_count += 1
        req_idx = self.request_count
        body = json.loads(request.content.decode("utf-8"))
        requests_list = body.get("requests", [])
        in_baton = body.get("baton")

        sqls_in_batch = [
            str(r.get("stmt", {}).get("sql", "")).strip().upper()
            for r in requests_list
            if r.get("type") == "execute"
        ]
        if self.on_request_callback is not None:
            self.on_request_callback(req_idx, sqls_in_batch, in_baton)  # type: ignore[operator]
        if (
            self.mutate_on_request_index is not None
            and req_idx == self.mutate_on_request_index
            and self.mutate_sql
        ):
            self.conn.executescript(self.mutate_sql)
            self.conn.commit()
            self.mutate_sql = None

        if "COMMIT" in sqls_in_batch:
            self.commit_requests += 1
            if self.commit_mode == "timeout":
                raise httpx.ReadTimeout("Simulated timeout during COMMIT", request=request)
            if self.commit_mode == "http_503":
                return httpx.Response(503, json={"error": "Service Unavailable"})
            if self.commit_mode == "malformed_json":
                return httpx.Response(200, content=b"{not-valid-json")
            if self.commit_mode == "bad_close":
                self.conn.commit()
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {
                                "type": "ok",
                                "response": {
                                    "type": "execute",
                                    "result": {"cols": [], "rows": [], "affected_row_count": 0},
                                },
                            },
                            {"type": "error", "error": {"code": "HRANA_ERROR", "message": "commit close failed"}},
                        ],
                    },
                )
            if self.commit_mode == "missing_close":
                self.conn.commit()
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {
                                "type": "ok",
                                "response": {
                                    "type": "execute",
                                    "result": {"cols": [], "rows": [], "affected_row_count": 0},
                                },
                            },
                        ],
                    },
                )

        if "ROLLBACK" in sqls_in_batch:
            self.rollback_requests += 1
            if self.rollback_mode == "timeout":
                raise httpx.ReadTimeout("Simulated timeout during ROLLBACK", request=request)
            if self.rollback_mode == "http_500":
                return httpx.Response(500, json={"error": "Internal Server Error"})
            if self.rollback_mode == "missing_close":
                self.conn.rollback()
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {
                                "type": "ok",
                                "response": {
                                    "type": "execute",
                                    "result": {"cols": [], "rows": [], "affected_row_count": 0},
                                },
                            },
                        ],
                    },
                )
            if self.rollback_mode == "nonempty_rows":
                self.conn.rollback()
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {
                                "type": "ok",
                                "response": {
                                    "type": "execute",
                                    "result": {
                                        "cols": [{"name": "unexpected"}],
                                        "rows": [[{"type": "text", "value": "surprise"}]],
                                        "affected_row_count": 0,
                                    },
                                },
                            },
                            {"type": "ok", "response": {"type": "close"}},
                        ],
                    },
                )
            if self.rollback_mode == "bad_close":
                self.conn.rollback()
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {
                                "type": "ok",
                                "response": {
                                    "type": "execute",
                                    "result": {"cols": [], "rows": [], "affected_row_count": 0},
                                },
                            },
                            {"type": "error", "error": {"code": "HRANA_ERROR", "message": "close failed"}},
                        ],
                    },
                )

        has_close = any(r.get("type") == "close" for r in requests_list)
        if has_close or self.omit_begin_baton or (self.omit_stage2_baton and in_baton is not None):
            out_baton = None
        else:
            out_baton = in_baton or "mock-baton-t3b1a"
        results: list[dict] = []

        for req in requests_list:
            req_type = req.get("type")
            if req_type == "execute":
                stmt = req.get("stmt", {})
                sql = stmt.get("sql", "").strip()
                self.executed_sqls.append(sql)
                if self.fail_sql_substring and self.fail_sql_substring.lower() in sql.lower():
                    results.append(
                        {"type": "error", "error": {"code": "SQLITE_ERROR", "message": "Injected fault"}}
                    )
                    continue
                raw_args = stmt.get("args", [])
                args = [deserialize_hrana_value(a) for a in raw_args]
                try:
                    results.append(self._exec_sqlite_stmt(sql, args, in_baton, requests_list))
                except Exception:
                    results.append(
                        {"type": "error", "error": {"code": "SQLITE_CONSTRAINT", "message": "SQL error"}}
                    )
            elif req_type == "close":
                results.append({"type": "ok", "response": {"type": "close"}})

        if (
            self.truncate_results_on_sql_substring
            and any(self.truncate_results_on_sql_substring.lower() in s.lower() for s in sqls_in_batch)
            and (not self.truncate_only_in_tx or "BEGIN" in sqls_in_batch or in_baton is not None)
        ):
            results = results[:-1]

        resp = httpx.Response(200, json={"baton": out_baton, "results": results})
        if self.response_mutator is not None:
            resp = self.response_mutator(req_idx, sqls_in_batch, in_baton, requests_list, resp)  # type: ignore[operator]
        return resp


def _seed_historical_v6_rows(conn: sqlite3.Connection) -> dict[str, int]:
    """Insert representative Historical Schema v6 rows before upgrade."""
    conn.execute(
        """
        INSERT INTO candidate_backlog (
            article_id, url, canonical_url, title, source, market,
            category_hint, snippet, image_url, published_at, discovered_at, status, priority_score
        ) VALUES (
            'ART-HIST-1', 'https://example.test/a1', 'https://example.test/a1',
            'Tarihi Haber Basligi', 'Test Gazete', 'TR',
            'YEREL', 'Kisa ozet metni', NULL, '2026-10-10T10:00:00+00:00',
            '2026-10-10T10:05:00+00:00', 'QUEUED', 7.5
        )
        """
    )
    conn.execute(
        """
        INSERT INTO stories (
            story_id, headline_tr, category, first_seen_at, last_updated_at,
            article_ids_json, update_count, is_active
        ) VALUES (
            'EFSO-20261010-ART1', 'Mevcut Hikaye Basligi', 'YERLI',
            '2026-10-10T10:00:00+00:00', '2026-10-10T11:00:00+00:00',
            '["ART-HIST-1"]', 1, 1
        )
        """
    )
    conn.execute(
        """
        INSERT INTO story_updates (
            update_id, story_id, development_tr, detected_at, article_ids_json, significance_score
        ) VALUES (
            'UPD-HIST-1', 'EFSO-20261010-ART1', 'Yeni resmi aciklama yapildi.',
            '2026-10-10T11:00:00+00:00', '["ART-HIST-2"]', 84
        )
        """
    )
    conn.execute(
        """
        INSERT INTO editorial_assessments (
            assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
            caption_idea_tr, why_efso_tr, suggested_format, category, created_at
        ) VALUES (
            'ASM-HIST-1', 'EFSO-20261010-ART1', 'NEW', 85, 'Eski Assessment Basligi',
            'ESKI KAPAK', 'Eski caption fikri', 'Eski neden notu',
            'POST', 'YERLI', '2026-10-10T10:30:00+00:00'
        )
        """
    )
    conn.execute(
        """
        INSERT INTO notifications (
            notification_id, story_id, update_id, kind, channel, sent_at, delivered_at,
            status, message_text, headline_tr, score, lease_worker_id, lease_expires_at, error_message
        ) VALUES (
            'DIGEST-Q-HIST-1', 'EFSO-20261010-ART1', NULL, 'NEW', 'TELEGRAM_DIGEST',
            '2026-10-10T10:35:00+00:00', NULL, 'QUEUED_FOR_DIGEST',
            '<b>Haber metni</b>', 'Eski Bildirim Basligi', 85, NULL, NULL, NULL
        )
        """
    )
    conn.execute(
        """
        INSERT INTO scheduled_execution_history (
            run_id, run_type, worker_id, started_at, finished_at,
            status, articles_collected, candidates_evaluated, notifications_dispatched, error_message
        ) VALUES (
            'RUN-HIST-1', 'SCAN_ONLY', 'worker-hist', '2026-10-10T09:17:00+00:00',
            '2026-10-10T09:17:20+00:00', 'SUCCESS', 12, 0, 0, NULL
        )
        """
    )
    conn.commit()
    return {
        "candidate_backlog": 1,
        "stories": 1,
        "story_updates": 1,
        "editorial_assessments": 1,
        "notifications": 1,
        "scheduled_execution_history": 1,
    }


class TestApplicationSchemaV7ContractsAndMigrations(unittest.TestCase):
    """Full offline verification matrix for T3B.1a Application Schema v7 & migration safety."""

    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.root = Path(self.tmp_dir.name)

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_01_canonical_historical_v6_vs_migrations_list_and_default_version(self):
        """Canonical v6 profile is strictly 15/129/15 and differs from historical MIGRATIONS[:6]."""
        self.assertEqual(CURRENT_SCHEMA_VERSION, 6)
        self.assertEqual(HISTORICAL_SCHEMA_V6_VERSION, 6)
        self.assertEqual(APPLICATION_SCHEMA_V7_VERSION, 7)

        v6_profile = get_canonical_historical_v6_profile()
        self.assertEqual(v6_profile.expected_table_count, 15)
        self.assertEqual(v6_profile.expected_column_count, 129)
        self.assertEqual(v6_profile.expected_explicit_index_count, 15)
        self.assertEqual(get_schema_v6_init_statements(), get_all_init_statements())

        # Prove MIGRATIONS[:6] alone omits the 4 later notifications columns and idx_notifications_story_id
        with closing(sqlite3.connect(":memory:")) as mig_conn:
            for step in MIGRATIONS:
                for stmt in step.statements:
                    mig_conn.execute(stmt)
            tbls = [
                r[0]
                for r in mig_conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            ]
            cols_total = sum(len(mig_conn.execute(f"PRAGMA table_info({t})").fetchall()) for t in tbls)
            idxs_total = mig_conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
            ).fetchone()[0]
        self.assertEqual((len(tbls), cols_total, idxs_total), (15, 125, 14))
        self.assertEqual(len(get_column_migrations()), 4)

    def test_02_canonical_application_v7_profile_and_fresh_init_sqlite_and_turso(self):
        """Fresh Application v7 init yields exact 16/151/20 structure without staging_run_journal."""
        v7_profile = get_canonical_application_v7_profile()
        self.assertEqual(v7_profile.expected_table_count, 16)
        self.assertEqual(v7_profile.expected_column_count, 151)
        self.assertEqual(v7_profile.expected_explicit_index_count, 20)
        self.assertNotIn("staging_run_journal", v7_profile.tables)

        # SQLite owned fresh v7
        sqlite_path = self.root / "fresh_v7_sqlite.db"
        sqlite_repo = SqliteStateRepository.create_owned_synthetic_fixture(
            sqlite_path,
            target_schema_version=7,
        )
        self.addCleanup(sqlite_repo.close)
        self.assertEqual(sqlite_repo.get_schema_version(), 7)
        sqlite_info = sqlite_repo.inspect_schema_readonly()
        self.assertEqual(sqlite_info.state, SchemaProfileState.EXACT_APPLICATION_V7)
        self.assertEqual((sqlite_info.tables_count, sqlite_info.columns_count, sqlite_info.explicit_indexes_count), (16, 151, 20))
        self.assertFalse(sqlite_info.has_forbidden_staging_journal)

        # Mock-Hrana Turso owned fresh v7
        turso_backing = sqlite3.connect(":memory:")
        self.addCleanup(turso_backing.close)
        transport = MockHranaFaultTransport(turso_backing)
        turso_repo = TursoStateRepository.create_synthetic_v7_fixture(
            database_url="https://synthetic-radar.test",
            auth_token="synth-token-v7",
            transport=transport,
            init_mode="v7",
        )
        self.addCleanup(turso_repo.close)
        self.assertEqual(turso_repo.get_schema_version(), 7)
        turso_info = turso_repo.inspect_schema_readonly_synthetic()
        self.assertEqual(turso_info.state, SchemaProfileState.EXACT_APPLICATION_V7)
        self.assertEqual((turso_info.tables_count, turso_info.columns_count, turso_info.explicit_indexes_count), (16, 151, 20))
        self.assertEqual(transport.commit_requests, 1)

    def test_03_genuine_v6_to_v7_upgrade_preserves_rows_and_no_fabricated_values(self):
        """Genuine v6 -> v7 upgrade preserves historical rows verbatim with NULL additive columns."""
        # 1. SQLite upgrade
        sqlite_path = self.root / "upgrade_v6_sqlite.db"
        sqlite_repo = SqliteStateRepository.create_owned_synthetic_fixture(
            sqlite_path,
            target_schema_version=6,
        )
        self.addCleanup(sqlite_repo.close)
        with sqlite_repo._connection() as conn:
            expected_counts = _seed_historical_v6_rows(conn)

        res = sqlite_repo.upgrade_owned_synthetic_fixture_to_v7()
        self.assertEqual(res["status"], "UPGRADED_V6_TO_V7")
        self.assertTrue(res["upgraded"])
        self.assertEqual((res["tables_count"], res["columns_count"], res["explicit_indexes_count"]), (16, 151, 20))

        inspection = sqlite_repo.inspect_schema_readonly()
        self.assertEqual(inspection.state, SchemaProfileState.EXACT_APPLICATION_V7)
        self.assertEqual(inspection.migration_versions, (6, 7))

        with closing(sqlite3.connect(sqlite_path)) as ver_conn:
            ver_conn.row_factory = sqlite3.Row
            for tbl, exp_cnt in expected_counts.items():
                self.assertEqual(ver_conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0], exp_cnt)

            cb = ver_conn.execute("SELECT title, metadata_json FROM candidate_backlog WHERE article_id='ART-HIST-1'").fetchone()
            self.assertEqual(cb["title"], "Tarihi Haber Basligi")
            self.assertIsNone(cb["metadata_json"])

            ea = ver_conn.execute(
                "SELECT why_efso_tr, notification_id, update_id, payload_json FROM editorial_assessments WHERE assessment_id='ASM-HIST-1'"
            ).fetchone()
            self.assertEqual(ea["why_efso_tr"], "Eski neden notu")
            self.assertIsNone(ea["notification_id"])
            self.assertIsNone(ea["update_id"])
            self.assertIsNone(ea["payload_json"])

            notif = ver_conn.execute(
                "SELECT status, digest_batch_id FROM notifications WHERE notification_id='DIGEST-Q-HIST-1'"
            ).fetchone()
            self.assertEqual(notif["status"], "QUEUED_FOR_DIGEST")
            self.assertIsNone(notif["digest_batch_id"])

            seh = ver_conn.execute(
                "SELECT run_type, window_id FROM scheduled_execution_history WHERE run_id='RUN-HIST-1'"
            ).fetchone()
            self.assertEqual(seh["run_type"], "SCAN_ONLY")
            self.assertIsNone(seh["window_id"])

            # Verify exact column ordinal parity between upgraded v6->v7 and fresh v7
            fresh_path = self.root / "fresh_parity_compare.db"
            fresh_repo = SqliteStateRepository.create_owned_synthetic_fixture(fresh_path, target_schema_version=7)
            self.addCleanup(fresh_repo.close)
            with closing(sqlite3.connect(fresh_path)) as fresh_conn:
                for tbl in sorted(get_canonical_application_v7_profile().tables.keys()):
                    up_cols = [tuple(r) for r in ver_conn.execute(f"PRAGMA main.table_xinfo({tbl})").fetchall()]
                    fr_cols = [tuple(r) for r in fresh_conn.execute(f"PRAGMA main.table_xinfo({tbl})").fetchall()]
                    self.assertEqual(up_cols, fr_cols, msg=f"Column ordinal mismatch after upgrade on {tbl}")

        # 2. Mock-Hrana Turso upgrade
        turso_backing = sqlite3.connect(":memory:")
        self.addCleanup(turso_backing.close)
        transport = MockHranaFaultTransport(turso_backing)
        turso_repo = TursoStateRepository.create_synthetic_v7_fixture(
            database_url="https://synthetic-upgrade.test",
            auth_token="synth-token-up",
            transport=transport,
            init_mode="v6",
        )
        self.addCleanup(turso_repo.close)
        _seed_historical_v6_rows(turso_backing)

        up_res = turso_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(up_res["status"], "UPGRADED_V6_TO_V7")
        self.assertTrue(up_res["upgraded"])
        self.assertEqual((up_res["tables_count"], up_res["columns_count"], up_res["explicit_indexes_count"]), (16, 151, 20))
        turso_insp = turso_repo.inspect_schema_readonly_synthetic()
        self.assertEqual(turso_insp.state, SchemaProfileState.EXACT_APPLICATION_V7)
        self.assertEqual(turso_insp.migration_versions, (6, 7))
        # Verify column -> dependent index ordering in Turso execution trace
        idx_add_notif = next(i for i, s in enumerate(transport.executed_sqls) if "ADD COLUMN digest_batch_id" in s)
        idx_create_idx = next(i for i, s in enumerate(transport.executed_sqls) if "idx_notifications_digest_batch_id" in s)
        self.assertLess(idx_add_notif, idx_create_idx)

    def test_04_idempotent_reopening_zero_mutations_sqlite_and_turso(self):
        """Idempotent v7 reopen executes zero DDL/DML writes and preserves fingerprints."""
        # SQLite
        sqlite_path = self.root / "idempotent_v7.db"
        repo = SqliteStateRepository.create_owned_synthetic_fixture(sqlite_path, target_schema_version=7)
        self.addCleanup(repo.close)
        ownership = repo.get_synthetic_fixture_ownership()

        # Re-upgrading an already v7 owned fixture performs 0 writes
        noop_res = repo.upgrade_owned_synthetic_fixture_to_v7()
        self.assertEqual(noop_res["status"], "ALREADY_V7")
        self.assertFalse(noop_res["upgraded"])

        before_bytes = sqlite_path.read_bytes()
        reopened = SqliteStateRepository.reopen_owned_synthetic_v7_fixture(ownership)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.get_schema_version(), 7)
        self.assertEqual(sqlite_path.read_bytes(), before_bytes)

        # Mock-Hrana Turso
        turso_backing = sqlite3.connect(":memory:")
        self.addCleanup(turso_backing.close)
        init_transport = MockHranaFaultTransport(turso_backing)
        t_repo = TursoStateRepository.create_synthetic_v7_fixture(
            database_url="https://synthetic-reopen.test",
            auth_token="synth-token",
            transport=init_transport,
            init_mode="v7",
        )
        t_repo.close()

        reopen_transport = MockHranaFaultTransport(turso_backing)
        reopened_turso = TursoStateRepository.reopen_synthetic_v7_fixture(
            database_url="https://synthetic-reopen.test",
            auth_token="synth-token",
            transport=reopen_transport,
        )
        self.addCleanup(reopened_turso.close)
        self.assertEqual(reopen_transport.write_sqls, [])
        self.assertEqual(reopen_transport.commit_requests, 0)
        self.assertGreater(reopen_transport.request_count, 0)

        # Idempotent call on already-v7 synthetic Turso sends zero writes
        noop_turso = reopened_turso.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(noop_turso["status"], "ALREADY_V7")
        self.assertFalse(noop_turso["upgraded"])
        self.assertEqual(reopen_transport.write_sqls, [])

    def test_05_digest_batches_and_assessment_constraints(self):
        """Enforce NOT NULL batch_id, CHECK constraints, unique window_id, and unique notification linkage."""
        sqlite_path = self.root / "constraints_v7.db"
        repo = SqliteStateRepository.create_owned_synthetic_fixture(sqlite_path, target_schema_version=7)
        self.addCleanup(repo.close)

        with repo._connection() as conn:
            # 1. Explicit NULL PK rejected with IntegrityError
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO digest_batches (
                        batch_id, window_id, slot_istanbul_date, mode, recipient_role,
                        outbox_message_key, member_notification_ids_json, snapshot_json,
                        status, created_at, updated_at
                    ) VALUES (NULL, 'EDITORIAL_DIGEST:2026-12-01T09:30', '2026-12-01', 'FIXED_SLOT',
                              'PRIMARY_EDITOR', 'DIGEST-KEY-1', '["N1"]', '{"schema_version":1}',
                              'PREPARED', '2026-12-01T06:30:00Z', '2026-12-01T06:30:00Z')
                    """
                )

            # 2. Blank batch_id rejected
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO digest_batches (
                        batch_id, window_id, slot_istanbul_date, mode, recipient_role,
                        outbox_message_key, member_notification_ids_json, snapshot_json,
                        status, created_at, updated_at
                    ) VALUES ('   ', 'EDITORIAL_DIGEST:2026-12-01T09:30', '2026-12-01', 'FIXED_SLOT',
                              'PRIMARY_EDITOR', 'DIGEST-KEY-1', '["N1"]', '{"schema_version":1}',
                              'PREPARED', '2026-12-01T06:30:00Z', '2026-12-01T06:30:00Z')
                    """
                )

            # 3. FIXED_SLOT with NULL window_id rejected; wrong recipient_role rejected; invalid status rejected
            for label, wid, mode, role, status, sdate in (
                ("fixed_null_window", None, "FIXED_SLOT", "PRIMARY_EDITOR", "PREPARED", "2026-12-01"),
                ("admin_role", "EDITORIAL_DIGEST:2026-12-01T09:30", "FIXED_SLOT", "ADMIN", "PREPARED", "2026-12-01"),
                ("bad_status", "EDITORIAL_DIGEST:2026-12-01T09:30", "FIXED_SLOT", "PRIMARY_EDITOR", "UNKNOWN_X", "2026-12-01"),
                ("bad_date", "EDITORIAL_DIGEST:2026-12-01T09:30", "FIXED_SLOT", "PRIMARY_EDITOR", "PREPARED", "2026-12"),
                ("hybrid_nonnull_window", "EDITORIAL_DIGEST:2026-12-01T09:30", "LEGACY_HYBRID", "PRIMARY_EDITOR", "PREPARED", "2026-12-01"),
            ):
                with self.subTest(case=label):
                    with self.assertRaises(sqlite3.IntegrityError):
                        conn.execute(
                            """
                            INSERT INTO digest_batches (
                                batch_id, window_id, slot_istanbul_date, mode, recipient_role,
                                outbox_message_key, member_notification_ids_json, snapshot_json,
                                status, created_at, updated_at
                            ) VALUES (?, ?, ?, ?, ?, 'KEY', '["N1"]', '{"schema_version":1}', ?, '2026-12-01T06:30:00Z', '2026-12-01T06:30:00Z')
                            """,
                            (f"B-{label}", wid, sdate, mode, role, status),
                        )

            # 4. Valid fixed-slot succeeds; duplicate window_id fails; multiple NULL-window LEGACY_HYBRID succeed
            conn.execute(
                """
                INSERT INTO digest_batches (
                    batch_id, window_id, slot_istanbul_date, mode, recipient_role,
                    outbox_message_key, member_notification_ids_json, snapshot_json,
                    status, created_at, updated_at
                ) VALUES ('DBATCH-1', 'EDITORIAL_DIGEST:2026-12-01T09:30', '2026-12-01', 'FIXED_SLOT',
                          'PRIMARY_EDITOR', 'DIGEST-SLOT-1', '["N1"]', '{"schema_version":1}',
                          'PREPARED', '2026-12-01T06:30:00Z', '2026-12-01T06:30:00Z')
                """
            )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO digest_batches (
                        batch_id, window_id, slot_istanbul_date, mode, recipient_role,
                        outbox_message_key, member_notification_ids_json, snapshot_json,
                        status, created_at, updated_at
                    ) VALUES ('DBATCH-2', 'EDITORIAL_DIGEST:2026-12-01T09:30', '2026-12-01', 'FIXED_SLOT',
                              'PRIMARY_EDITOR', 'DIGEST-SLOT-2', '["N2"]', '{"schema_version":1}',
                              'PREPARED', '2026-12-01T06:31:00Z', '2026-12-01T06:31:00Z')
                    """
                )
            for idx in (1, 2):
                conn.execute(
                    """
                    INSERT INTO digest_batches (
                        batch_id, window_id, slot_istanbul_date, mode, recipient_role,
                        outbox_message_key, member_notification_ids_json, snapshot_json,
                        status, created_at, updated_at
                    ) VALUES (?, NULL, '2026-12-01', 'LEGACY_HYBRID',
                              'PRIMARY_EDITOR', ?, '["N1"]', '{"schema_version":1}',
                              'PREPARED', '2026-12-01T07:00:00Z', '2026-12-01T07:00:00Z')
                    """,
                    (f"DBATCH-HYB-{idx}", f"KEY-HYB-{idx}"),
                )

            # 5. uq_assessments_notification_id: duplicate non-NULL fails; multiple NULLs succeed
            for idx in (1, 2):
                conn.execute(
                    """
                    INSERT INTO editorial_assessments (
                        assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
                        caption_idea_tr, why_efso_tr, suggested_format, category, created_at, notification_id
                    ) VALUES (?, 'S1', 'NEW', 80, 'Baslik', '', '', '', 'POST', 'GLOBAL', '2026-12-01T00:00:00Z', NULL)
                    """,
                    (f"ASM-NULL-{idx}",),
                )
            conn.execute(
                """
                INSERT INTO editorial_assessments (
                    assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
                    caption_idea_tr, why_efso_tr, suggested_format, category, created_at, notification_id
                ) VALUES ('ASM-N1', 'S1', 'NEW', 85, 'Baslik', '', '', '', 'POST', 'GLOBAL', '2026-12-01T00:00:00Z', 'NOTIF-UNIQ-1')
                """
            )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO editorial_assessments (
                        assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
                        caption_idea_tr, why_efso_tr, suggested_format, category, created_at, notification_id
                    ) VALUES ('ASM-N2', 'S1', 'NEW', 85, 'Baslik', '', '', '', 'POST', 'GLOBAL', '2026-12-01T00:00:00Z', 'NOTIF-UNIQ-1')
                    """
                )

    def test_06_versioned_payload_and_slot_validators_fail_closed(self):
        """Versioned JSON payload contracts and slot/date validators accept v1 and reject unknown/malformed inputs."""
        valid_ea = {
            "schema_version": 1,
            "article_ids": ["ART-1"],
            "verification_status": "REPUTABLE_REPORTING",
            "is_publishable": True,
            "source_urls": ["https://example.test/art-1"],
            "supporting_articles": [
                {
                    "id": "ART-1",
                    "title": "Valid Title",
                    "url": "https://example.test/art-1",
                    "canonical_url": None,
                    "source": "Wire",
                    "market": "EN",
                    "published_at": "2026-12-01T06:00:00+00:00",
                    "snippet": "Short snippet",
                }
            ],
        }
        self.assertEqual(validate_editorial_assessment_payload(json.dumps(valid_ea))["schema_version"], 1)

        for bad_ea in (
            None,
            "",
            "{bad-json",
            {**valid_ea, "schema_version": 2},
            {**valid_ea, "schema_version": True},
            {k: v for k, v in valid_ea.items() if k != "verification_status"},
            {k: v for k, v in valid_ea.items() if k != "is_publishable"},
            {**valid_ea, "article_ids": []},
            {**valid_ea, "extra_unapproved": 1},
        ):
            with self.assertRaises(SchemaPayloadValidationError):
                validate_editorial_assessment_payload(bad_ea)

        valid_cm = {
            "schema_version": 1,
            "reliability_score": 0.9,
            "priority_reasons": ["cluster_consensus"],
            "cluster_article_ids": ["A1", "A2"],
            "cluster_size": 2,
            "cluster_publishers": ["Src1", "Src2"],
            "cluster_headlines": ["H1", "H2"],
            "cluster_supporting_articles": [
                {
                    "id": "A1",
                    "title": "T1",
                    "url": "https://example.test/1",
                    "source": "Src1",
                    "market": "TR",
                    "published_at": "2026-12-01T06:00:00Z",
                    "reliability_score": 0.9,
                }
            ],
        }
        self.assertEqual(validate_candidate_metadata_payload(valid_cm)["cluster_size"], 2)
        for bad_cm in (
            {**valid_cm, "schema_version": 99},
            {**valid_cm, "reliability_score": True},
            {**valid_cm, "cluster_supporting_articles": [valid_cm["cluster_supporting_articles"][0]] * 6},
            {**valid_cm, "unbounded_raw": {"dump": 1}},
        ):
            with self.assertRaises(SchemaPayloadValidationError):
                validate_candidate_metadata_payload(bad_cm)

        snap_body = {
            "schema_version": 1,
            "window_label": "09:30 TSİ Editoryal Özet",
            "editorial_revision_id": "rev123",
            "stable_digest_id": "dig123",
            "items": [{"notification_id": "N1"}],
        }
        snap_body["snapshot_sha256"] = compute_digest_snapshot_sha256(snap_body)
        self.assertEqual(validate_digest_batch_snapshot_payload(snap_body)["snapshot_sha256"], snap_body["snapshot_sha256"])

        with self.assertRaises(SchemaPayloadValidationError):
            validate_digest_batch_snapshot_payload({**snap_body, "window_label": "Tampered"})
        with self.assertRaises(SchemaPayloadValidationError):
            validate_digest_batch_snapshot_payload({**snap_body, "schema_version": 2})

        self.assertEqual(validate_digest_batch_member_ids('["N1", "N2"]'), ["N1", "N2"])
        for bad_members in ('[]', '["N1", "N1"]', '[""]', "{}"):
            with self.assertRaises(SchemaPayloadValidationError):
                validate_digest_batch_member_ids(bad_members)

        self.assertEqual(validate_slot_istanbul_date("2026-12-01"), "2026-12-01")
        self.assertEqual(validate_fixed_slot_window_id("EDITORIAL_DIGEST:2026-12-01T09:30"), "EDITORIAL_DIGEST:2026-12-01T09:30")
        for bad_date in ("2026-02-31", "2026-13-01", "2026-12"):
            with self.assertRaises(SchemaPayloadValidationError):
                validate_slot_istanbul_date(bad_date)
        for bad_wid in ("EDITORIAL_DIGEST:2026-12-01T09:17", "SCAN_ONLY:2026-12-01T09:30", "EDITORIAL_DIGEST:2026-02-31T09:30"):
            with self.assertRaises(SchemaPayloadValidationError):
                validate_fixed_slot_window_id(bad_wid)

    def test_07_rejects_wrong_structure_with_identical_counts_and_mixed_or_partial_schemas(self):
        """Structural classifier rejects same-count structural drift, missing objects, and mixed profiles."""
        # 1. Build a broken v7 DB with IDENTICAL 16 tables / 151 cols / 20 indexes
        #    where uq_assessments_notification_id is non-UNIQUE and digest_batches drops a CHECK
        same_count_path = self.root / "wrong_shape_same_count.db"
        repo = SqliteStateRepository.create_owned_synthetic_fixture(same_count_path, target_schema_version=7)
        self.addCleanup(repo.close)
        with repo._connection() as conn:
            conn.execute("DROP INDEX uq_assessments_notification_id")
            conn.execute("CREATE INDEX uq_assessments_notification_id ON editorial_assessments (notification_id)")

        insp = repo.inspect_schema_readonly()
        self.assertEqual((insp.tables_count, insp.columns_count, insp.explicit_indexes_count), (16, 151, 20))
        self.assertNotEqual(insp.state, SchemaProfileState.EXACT_APPLICATION_V7)
        with self.assertRaises(SchemaMigrationError):
            repo.upgrade_owned_synthetic_fixture_to_v7()

        # 2. Mixed v6 + staging_run_journal rejected before any write
        staging_path = self.root / "mixed_staging_journal.db"
        s_repo = SqliteStateRepository.create_owned_synthetic_fixture(staging_path, target_schema_version=6)
        self.addCleanup(s_repo.close)
        with closing(sqlite3.connect(staging_path)) as sconn:
            apply_candidate_schema_v7(sconn)
        self.assertEqual(s_repo.inspect_schema_readonly().state, SchemaProfileState.STAGING_CANDIDATE_JOURNAL)
        before_bytes = staging_path.read_bytes()
        with self.assertRaises(SchemaMigrationError):
            s_repo.upgrade_owned_synthetic_fixture_to_v7()
        self.assertEqual(staging_path.read_bytes(), before_bytes)

        # 3. Missing column / outdated version=5 / future version=8 rejected before mutation
        outdated_path = self.root / "outdated_v5.db"
        o_repo = SqliteStateRepository.create_owned_synthetic_fixture(outdated_path, target_schema_version=6)
        self.addCleanup(o_repo.close)
        with o_repo._connection() as conn:
            conn.execute("UPDATE schema_migrations SET version = 5 WHERE version = 6")
        with self.assertRaises(SchemaMigrationError):
            o_repo.upgrade_owned_synthetic_fixture_to_v7()

        future_path = self.root / "future_v8.db"
        f_repo = SqliteStateRepository.create_owned_synthetic_fixture(future_path, target_schema_version=6)
        self.addCleanup(f_repo.close)
        with f_repo._connection() as conn:
            conn.execute("UPDATE schema_migrations SET version = 8 WHERE version = 6")
        with self.assertRaises(SchemaMigrationError):
            f_repo.upgrade_owned_synthetic_fixture_to_v7()

    def test_08_default_v6_init_refuses_unready_v7_and_mixed_candidate_journal(self):
        """Default v6 initialization must refuse unready v7 or staging_run_journal before mutating."""
        v7_path = self.root / "default_refuse_v7.db"
        v7_repo = SqliteStateRepository.create_owned_synthetic_fixture(v7_path, target_schema_version=7)
        v7_repo.close()
        v7_before = v7_path.read_bytes()
        with self.assertRaises(SchemaMigrationError):
            SqliteStateRepository(v7_path)
        self.assertEqual(v7_path.read_bytes(), v7_before)

        mixed_path = self.root / "default_refuse_mixed.db"
        mixed_repo = SqliteStateRepository.create_owned_synthetic_fixture(mixed_path, target_schema_version=6)
        mixed_repo.close()
        with closing(sqlite3.connect(mixed_path)) as mconn:
            apply_candidate_schema_v7(mconn)
        mixed_before = mixed_path.read_bytes()
        with self.assertRaises(SchemaMigrationError):
            SqliteStateRepository(mixed_path)
        self.assertEqual(mixed_path.read_bytes(), mixed_before)

        # Turso default v6 init also refuses existing v7 or staging_run_journal with 0 write SQL
        turso_backing = sqlite3.connect(":memory:")
        self.addCleanup(turso_backing.close)
        for ddl in get_application_v7_init_statements(if_not_exists=True):
            turso_backing.execute(ddl)
        turso_backing.execute("INSERT INTO schema_migrations VALUES (7, '2026-12-01T00:00:00Z', 'v7')")
        turso_backing.commit()
        refuse_transport = MockHranaFaultTransport(turso_backing)
        with self.assertRaises(SchemaMigrationError):
            TursoStateRepository(
                database_url="https://synthetic-refuse.test",
                auth_token="synth",
                transport=refuse_transport,
                init_schema=True,
            )
        self.assertEqual(refuse_transport.write_sqls, [])

    def test_09_ownership_and_transport_guards_deny_before_io(self):
        """Enforce SQLite path/symlink/ownership and Turso MockTransport/read-only guards before any I/O."""
        # SQLite rejects lexical operational paths, non-temp paths, arbitrary existing temp DB, and symlinks before mkdir
        denied_paths = [
            Path("data/radar.db"),
            Path("data/sub/new_dir/test_radar.db"),
            Path.home() / "efso_non_temp_denied_dir" / "v7.db",
        ]
        for bad_path in denied_paths:
            with patch("pathlib.Path.mkdir", side_effect=AssertionError("mkdir must not run on denied target")):
                with self.assertRaises(DeliveryStateError):
                    SqliteStateRepository.create_owned_synthetic_fixture(bad_path, target_schema_version=7)

        # Symlink / link alias check (via os.path.islink simulation so works reliably on Windows without elevation)
        link_path = self.root / "symlink_dir" / "radar_v7.db"
        with patch("os.path.islink", side_effect=lambda p: "symlink_dir" in str(p)):
            with patch("pathlib.Path.mkdir", side_effect=AssertionError("mkdir must not run for symlink target")):
                with self.assertRaises(DeliveryStateError):
                    SqliteStateRepository.create_owned_synthetic_fixture(link_path, target_schema_version=7)

        # Arbitrary non-owned existing temp DB cannot be upgraded or reopened as owned v7
        unowned_path = self.root / "unowned_existing.db"
        unowned_repo = SqliteStateRepository(unowned_path)
        unowned_repo.close()
        with self.assertRaises(DeliveryStateError):
            SqliteStateRepository.create_owned_synthetic_fixture(unowned_path, target_schema_version=7)
        with self.assertRaises(DeliveryStateError):
            unowned_repo.upgrade_owned_synthetic_fixture_to_v7()

        forged_ownership = SyntheticFixtureOwnership(
            db_path=unowned_path,
            resolved_path=unowned_path.resolve(),
            dev_ino=(os.stat(unowned_path).st_dev, os.stat(unowned_path).st_ino),
            schema_version=7,
            _token=object(),
        )
        with self.assertRaises(DeliveryStateError):
            SqliteStateRepository.reopen_owned_synthetic_v7_fixture(forged_ownership)

        # File replacement (changed inode) denied on reopen
        owned_v7 = self.root / "owned_inode.db"
        owned_repo = SqliteStateRepository.create_owned_synthetic_fixture(owned_v7, target_schema_version=7)
        ownership = owned_repo.get_synthetic_fixture_ownership()
        owned_repo.close()
        replacement = self.root / "replacement.db"
        shutil.copy2(owned_v7, replacement)
        os.replace(replacement, owned_v7)
        if (os.stat(owned_v7).st_dev, os.stat(owned_v7).st_ino) != ownership.dev_ino:
            with self.assertRaises(DeliveryStateError):
                SqliteStateRepository.reopen_owned_synthetic_v7_fixture(ownership)

        # Turso denials with 0 HTTP requests
        real_http = httpx.HTTPTransport(retries=0)
        self.addCleanup(real_http.close)
        turso_backing = sqlite3.connect(":memory:")
        self.addCleanup(turso_backing.close)
        mock_t = MockHranaFaultTransport(turso_backing)

        with patch.object(httpx.Client, "post", side_effect=AssertionError("Network I/O prohibited on denied targets")):
            # Missing or real HTTPTransport
            for bad_transport in (None, real_http):
                with self.assertRaises(PermissionError):
                    TursoStateRepository.create_synthetic_v7_fixture(
                        "https://synthetic.test", "synth", transport=bad_transport, init_mode="v7"  # type: ignore[arg-type]
                    )
            # Real endpoints & JWT-looking tokens
            for bad_url, bad_tok in (
                ("libsql://efso-radar-staging-fatihemres.aws-eu-north-1.turso.io", "synth"),
                ("https://prod-db.turso.io", "synth"),
                ("https://public.example.com", "synth"),
                ("https://synthetic.test", ""),
                ("https://synthetic.test", "eyJhbGciOiJFZERTQSJ9.eyJzdWIiOiIxIn0.sig"),
            ):
                with self.assertRaises(PermissionError):
                    TursoStateRepository.create_synthetic_v7_fixture(
                        bad_url, bad_tok, transport=mock_t, init_mode="v7"
                    )
            # Read-only denial
            with self.assertRaises(PermissionError):
                TursoStateRepository.create_synthetic_v7_fixture(
                    "https://synthetic.test", "synth", transport=mock_t, init_mode="none", read_only=True
                )
            ro_repo = TursoReadOnlyStateRepository(
                database_url="https://synthetic.test",
                auth_token="synth",
                transport=mock_t,
            )
            with self.assertRaises(PermissionError):
                ro_repo.initialize_application_v7_synthetic()

        self.assertEqual(mock_t.request_count, 0)

        # Swapped transport after initialization (including cached inner httpx.Client path)
        pinned_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://synthetic.test", "synth", transport=mock_t, init_mode="v6"
        )
        reqs_after_init = mock_t.request_count
        swapped_transport = MockHranaFaultTransport(turso_backing)
        with patch.object(httpx.Client, "post", side_effect=AssertionError("Network I/O prohibited on swapped transport")):
            pinned_repo.client.transport = swapped_transport
            with self.assertRaises(PermissionError):
                pinned_repo.upgrade_v6_to_application_v7_synthetic()
            pinned_repo.client.transport = mock_t
            pinned_repo.client._get_client()._transport = swapped_transport  # type: ignore[attr-defined]
            with self.assertRaises(PermissionError):
                pinned_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(mock_t.request_count, reqs_after_init)
        self.assertEqual(swapped_transport.request_count, 0)

    def test_10_injected_migration_failures_rollback_and_stale_preflight_race(self):
        """Mid-migration failures roll back completely and stale preflight race aborts before COMMIT."""
        # 1. SQLite mid-migration failure rolls back DDL cleanly under BEGIN IMMEDIATE
        sq_path = self.root / "sqlite_mid_fail.db"
        sq_repo = SqliteStateRepository.create_owned_synthetic_fixture(sq_path, target_schema_version=6)
        self.addCleanup(sq_repo.close)
        with sq_repo._connection() as conn:
            _seed_historical_v6_rows(conn)

        real_idxs = get_v6_to_v7_index_statements(if_not_exists=False)
        broken_idxs = real_idxs[:-1] + ["CREATE INDEX idx_broken ON nonexistent_table (missing_col);"]
        with patch("efso_radar.repositories.sqlite.get_v6_to_v7_index_statements", return_value=broken_idxs):
            with self.assertRaises(sqlite3.Error):
                sq_repo.upgrade_owned_synthetic_fixture_to_v7()

        self.assertEqual(sq_repo.get_schema_version(), 6)
        self.assertEqual(sq_repo.inspect_schema_readonly().state, SchemaProfileState.EXACT_HISTORICAL_V6)

        # 2. Turso mid-migration statement error rolls back
        t_conn = sqlite3.connect(":memory:")
        self.addCleanup(t_conn.close)
        fail_transport = MockHranaFaultTransport(t_conn, fail_sql_substring="idx_notifications_digest_batch_id")
        # Construct repo authorized with same transport after clean v6 init
        for ddl in get_schema_v6_init_statements():
            t_conn.execute(ddl)
        t_conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
        _seed_historical_v6_rows(t_conn)
        t_conn.commit()
        t_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://synthetic-fail.test", "synth", transport=fail_transport, init_mode="none"
        )
        with self.assertRaises(TursoClientError):
            t_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(fail_transport.commit_requests, 0)
        self.assertGreaterEqual(fail_transport.rollback_requests, 1)
        self.assertEqual(t_repo.get_schema_version(), 6)

        # 3. Stale preflight / competing migration race (DB altered between preflight SELECT and TX fence)
        race_conn = sqlite3.connect(":memory:")
        self.addCleanup(race_conn.close)
        for ddl in get_schema_v6_init_statements():
            race_conn.execute(ddl)
        race_conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
        race_conn.commit()

        # First run inspect_schema_readonly_synthetic (~35+ requests), so trigger mutation right on BEGIN TX request
        race_probe_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://synthetic-race.test",
            "synth",
            transport=MockHranaFaultTransport(race_conn),
            init_mode="none",
        )
        preflight_reqs = MockHranaFaultTransport(race_conn)
        race_probe_repo2 = TursoStateRepository.create_synthetic_v7_fixture(
            "https://synthetic-race.test",
            "synth",
            transport=preflight_reqs,
            init_mode="none",
        )
        race_probe_repo2.inspect_schema_readonly_synthetic()
        tx_request_index = preflight_reqs.request_count + 1

        race_transport = MockHranaFaultTransport(
            race_conn,
            mutate_on_request_index=tx_request_index,
            mutate_sql="CREATE TABLE staging_run_journal (run_id TEXT PRIMARY KEY);",
        )
        race_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://synthetic-race.test", "synth", transport=race_transport, init_mode="none"
        )
        with self.assertRaises(SchemaMigrationError):
            race_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(race_transport.commit_requests, 0)
        self.assertGreaterEqual(race_transport.rollback_requests, 1)
        self.assertEqual(race_transport.write_sqls, [])
        # staging_run_journal created by competitor remains untouched and v7 digest_batches was rolled back
        tbls = {r[0] for r in race_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        self.assertIn("staging_run_journal", tbls)
        self.assertNotIn("digest_batches", tbls)

    def test_11_pre_commit_validator_verified_rollback_unknown_and_no_validator_compat(self):
        """Exercise Turso pre_commit_validator rejection, verified/unconfirmed rollback, ambiguous COMMIT, and zero retry."""
        # 1. Existing no-validator execute_transaction contract stays unchanged
        compat_conn = sqlite3.connect(":memory:")
        self.addCleanup(compat_conn.close)
        for ddl in get_schema_v6_init_statements():
            compat_conn.execute(ddl)
        compat_transport = MockHranaFaultTransport(compat_conn)
        compat_client = TursoHTTPClient("https://compat.test", "synth", transport=compat_transport)
        self.addCleanup(compat_client.close)
        compat_res = compat_client.execute_transaction([
            ("INSERT INTO run_locks VALUES ('k1', 'w1', 't1', 't2', 't1')", []),
            ("UPDATE run_locks SET worker_id = 'w2' WHERE lock_key = 'k1'", []),
        ])
        self.assertEqual(len(compat_res), 2)
        self.assertEqual(compat_res[1].affected_row_count, 1)
        self.assertEqual(compat_transport.commit_requests, 1)

        # 2. Pre-COMMIT validator invokes once, verifies ROLLBACK+close, dispatches 0 COMMIT
        val_calls: list[int] = []

        def _reject_once(results):
            val_calls.append(len(results))
            raise RuntimeError("pre-COMMIT guard mismatch")

        with self.assertRaisesRegex(RuntimeError, "pre-COMMIT guard mismatch"):
            compat_client.execute_transaction(
                [("INSERT INTO run_locks VALUES ('k2', 'w1', 't1', 't2', 't1')", [])],
                pre_commit_validator=_reject_once,
            )
        self.assertEqual(len(val_calls), 1)
        self.assertEqual(compat_transport.commit_requests, 1)  # unchanged from test part 1
        self.assertEqual(compat_transport.rollback_requests, 1)
        self.assertIsNone(compat_conn.execute("SELECT 1 FROM run_locks WHERE lock_key='k2'").fetchone())

        # 3. Unconfirmed rollback (http_500, timeout, nonempty_rows, bad_close, missing baton) -> TursoAmbiguousTransactionError
        for rb_mode, omit_baton in (
            ("http_500", False),
            ("timeout", False),
            ("nonempty_rows", False),
            ("bad_close", False),
            ("normal", True),
        ):
            with self.subTest(rollback_mode=rb_mode, omit_baton=omit_baton):
                rb_conn = sqlite3.connect(":memory:")
                for ddl in get_schema_v6_init_statements():
                    rb_conn.execute(ddl)
                rb_t = MockHranaFaultTransport(rb_conn, rollback_mode=rb_mode, omit_begin_baton=omit_baton)
                rb_c = TursoHTTPClient("https://rb-fail.test", "synth", transport=rb_t)
                with self.assertRaises(TursoAmbiguousTransactionError):
                    rb_c.execute_transaction(
                        [("INSERT INTO run_locks VALUES ('k_rb', 'w1', 't1', 't2', 't1')", [])],
                        pre_commit_validator=lambda _res: (_ for _ in ()).throw(ValueError("guard rejected")),
                    )
                self.assertEqual(rb_t.commit_requests, 0)
                rb_c.close()
                rb_conn.close()

        # 4. Ambiguous COMMIT (timeout, 503, malformed JSON) latches UNKNOWN and denies blind retry with 0 HTTP requests
        for commit_mode in ("timeout", "http_503", "malformed_json"):
            with self.subTest(commit_mode=commit_mode):
                amb_conn = sqlite3.connect(":memory:")
                for ddl in get_schema_v6_init_statements():
                    amb_conn.execute(ddl)
                amb_conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
                amb_conn.commit()
                amb_t = MockHranaFaultTransport(amb_conn, commit_mode=commit_mode)
                amb_repo = TursoStateRepository.create_synthetic_v7_fixture(
                    "https://ambiguous.test", "synth", transport=amb_t, init_mode="none"
                )
                with self.assertRaises(TursoAmbiguousTransactionError):
                    amb_repo.upgrade_v6_to_application_v7_synthetic()

                reqs_at_unknown = amb_t.request_count
                # Blind retry denied fail-closed with ZERO outbound HTTP requests
                with self.assertRaises(TursoAmbiguousTransactionError):
                    amb_repo.upgrade_v6_to_application_v7_synthetic()
                self.assertEqual(amb_t.request_count, reqs_at_unknown)

                # Read-only synthetic inspection remains permitted post-UNKNOWN
                post_state = amb_repo.inspect_schema_readonly_synthetic()
                self.assertIn(post_state.state, (SchemaProfileState.EXACT_HISTORICAL_V6, SchemaProfileState.EXACT_APPLICATION_V7))
                amb_repo.close()
                amb_conn.close()

    def test_12_historical_phase_gate_backup_compatibility_and_synthetic_snapshot_rollback(self):
        """Verify staging phase gate, default backup/restore rejection, and synthetic snapshot rollback."""
        self.assertEqual(SUPPORTED_BACKUP_SCHEMA_VERSIONS, {5, 6})

        # 1. Fresh v6 baseline passes phase gate & backup/restore untouched
        v6_path = self.root / "hist_v6.db"
        v6_repo = SqliteStateRepository.create_owned_synthetic_fixture(v6_path, target_schema_version=6)
        self.addCleanup(v6_repo.close)
        with v6_repo._connection() as conn:
            _seed_historical_v6_rows(conn)

        with closing(sqlite3.connect(f"file:{v6_path.as_posix()}?mode=ro", uri=True)) as v6_ro:
            v6_gate = evaluate_offline_schema_phase_gate(v6_ro)
            self.assertEqual(v6_gate.phase, SchemaPhase.V6_BASELINE_OFFLINE)

        key = os.urandom(32)
        ledger_dir = self.root / "backup_ledgers"
        ledger_dir.mkdir(parents=True, exist_ok=True)
        delivery_ledger = ledger_dir / "telegram_digest_delivery_ledger.json"
        budget_ledger = ledger_dir / "experiment_budget_ledger.json"
        delivery_ledger.write_text(json.dumps({"version": 1, "deliveries": {}}), encoding="utf-8")
        budget_ledger.write_text(json.dumps({"version": 1, "batches": {}, "daily_totals": {}}), encoding="utf-8")

        backup_v6 = create_backup(
            key=key,
            db_path=v6_path,
            delivery_ledger_path=delivery_ledger,
            budget_ledger_path=budget_ledger,
        )
        self.assertEqual(backup_v6.manifest["schema_version"], 6)
        verify_v6 = verify_restore_archive(
            backup_v6.envelope_bytes,
            key,
            staging_dir=self.root / "restore_v6_stage",
        )
        self.assertTrue(verify_v6.success)

        # Synthetic pre-upgrade snapshot file taken BEFORE upgrade
        pre_upgrade_snapshot = self.root / "v6_pre_upgrade_snapshot.db"
        shutil.copy2(v6_path, pre_upgrade_snapshot)

        # 2. Upgrade to Application v7: staging phase gate returns DENY (non-mutating), default restore rejects v7
        up_res = v6_repo.upgrade_owned_synthetic_fixture_to_v7()
        self.assertTrue(up_res["upgraded"])

        v7_bytes_before = v6_path.read_bytes()
        with closing(sqlite3.connect(f"file:{v6_path.as_posix()}?mode=ro", uri=True)) as v7_ro:
            v7_gate = evaluate_offline_schema_phase_gate(v7_ro)
            self.assertNotEqual(v7_gate.phase, SchemaPhase.V6_BASELINE_OFFLINE)
            self.assertNotEqual(v7_gate.phase, SchemaPhase.V6_WITH_CANDIDATE_JOURNAL_OFFLINE)
            self.assertEqual(v7_gate.phase, SchemaPhase.DENY)
        self.assertEqual(v6_path.read_bytes(), v7_bytes_before)

        v6_preflight = CloudPreflightValidator(v6_repo).validate()
        self.assertFalse(v6_preflight.success)
        self.assertTrue(v6_preflight.is_non_mutating)

        # Default restore allowlist {5, 6} rejects v7 staging DB & v7 backup archive
        with self.assertRaisesRegex(RestoreVerificationError, "Schema version mismatch"):
            verify_staging_database(v6_path)

        backup_v7 = create_backup(
            key=key,
            db_path=v6_path,
            delivery_ledger_path=delivery_ledger,
            budget_ledger_path=budget_ledger,
        )
        self.assertEqual(backup_v7.manifest["schema_version"], 7)
        with self.assertRaisesRegex(RestoreVerificationError, "Manifest schema version mismatch"):
            verify_restore_archive(
                backup_v7.envelope_bytes,
                key,
                staging_dir=self.root / "restore_v7_stage",
            )

        # 3. Demonstrate rollback via restoring synthetic pre-upgrade v6 snapshot
        v6_repo.close()
        shutil.copy2(pre_upgrade_snapshot, v6_path)
        rolled_back_repo = SqliteStateRepository(v6_path)
        self.addCleanup(rolled_back_repo.close)
        self.assertEqual(rolled_back_repo.get_schema_version(), 6)
        with closing(sqlite3.connect(f"file:{v6_path.as_posix()}?mode=ro", uri=True)) as rb_ro:
            rb_gate = evaluate_offline_schema_phase_gate(rb_ro)
            self.assertEqual(rb_gate.phase, SchemaPhase.V6_BASELINE_OFFLINE)
        rb_preflight = CloudPreflightValidator(rolled_back_repo).validate()
        self.assertTrue(rb_preflight.success)

    def test_13_p1_1_staged_tx_fencing_and_unknown_latch_contracts(self):
        """Verify Stage 1 in-TX preflight fence (0 DDL/DML on stale state), rollback+UNKNOWN ACK rules, and bypass denial."""
        # 1. Stale starting profile triggers Stage 1 fence abort on fresh init with ZERO DDL/DML dispatched
        init_conn = sqlite3.connect(":memory:")
        self.addCleanup(init_conn.close)
        race_init_t = MockHranaFaultTransport(
            init_conn,
            mutate_on_request_index=3,  # inspect uses 2 SELECTs; req #3 is Stage 1 BEGIN
            mutate_sql="CREATE TABLE concurrent_winner (id TEXT PRIMARY KEY);",
        )
        init_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://stale-init.test", "synth", transport=race_init_t, init_mode="none"
        )
        with self.assertRaises(SchemaMigrationError):
            init_repo.initialize_application_v7_synthetic()
        self.assertEqual(race_init_t.write_sqls, [])
        self.assertEqual(race_init_t.commit_requests, 0)
        self.assertGreaterEqual(race_init_t.rollback_requests, 1)

        # 2. Statement error + rollback failure (http_500, timeout, bad_close, missing_close, nonempty_rows) -> UNKNOWN
        for rb_mode in ("http_500", "timeout", "bad_close", "missing_close", "nonempty_rows"):
            with self.subTest(stmt_plus_rollback_mode=rb_mode):
                conn = sqlite3.connect(":memory:")
                for ddl in get_schema_v6_init_statements():
                    conn.execute(ddl)
                conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
                conn.commit()
                t = MockHranaFaultTransport(
                    conn,
                    fail_sql_substring="idx_notifications_digest_batch_id",
                    rollback_mode=rb_mode,
                )
                repo = TursoStateRepository.create_synthetic_v7_fixture(
                    "https://stmt-rb-fail.test", "synth", transport=t, init_mode="none"
                )
                with self.assertRaises(TursoAmbiguousTransactionError):
                    repo.upgrade_v6_to_application_v7_synthetic()
                self.assertEqual(t.commit_requests, 0)
                conn.close()

        # 3. Malformed/truncated Stage 1 & Stage 2 results, missing baton, COMMIT close failures -> UNKNOWN
        for case_name, kwargs in (
            ("missing_begin_baton", {"omit_begin_baton": True}),
            ("missing_stage2_baton", {"omit_stage2_baton": True}),
            (
                "truncated_stage1",
                {
                    "truncate_results_on_sql_substring": "PRAGMA main.table_xinfo(processed_articles)",
                    "truncate_only_in_tx": True,
                },
            ),
            ("truncated_stage2", {"truncate_results_on_sql_substring": "INSERT INTO schema_migrations"}),
            ("commit_bad_close", {"commit_mode": "bad_close"}),
            ("commit_missing_close", {"commit_mode": "missing_close"}),
        ):
            with self.subTest(malformed_case=case_name):
                conn = sqlite3.connect(":memory:")
                for ddl in get_schema_v6_init_statements():
                    conn.execute(ddl)
                conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
                conn.commit()
                t = MockHranaFaultTransport(conn, **kwargs)
                repo = TursoStateRepository.create_synthetic_v7_fixture(
                    "https://malformed-ack.test", "synth", transport=t, init_mode="none"
                )
                with self.assertRaises(TursoAmbiguousTransactionError):
                    repo.upgrade_v6_to_application_v7_synthetic()
                if case_name == "truncated_stage1":
                    self.assertEqual(t.write_sqls, [])
                # Confirm fresh wrapper reconstruction over same halted transport cannot mutate,
                # while read-only inspection stays available.
                fresh_repo = TursoStateRepository.create_synthetic_v7_fixture(
                    "https://malformed-ack.test", "synth", transport=t, init_mode="none"
                )
                before_mut = len(t.write_sqls)
                with self.assertRaises(TursoAmbiguousTransactionError):
                    fresh_repo.upgrade_v6_to_application_v7_synthetic()
                with self.assertRaises(TursoAmbiguousTransactionError):
                    fresh_repo.initialize_application_v7_synthetic()
                with self.assertRaises(TursoAmbiguousTransactionError):
                    fresh_repo._init_db()
                with self.assertRaises(TursoAmbiguousTransactionError):
                    fresh_repo.acquire_run_lock("W1", 15)
                with self.assertRaises(TursoAmbiguousTransactionError):
                    fresh_repo.client.execute_transaction([("INSERT INTO run_locks VALUES ('k','w','a','b','a')", [])])
                self.assertEqual(len(t.write_sqls), before_mut)
                insp = fresh_repo.inspect_schema_readonly_synthetic()
                self.assertIsNotNone(insp.state)
                conn.close()

        # 4. Non-httpx post() exception inside execute_staged_transaction -> UNKNOWN (never masked or rolled back blindly)
        err_conn = sqlite3.connect(":memory:")
        self.addCleanup(err_conn.close)
        for ddl in get_schema_v6_init_statements():
            err_conn.execute(ddl)
        err_conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
        err_conn.commit()
        err_t = MockHranaFaultTransport(err_conn)
        err_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://post-crash.test", "synth", transport=err_t, init_mode="none"
        )
        orig_post = httpx.Client.post

        def _crash_on_commit(client_self, url, **kw):
            payload = kw.get("json", {})
            sqls = [str(r.get("stmt", {}).get("sql", "")).upper() for r in payload.get("requests", []) if r.get("type") == "execute"]
            if "COMMIT" in sqls:
                raise RuntimeError("Simulated non-httpx post error during COMMIT")
            return orig_post(client_self, url, **kw)

        with patch.object(httpx.Client, "post", autospec=True, side_effect=_crash_on_commit):
            with self.assertRaises(TursoAmbiguousTransactionError):
                err_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertIsInstance(err_repo.inspect_schema_readonly_synthetic().state, SchemaProfileState)

    def test_14_p1_2_sqlite_ownership_aliases_and_turso_per_dispatch_guards(self):
        """Verify SQLite exclusive creation, pre-mkdir rejection, hardlink/reparse alias rejection, and Turso per-dispatch swaps."""
        # 1. Unauthorized direct v7 constructor fails BEFORE mkdir or filesystem writes
        unauth_dir = self.root / "never_created_unauth_v7" / "v7.db"
        with self.assertRaises(DeliveryStateError):
            SqliteStateRepository(unauth_dir, _init_target_version=7)
        self.assertFalse(unauth_dir.parent.exists())

        # 2. Pre-existing 0-byte empty file cannot be adopted by create_owned_synthetic_fixture
        empty_file = self.root / "existing_zero_byte.db"
        empty_file.touch()
        with self.assertRaises(DeliveryStateError):
            SqliteStateRepository.create_owned_synthetic_fixture(empty_file, target_schema_version=7)

        # 3. Hardlink alias rejection (real os.link if supported, plus mocked st_nlink=2 verification)
        owned_v6 = self.root / "owned_hardlink_v6.db"
        owned_repo = SqliteStateRepository.create_owned_synthetic_fixture(owned_v6, target_schema_version=6)
        ownership = owned_repo.get_synthetic_fixture_ownership()
        link_alias = self.root / "alias_hardlink_v6.db"
        try:
            os.link(owned_v6, link_alias)
            hardlink_created = True
        except OSError:
            hardlink_created = False

        if hardlink_created:
            self.assertEqual(os.lstat(owned_v6).st_nlink, 2)
            with self.assertRaises(DeliveryStateError):
                with owned_repo._connection():
                    pass
            with self.assertRaises(DeliveryStateError):
                owned_repo.upgrade_owned_synthetic_fixture_to_v7()
            with self.assertRaises(DeliveryStateError):
                SqliteStateRepository.reopen_owned_synthetic_v7_fixture(ownership)
            with self.assertRaises(DeliveryStateError):
                owned_repo.close()
            link_alias.unlink(missing_ok=True)
            owned_repo.close()
        else:
            # Deterministic fallback verification when OS/FS disables hardlinks
            real_lstat = os.lstat

            def _fake_hardlink_lstat(p, *a, **kw):
                st_res = real_lstat(p, *a, **kw)
                if Path(str(p)) == owned_v6.resolve():
                    vals = list(st_res)
                    vals[3] = 2  # st_nlink = 2
                    return os.stat_result(vals)
                return st_res

            with patch("os.lstat", side_effect=_fake_hardlink_lstat):
                with self.assertRaises(DeliveryStateError):
                    with owned_repo._connection():
                        pass
                with self.assertRaises(DeliveryStateError):
                    SqliteStateRepository.reopen_owned_synthetic_v7_fixture(ownership)
            owned_repo.close()

        # 4. Windows reparse-point/junction rejection before mkdir when platform defines FILE_ATTRIBUTE_REPARSE_POINT
        reparse_attr = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
        if reparse_attr:
            junc_path = self.root / "junction_dir" / "new_sub" / "v7.db"
            real_lstat = os.lstat

            class _ReparseStat:
                st_mode = stat.S_IFDIR
                st_nlink = 1
                st_file_attributes = reparse_attr

            def _fake_reparse_lstat(p, *a, **kw):
                if Path(str(p)).name == "junction_dir":
                    return _ReparseStat()
                return real_lstat(p, *a, **kw)

            with patch("os.lstat", side_effect=_fake_reparse_lstat):
                with patch("pathlib.Path.mkdir", side_effect=AssertionError("mkdir must not execute on reparse path")):
                    with self.assertRaises(DeliveryStateError):
                        SqliteStateRepository.create_owned_synthetic_fixture(junc_path, target_schema_version=7)

        # 5. Turso per-dispatch URL/token/header/mounts/transport swap BEFORE metadata reads & mid-TX
        backing = sqlite3.connect(":memory:")
        self.addCleanup(backing.close)
        pinned_t = MockHranaFaultTransport(backing)
        other_t = MockHranaFaultTransport(backing)
        repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://per-dispatch.test", "synth-tok", transport=pinned_t, init_mode="v6"
        )
        client_obj = repo.client._get_client()
        orig_auth_hdr = client_obj.headers["Authorization"]
        reqs_baseline = pinned_t.request_count

        with patch.object(httpx.Client, "post", side_effect=AssertionError("No HTTP dispatch allowed on swapped fixture")):
            # Swap auth_token -> denied on inspect_schema_readonly_synthetic
            repo.client.auth_token = "evil-token"
            with self.assertRaises(PermissionError):
                repo.inspect_schema_readonly_synthetic()
            repo.client.auth_token = "synth-tok"

            # Swap Authorization header -> denied on inspect
            client_obj.headers["Authorization"] = "Bearer wrong-token"
            with self.assertRaises(PermissionError):
                repo.inspect_schema_readonly_synthetic()
            client_obj.headers["Authorization"] = orig_auth_hdr

            # Swap pipeline_url -> denied on inspect
            repo.client.pipeline_url = "https://other-host.test/v2/pipeline"
            with self.assertRaises(PermissionError):
                repo.inspect_schema_readonly_synthetic()
            repo.client.pipeline_url = "https://per-dispatch.test/v2/pipeline"

            # Inject _mounts -> denied on inspect
            client_obj._mounts = {"https://": other_t}  # type: ignore[attr-defined]
            with self.assertRaises(PermissionError):
                repo.inspect_schema_readonly_synthetic()
            client_obj._mounts = {}  # type: ignore[attr-defined]

        self.assertEqual(pinned_t.request_count, reqs_baseline)
        self.assertEqual(other_t.request_count, 0)

        # Swap transport mid-TX inside _extra_pre_commit_validator -> converts unsafe COMMIT/ROLLBACK guard
        # failure to TursoAmbiguousTransactionError with 0 requests dispatched on swapped transport
        def _swap_mid_tx(_results):
            repo.client._get_client()._transport = other_t  # type: ignore[attr-defined]

        with self.assertRaises(TursoAmbiguousTransactionError):
            repo.upgrade_v6_to_application_v7_synthetic(_extra_pre_commit_validator=_swap_mid_tx)
        self.assertEqual(other_t.request_count, 0)

    def test_15_p1_3_case_sensitive_sql_literals_collation_constraints_and_mixed_case_markers(self):
        """Verify exact case-sensitive SQL literals, index collations/constraints, and mixed-case v7/journal rejection."""
        # 1. Change CHECK string literal 'PRIMARY_EDITOR' -> 'primary_editor' via writable_schema (same 16/151/20 counts)
        lit_path = self.root / "literal_case_drift.db"
        lit_repo = SqliteStateRepository.create_owned_synthetic_fixture(lit_path, target_schema_version=7)
        self.addCleanup(lit_repo.close)
        with lit_repo._connection() as conn:
            orig_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='digest_batches'"
            ).fetchone()[0]
        drifted_sql = orig_sql.replace("'PRIMARY_EDITOR'", "'primary_editor'")
        self.assertNotEqual(orig_sql, drifted_sql)
        with lit_repo._connection() as conn:
            conn.execute("PRAGMA writable_schema = ON")
            conn.execute("UPDATE sqlite_master SET sql = ? WHERE type='table' AND name='digest_batches'", (drifted_sql,))
            conn.execute("PRAGMA writable_schema = OFF")
        insp_lit = lit_repo.inspect_schema_readonly()
        self.assertEqual((insp_lit.tables_count, insp_lit.columns_count, insp_lit.explicit_indexes_count), (16, 151, 20))
        self.assertNotEqual(insp_lit.state, SchemaProfileState.EXACT_APPLICATION_V7)

        # 2. Index with COLLATE NOCASE (same 16/151/20 counts) rejected on SQLite and Turso
        coll_path = self.root / "collation_drift.db"
        coll_repo = SqliteStateRepository.create_owned_synthetic_fixture(coll_path, target_schema_version=7)
        self.addCleanup(coll_repo.close)
        with coll_repo._connection() as conn:
            conn.execute("DROP INDEX idx_notifications_digest_batch_id")
            conn.execute(
                "CREATE INDEX idx_notifications_digest_batch_id ON notifications (digest_batch_id COLLATE NOCASE)"
            )
        insp_coll = coll_repo.inspect_schema_readonly()
        self.assertEqual((insp_coll.tables_count, insp_coll.columns_count, insp_coll.explicit_indexes_count), (16, 151, 20))
        self.assertNotEqual(insp_coll.state, SchemaProfileState.EXACT_APPLICATION_V7)

        turso_backing = sqlite3.connect(":memory:")
        self.addCleanup(turso_backing.close)
        t_coll = MockHranaFaultTransport(turso_backing)
        t_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://collation-turso.test", "synth", transport=t_coll, init_mode="v7"
        )
        turso_backing.execute("DROP INDEX idx_notifications_digest_batch_id")
        turso_backing.execute(
            "CREATE INDEX idx_notifications_digest_batch_id ON notifications (digest_batch_id COLLATE NOCASE)"
        )
        turso_backing.commit()
        self.assertNotEqual(t_repo.inspect_schema_readonly_synthetic().state, SchemaProfileState.EXACT_APPLICATION_V7)

        # 3. Extra UNIQUE constraint (dropped index + replaced with extra unique constraint) rejected
        extra_uq_path = self.root / "extra_uq_drift.db"
        uq_repo = SqliteStateRepository.create_owned_synthetic_fixture(extra_uq_path, target_schema_version=7)
        self.addCleanup(uq_repo.close)
        with uq_repo._connection() as conn:
            non_uq_idx = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='stories' AND sql IS NOT NULL LIMIT 1"
            ).fetchone()[0]
            conn.execute(f"DROP INDEX {non_uq_idx}")
            conn.execute(f"CREATE UNIQUE INDEX {non_uq_idx} ON stories (story_id)")
        insp_uq = uq_repo.inspect_schema_readonly()
        self.assertEqual((insp_uq.tables_count, insp_uq.columns_count, insp_uq.explicit_indexes_count), (16, 151, 20))
        self.assertNotEqual(insp_uq.state, SchemaProfileState.EXACT_APPLICATION_V7)

        # 4. Mixed-case forbidden markers refused by default-v6 SQLite and Turso with 0 writes
        mixed_sql_path = self.root / "mixed_case_v6_refuse.db"
        m_repo = SqliteStateRepository.create_owned_synthetic_fixture(mixed_sql_path, target_schema_version=6)
        m_repo.close()
        with closing(sqlite3.connect(mixed_sql_path)) as mconn:
            mconn.execute("CREATE TABLE Staging_Run_Journal (run_id TEXT PRIMARY KEY)")
            mconn.commit()
        before_bytes = mixed_sql_path.read_bytes()
        with self.assertRaises(SchemaMigrationError):
            SqliteStateRepository(mixed_sql_path)
        self.assertEqual(mixed_sql_path.read_bytes(), before_bytes)

        turso_mixed = sqlite3.connect(":memory:")
        self.addCleanup(turso_mixed.close)
        for ddl in get_schema_v6_init_statements():
            turso_mixed.execute(ddl)
        turso_mixed.execute("ALTER TABLE notifications ADD COLUMN Digest_Batch_ID TEXT")
        turso_mixed.commit()
        mt = MockHranaFaultTransport(turso_mixed)
        with self.assertRaises(SchemaMigrationError):
            TursoStateRepository("https://mixed-v6.test", "synth", transport=mt, init_schema=True)
        self.assertEqual(mt.write_sqls, [])

    def test_16_p1_4_domain_enum_and_strict_json_validation(self):
        """Verify domain enum coverage via Article.create/EditorialAssessment and rejection of aliases/NaN/dup keys."""
        now = utc_now()
        for market in (Market.TR, Market.EN):
            art = Article.create(
                url="https://wire.example.test/story-1",
                title="Confirmed Event",
                source="Anadolu Wire",
                market=market,
                published_at=now,
                snippet="Verified factual summary.",
                canonical_url="https://wire.example.test/canonical-1",
            )
            cm_payload = {
                "schema_version": 1,
                "reliability_score": 0.92,
                "priority_reasons": ["verified_wire"],
                "cluster_article_ids": [art.id],
                "cluster_size": 1,
                "cluster_publishers": [art.source],
                "cluster_headlines": [art.title],
                "cluster_supporting_articles": [
                    {
                        "id": art.id,
                        "title": art.title,
                        "url": art.url,
                        "source": art.source,
                        "market": art.market.value,
                        "published_at": art.published_at.isoformat(),
                        "reliability_score": 0.92,
                    }
                ],
            }
            self.assertEqual(validate_candidate_metadata_payload(cm_payload)["schema_version"], 1)

            for ver_status in VerificationStatus:
                for disp in (*list(EditorialDisposition), None):
                    ea = EditorialAssessment(
                        assessment_id=f"ASM-{market.value}-{ver_status.value}",
                        story_id="STORY-1",
                        kind=EditorialKind.NEW,
                        score=84,
                        headline_tr="Dogrulanmis Haber",
                        cover_title_tr="KAPAK",
                        caption_idea_tr="Kisa aciklama",
                        why_efso_tr="Onemli gelisme",
                        suggested_format=SuggestedFormat.POST,
                        category=StoryCategory.GLOBAL,
                        article_ids=[art.id],
                        verification_status=ver_status,
                        is_publishable=True,
                        source_urls=[art.url],
                        supporting_articles=[art],
                        created_at=now,
                        disposition=disp,
                    )
                    ea_payload: dict = {
                        "schema_version": 1,
                        "article_ids": list(ea.article_ids),
                        "verification_status": ea.verification_status.value,
                        "is_publishable": ea.is_publishable,
                        "source_urls": list(ea.source_urls),
                        "supporting_articles": [
                            {
                                "id": art.id,
                                "title": art.title,
                                "url": art.url,
                                "canonical_url": art.canonical_url,
                                "source": art.source,
                                "market": art.market.value,
                                "published_at": art.published_at.isoformat(),
                                "snippet": art.snippet,
                            }
                        ],
                    }
                    if ea.disposition is not None:
                        ea_payload["disposition"] = ea.disposition.value
                    validated = validate_editorial_assessment_payload(ea_payload)
                    self.assertEqual(validated["verification_status"], ver_status.value)

        base_ea = {
            "schema_version": 1,
            "article_ids": ["ART-1"],
            "verification_status": "OFFICIAL_CONFIRMATION",
            "is_publishable": True,
            "source_urls": ["https://example.test/a1"],
            "supporting_articles": [
                {
                    "id": "ART-1",
                    "title": "Title",
                    "url": "https://example.test/a1",
                    "canonical_url": None,
                    "source": "Wire",
                    "market": "TR",
                    "published_at": "2026-12-01T06:00:00+00:00",
                    "snippet": "Snippet",
                }
            ],
        }
        # Reject invented verification_status, disposition, market, bad URLs, naive dates
        for bad_payload in (
            {**base_ea, "verification_status": "OFFICIAL_OR_PRIMARY"},
            {**base_ea, "verification_status": "MULTI_SOURCE_CONFIRMED"},
            {**base_ea, "verification_status": "SENSITIVE_PERSONAL_HEALTH"},
            {**base_ea, "verification_status": "official_confirmation"},
            {**base_ea, "disposition": "PUBLISHABLE"},
            {**base_ea, "disposition": "HOLD_VERIFICATION"},
            {**base_ea, "disposition": "digest"},
            {**base_ea, "source_urls": ["ftp://example.test/bad"]},
            {
                **base_ea,
                "supporting_articles": [{**base_ea["supporting_articles"][0], "market": "GLOBAL"}],
            },
            {
                **base_ea,
                "supporting_articles": [{**base_ea["supporting_articles"][0], "published_at": "2026-12-01T06:00:00"}],
            },
        ):
            with self.assertRaises(SchemaPayloadValidationError):
                validate_editorial_assessment_payload(bad_payload)

        # Reject duplicate JSON keys and non-standard NaN/Infinity tokens in JSON strings & floats
        dup_ea_json = '{"schema_version":1,"schema_version":1,"article_ids":["A"],"verification_status":"OFFICIAL_CONFIRMATION","is_publishable":true}'
        with self.assertRaises(SchemaPayloadValidationError):
            validate_editorial_assessment_payload(dup_ea_json)

        nan_cm_json = '{"schema_version":1,"reliability_score":NaN}'
        with self.assertRaises(SchemaPayloadValidationError):
            validate_candidate_metadata_payload(nan_cm_json)
        with self.assertRaises(SchemaPayloadValidationError):
            validate_candidate_metadata_payload({"schema_version": 1, "reliability_score": float("inf")})
        with self.assertRaises(SchemaPayloadValidationError):
            compute_digest_snapshot_sha256({"schema_version": 1, "bad": float("nan")})

    def test_17_review2_sqlite_uri_encoding_decoys_and_close_guard_ordering(self):
        """Verify percent-encoded SQLite read-only URIs vs sibling decoys, lexical guard order, and close() checks."""
        # 1. Sibling v6 decoys vs owned special-character v7 filenames
        for decoy_name in ("owned", "owned pct.db"):
            decoy_path = self.root / decoy_name
            decoy_repo = SqliteStateRepository.create_owned_synthetic_fixture(decoy_path, target_schema_version=6)
            decoy_repo.close()

        special_names = ["owned#frag.db", "owned%20pct.db", "owned#a%25b.db"]
        if os.name != "nt":
            special_names.append("owned?other.db")

        for idx, fname in enumerate(special_names):
            with self.subTest(special_filename=fname):
                target_path = self.root / fname
                repo = SqliteStateRepository.create_owned_synthetic_fixture(target_path, target_schema_version=7)
                marker_key = f"MARKER-{idx}-{fname}"
                with repo._connection() as conn:
                    conn.execute(
                        "INSERT INTO run_locks (lock_key, worker_id, acquired_at, expires_at, heartbeat_at) "
                        "VALUES (?, ?, '2026-12-01T00:00:00Z', '2026-12-01T01:00:00Z', '2026-12-01T00:00:00Z')",
                        (marker_key, fname),
                    )
                non_wal_before = sorted(
                    p.name for p in self.root.iterdir() if not p.name.endswith(("-wal", "-shm"))
                )
                insp = repo.inspect_schema_readonly()
                self.assertEqual(insp.state, SchemaProfileState.EXACT_APPLICATION_V7)
                self.assertEqual((insp.tables_count, insp.columns_count, insp.explicit_indexes_count), (16, 151, 20))
                ownership = repo.get_synthetic_fixture_ownership()
                repo.close()

                reopened = SqliteStateRepository.reopen_owned_synthetic_v7_fixture(ownership)
                with reopened._connection() as rconn:
                    row = rconn.execute(
                        "SELECT worker_id FROM run_locks WHERE lock_key = ?", (marker_key,)
                    ).fetchone()
                    self.assertIsNotNone(row)
                    self.assertEqual(row["worker_id"], fname)
                reopened.close()
                non_wal_after = sorted(
                    p.name for p in self.root.iterdir() if not p.name.endswith(("-wal", "-shm"))
                )
                self.assertEqual(non_wal_after, non_wal_before)

        # 2. Unsafe lexical & non-temp targets rejected BEFORE resolve/islink/lstat/stat/mkdir
        orig_lstat = os.lstat
        orig_stat = os.stat
        orig_islink = os.path.islink
        orig_resolve = Path.resolve

        def _spy_reject(markers: tuple[str, ...]):
            def _check(p: object) -> None:
                s = str(p).lower()
                for m in markers:
                    if m in s:
                        raise AssertionError(f"Prohibited metadata probe on {m}: {p}")

            def _lstat(p, *a, **kw):
                _check(p)
                return orig_lstat(p, *a, **kw)

            def _stat(p, *a, **kw):
                _check(p)
                return orig_stat(p, *a, **kw)

            def _islink(p):
                _check(p)
                return orig_islink(p)

            def _resolve(self_path, *a, **kw):
                _check(self_path)
                return orig_resolve(self_path, *a, **kw)

            return _lstat, _stat, _islink, _resolve

        lstat_spy, stat_spy, islink_spy, resolve_spy = _spy_reject(("radar.db", "never_probe_non_temp"))
        with (
            patch("os.lstat", side_effect=lstat_spy),
            patch("os.stat", side_effect=stat_spy),
            patch("os.path.islink", side_effect=islink_spy),
            patch.object(Path, "resolve", resolve_spy),
            patch.object(Path, "mkdir", side_effect=AssertionError("mkdir must not run")),
        ):
            for bad_target in (
                Path("data/radar.db"),
                Path.home() / "never_probe_non_temp" / "v7.db",
            ):
                with self.assertRaises(DeliveryStateError):
                    SqliteStateRepository.create_owned_synthetic_fixture(bad_target, target_schema_version=7)

        # 3. close() rejects substituted lexical/decoy targets before probing target metadata,
        #    and closes cleanly on an already-unlinked owned fixture.
        owned_close = self.root / "owned_close_order.db"
        decoy_other = self.root / "decoy_other_close.db"
        decoy_other.touch()
        close_repo = SqliteStateRepository.create_owned_synthetic_fixture(owned_close, target_schema_version=7)
        orig_close_path = close_repo.db_path

        cl_lstat, cl_stat, cl_islink, cl_resolve = _spy_reject(("radar.db", "decoy_other_close.db"))
        with (
            patch("os.lstat", side_effect=cl_lstat),
            patch("os.stat", side_effect=cl_stat),
            patch("os.path.islink", side_effect=cl_islink),
            patch.object(Path, "resolve", cl_resolve),
        ):
            close_repo.db_path = Path("data/radar.db")
            with self.assertRaises(DeliveryStateError):
                close_repo.close()
            close_repo.db_path = decoy_other
            with self.assertRaises(DeliveryStateError):
                close_repo.close()

        close_repo.db_path = orig_close_path
        orig_close_path.unlink()
        close_repo.close()
        self.assertFalse(orig_close_path.exists())

    def test_18_review2_strict_hrana_evidence_stage1_ro_and_pinned_guards(self):
        """Verify strict Hrana affected_row_count/cols, empty descriptor checks, Stage 1 RO, BEGIN tails, and pinned no-validator rollback."""
        # 1. Boolean / missing / string / negative affected_row_count rejected -> UNKNOWN (0 COMMIT)
        for bad_count in (True, False, None, "1", -1, 1.0):
            with self.subTest(bad_affected_row_count=bad_count):
                conn = sqlite3.connect(":memory:")
                for ddl in get_schema_v6_init_statements():
                    conn.execute(ddl)
                conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
                conn.commit()

                def _mutate_affected(_idx, sqls, _baton, _reqs, resp, bad_val=bad_count):
                    data = json.loads(resp.content.decode("utf-8"))
                    for i, sql_u in enumerate(sqls):
                        if "INSERT INTO SCHEMA_MIGRATIONS" in sql_u:
                            res_obj = data["results"][i]["response"]["result"]
                            if bad_val is None:
                                res_obj.pop("affected_row_count", None)
                            else:
                                res_obj["affected_row_count"] = bad_val
                    return httpx.Response(200, json=data)

                t = MockHranaFaultTransport(conn, response_mutator=_mutate_affected)
                repo = TursoStateRepository.create_synthetic_v7_fixture(
                    "https://bad-affected.test", "synth", transport=t, init_mode="none"
                )
                with self.assertRaises(TursoAmbiguousTransactionError):
                    repo.upgrade_v6_to_application_v7_synthetic()
                self.assertEqual(t.commit_requests, 0)
                with self.assertRaises(TursoAmbiguousTransactionError):
                    repo.upgrade_v6_to_application_v7_synthetic()
                conn.close()

        # 2. Duplicate column descriptors rejected (Stage 1 -> UNKNOWN & 0 write SQL; inspect -> TursoClientError)
        dup_conn = sqlite3.connect(":memory:")
        self.addCleanup(dup_conn.close)
        for ddl in get_schema_v6_init_statements():
            dup_conn.execute(ddl)
        dup_conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
        dup_conn.commit()

        inject_dup = {"active": False}

        def _dup_cols_mutator(_idx, sqls, _baton, _reqs, resp):
            if not inject_dup["active"] or "BEGIN" not in sqls:
                return resp
            data = json.loads(resp.content.decode("utf-8"))
            data["results"][1]["response"]["result"]["cols"] = [
                {"name": "type"},
                {"name": "type"},
                {"name": "tbl_name"},
                {"name": "sql"},
            ]
            return httpx.Response(200, json=data)

        dup_t = MockHranaFaultTransport(dup_conn, response_mutator=_dup_cols_mutator)
        dup_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://dup-cols.test", "synth", transport=dup_t, init_mode="none"
        )
        inject_dup["active"] = True
        with self.assertRaises(TursoAmbiguousTransactionError):
            dup_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(dup_t.write_sqls, [])
        self.assertEqual(dup_t.commit_requests, 0)

        # Duplicate cols also rejected on read-only metadata read
        ro_dup_inject = {"on": True}

        def _ro_dup_mutator(_idx, sqls, _baton, _reqs, resp):
            if ro_dup_inject["on"] and any("SQLITE_MASTER" in s for s in sqls):
                data = json.loads(resp.content.decode("utf-8"))
                data["results"][0]["response"]["result"]["cols"][1] = {"name": "type"}
                return httpx.Response(200, json=data)
            return resp

        ro_dup_t = MockHranaFaultTransport(dup_conn, response_mutator=_ro_dup_mutator)
        ro_dup_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://ro-dup-cols.test", "synth", transport=ro_dup_t, init_mode="none"
        )
        with self.assertRaises(TursoClientError):
            ro_dup_repo.inspect_schema_readonly_synthetic()

        # 3. Empty wrong column descriptors (cols=[], rows=[]) never treated as valid empty schema
        empty_conn = sqlite3.connect(":memory:")
        self.addCleanup(empty_conn.close)
        stage1_empty_mode = {"mode": "ro_bad"}

        def _empty_wrong_cols(_idx, sqls, _baton, _reqs, resp):
            if stage1_empty_mode["mode"] == "ro_bad" and "BEGIN" not in sqls and any("SQLITE_MASTER" in s for s in sqls):
                data = json.loads(resp.content.decode("utf-8"))
                data["results"][0]["response"]["result"]["cols"] = []
                data["results"][0]["response"]["result"]["rows"] = []
                return httpx.Response(200, json=data)
            if stage1_empty_mode["mode"] == "tx_bad" and "BEGIN" in sqls:
                data = json.loads(resp.content.decode("utf-8"))
                data["results"][1]["response"]["result"]["cols"] = []
                data["results"][1]["response"]["result"]["rows"] = []
                return httpx.Response(200, json=data)
            return resp

        empty_t = MockHranaFaultTransport(empty_conn, response_mutator=_empty_wrong_cols)
        empty_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://empty-cols.test", "synth", transport=empty_t, init_mode="none"
        )
        with self.assertRaises(TursoClientError):
            empty_repo.inspect_schema_readonly_synthetic()

        stage1_empty_mode["mode"] = "tx_bad"
        with self.assertRaises(TursoAmbiguousTransactionError):
            empty_repo.initialize_application_v7_synthetic()
        self.assertEqual(empty_t.write_sqls, [])
        self.assertEqual(empty_t.commit_requests, 0)
        with self.assertRaises(TursoAmbiguousTransactionError):
            empty_repo.initialize_application_v7_synthetic()

        # 4. Direct non-read-only Stage 1 statement rejected BEFORE BEGIN dispatch (0 HTTP requests)
        s1_conn = sqlite3.connect(":memory:")
        self.addCleanup(s1_conn.close)
        s1_t = MockHranaFaultTransport(s1_conn)
        s1_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://stage1-ro.test", "synth", transport=s1_t, init_mode="none"
        )
        reqs_before_s1 = s1_t.request_count
        with self.assertRaises(ValueError):
            s1_repo.client.execute_staged_transaction(
                preflight_statements=[("CREATE TABLE evil (id TEXT)", [])],
                preflight_validator=lambda _r: [],
            )
        self.assertEqual(s1_t.request_count, reqs_before_s1)

        # 5. Contradictory BEGIN error tail & unverified BEGIN close -> UNKNOWN; clean BEGIN error -> TursoClientError
        # 5a. Contradictory tail (BEGIN error + tail ok)
        beg_conn = sqlite3.connect(":memory:")
        self.addCleanup(beg_conn.close)

        def _beg_contradictory(_idx, sqls, _baton, _reqs, _resp):
            if "BEGIN" in sqls:
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {"type": "error", "error": {"code": "SQLITE_BUSY", "message": "busy"}},
                            {
                                "type": "ok",
                                "response": {
                                    "type": "execute",
                                    "result": {"cols": [{"name": "x"}], "rows": [], "affected_row_count": 0},
                                },
                            },
                        ],
                    },
                )
            return _resp

        beg_t1 = MockHranaFaultTransport(beg_conn, response_mutator=_beg_contradictory)
        beg_repo1 = TursoStateRepository.create_synthetic_v7_fixture(
            "https://begin-tail.test", "synth", transport=beg_t1, init_mode="none"
        )
        with self.assertRaises(TursoAmbiguousTransactionError):
            beg_repo1.client.execute_staged_transaction(
                preflight_statements=[("SELECT 1", [])],
                preflight_validator=lambda _r: [],
            )
        with self.assertRaises(TursoAmbiguousTransactionError):
            beg_repo1.client.execute_transaction([("SELECT 1", [])])

        # 5b. BEGIN error with open baton whose close fails HTTP 500 -> UNKNOWN
        def _beg_unverified_close(_idx, sqls, in_baton, reqs, resp):
            if "BEGIN" in sqls:
                return httpx.Response(
                    200,
                    json={
                        "baton": "open-baton-begin-err",
                        "results": [
                            {"type": "error", "error": {"code": "SQLITE_BUSY", "message": "busy"}},
                            {"type": "error", "error": {"code": "SQLITE_ERROR", "message": "aborted"}},
                        ],
                    },
                )
            if in_baton == "open-baton-begin-err":
                return httpx.Response(500, json={"error": "close dropped"})
            return resp

        beg_t2 = MockHranaFaultTransport(beg_conn, response_mutator=_beg_unverified_close)
        beg_repo2 = TursoStateRepository.create_synthetic_v7_fixture(
            "https://begin-close-fail.test", "synth", transport=beg_t2, init_mode="none"
        )
        with self.assertRaises(TursoAmbiguousTransactionError):
            beg_repo2.client.execute_transaction([("SELECT 1", [])])

        # 5c. Positive control: clean BEGIN error with baton=None -> deterministic TursoClientError, no UNKNOWN latch
        def _beg_clean_err(_idx, sqls, _baton, _reqs, resp):
            if "BEGIN" in sqls:
                return httpx.Response(
                    200,
                    json={
                        "baton": None,
                        "results": [
                            {"type": "error", "error": {"code": "SQLITE_BUSY", "message": "busy"}},
                            {"type": "error", "error": {"code": "SQLITE_ERROR", "message": "not begun"}},
                        ],
                    },
                )
            return resp

        beg_t3 = MockHranaFaultTransport(beg_conn, response_mutator=_beg_clean_err)
        beg_repo3 = TursoStateRepository.create_synthetic_v7_fixture(
            "https://begin-clean.test", "synth", transport=beg_t3, init_mode="none"
        )
        with self.assertRaises(TursoClientError) as beg_ctx:
            beg_repo3.client.execute_transaction([("SELECT 1", [])])
        self.assertNotIsInstance(beg_ctx.exception, TursoAmbiguousTransactionError)
        self.assertEqual(beg_repo3.inspect_schema_readonly_synthetic().state, SchemaProfileState.EMPTY_UNINITIALIZED)

        # 6. Pinned synthetic no-validator execute_transaction swaps transport before rollback -> 0 unsafe HTTP + UNKNOWN
        pin_conn = sqlite3.connect(":memory:")
        self.addCleanup(pin_conn.close)
        for ddl in get_schema_v6_init_statements():
            pin_conn.execute(ddl)
        pin_conn.execute("INSERT INTO schema_migrations VALUES (6, '2026-10-20T10:00:00Z', 'v6')")
        pin_conn.commit()
        other_t = MockHranaFaultTransport(pin_conn)
        holder: dict[str, TursoStateRepository] = {}

        def _swap_after_begin(_idx, sqls, _baton):
            if "BEGIN" in sqls and "repo" in holder:
                # Corrupt cached inner client transport right before client validates response & enters rollback
                holder["repo"].client._get_client()._transport = other_t  # type: ignore[attr-defined]

        pin_t = MockHranaFaultTransport(pin_conn, on_request_callback=_swap_after_begin)
        pin_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://pinned-noval.test", "synth", transport=pin_t, init_mode="none"
        )
        holder["repo"] = pin_repo
        with self.assertRaises(TursoAmbiguousTransactionError):
            pin_repo.client.execute_transaction([("INSERT INTO nonexistent_table VALUES (1)", [])])
        self.assertEqual(other_t.request_count, 0)
        pin_repo.client._get_client()._transport = pin_t  # type: ignore[attr-defined]
        with self.assertRaises(TursoAmbiguousTransactionError):
            pin_repo.acquire_run_lock("W1", 15)

        # 7. Positive control: valid fresh v6 -> v7 upgrade over Review #2 strict pipeline succeeds cleanly
        pos_conn = sqlite3.connect(":memory:")
        self.addCleanup(pos_conn.close)
        pos_t = MockHranaFaultTransport(pos_conn)
        pos_repo = TursoStateRepository.create_synthetic_v7_fixture(
            "https://positive-control.test", "synth", transport=pos_t, init_mode="v6"
        )
        res = pos_repo.upgrade_v6_to_application_v7_synthetic()
        self.assertEqual(res["status"], "UPGRADED_V6_TO_V7")
        self.assertEqual(pos_repo.inspect_schema_readonly_synthetic().state, SchemaProfileState.EXACT_APPLICATION_V7)


if __name__ == "__main__":
    unittest.main()
