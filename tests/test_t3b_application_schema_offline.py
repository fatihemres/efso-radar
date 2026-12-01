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
from efso_radar.domain import DeliveryStateError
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
    ):
        self.conn = conn
        self.fail_sql_substring = fail_sql_substring
        self.mutate_on_request_index = mutate_on_request_index
        self.mutate_sql = mutate_sql
        self.rollback_mode = rollback_mode
        self.commit_mode = commit_mode
        self.omit_begin_baton = omit_begin_baton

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

        if "ROLLBACK" in sqls_in_batch:
            self.rollback_requests += 1
            if self.rollback_mode == "timeout":
                raise httpx.ReadTimeout("Simulated timeout during ROLLBACK", request=request)
            if self.rollback_mode == "http_500":
                return httpx.Response(500, json={"error": "Internal Server Error"})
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
        out_baton = None if (has_close or self.omit_begin_baton) else (in_baton or "mock-baton-t3b1a")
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

        return httpx.Response(200, json={"baton": out_baton, "results": results})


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
                    "market": "GLOBAL",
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


if __name__ == "__main__":
    unittest.main()
