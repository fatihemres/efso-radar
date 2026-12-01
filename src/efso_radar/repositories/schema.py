"""Database schema definitions and versioned migration engine.

Portable across local SQLite and remote Turso (libSQL). Uses standard SQL
data definition statements supported by both engines.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from functools import lru_cache
import hashlib
import json
import logging
import math
import re
import sqlite3
from typing import Any, NamedTuple, Optional
from urllib.parse import urlparse

from efso_radar.domain import EditorialDisposition, Market, VerificationStatus

logger = logging.getLogger("efso-radar.repository.schema")

CURRENT_SCHEMA_VERSION = 6
HISTORICAL_SCHEMA_V6_VERSION = 6
APPLICATION_SCHEMA_V7_VERSION = 7
FORBIDDEN_STAGING_JOURNAL_TABLE = "staging_run_journal"

EDITORIAL_ASSESSMENT_PAYLOAD_SCHEMA_VERSION = 1
CANDIDATE_METADATA_SCHEMA_VERSION = 1
DIGEST_BATCH_SNAPSHOT_SCHEMA_VERSION = 1
MAX_CANDIDATE_CLUSTER_EVIDENCE_ITEMS = 5
APPROVED_FIXED_EDITORIAL_SLOTS = frozenset({"09:30", "15:30", "21:30"})


class SchemaProfileError(Exception):
    """Base error for schema profile classification, validation, and boundary violations."""


class SchemaMigrationError(SchemaProfileError):
    """Raised when schema initialization or migration fails closed."""


class SchemaPayloadValidationError(ValueError):
    """Raised when versioned Application v7 JSON payload or slot identity fails validation."""


class SchemaProfileState(str, Enum):
    """Strict pre-mutation and post-mutation classification of an observed database schema."""

    EMPTY_UNINITIALIZED = "EMPTY_UNINITIALIZED"
    EXACT_HISTORICAL_V6 = "EXACT_HISTORICAL_V6"
    EXACT_APPLICATION_V7 = "EXACT_APPLICATION_V7"
    STAGING_CANDIDATE_JOURNAL = "STAGING_CANDIDATE_JOURNAL"
    MIXED_OR_PARTIAL = "MIXED_OR_PARTIAL"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
    UNKNOWN_OR_DRIFTED = "UNKNOWN_OR_DRIFTED"


class MigrationStep(NamedTuple):
    version: int
    description: str
    statements: list[str]


MIGRATIONS: list[MigrationStep] = [
    MigrationStep(
        version=1,
        description="Initial core radar schema",
        statements=[
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at TEXT NOT NULL,
                description TEXT NOT NULL
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS run_locks (
                lock_key TEXT PRIMARY KEY,
                worker_id TEXT NOT NULL,
                acquired_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                heartbeat_at TEXT NOT NULL
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS processed_articles (
                article_id TEXT PRIMARY KEY,
                canonical_url TEXT,
                title TEXT NOT NULL,
                source TEXT NOT NULL,
                published_at TEXT NOT NULL,
                processed_at TEXT NOT NULL
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_processed_articles_processed_at
                ON processed_articles (processed_at);
            """,
            """
            CREATE TABLE IF NOT EXISTS stories (
                story_id TEXT PRIMARY KEY,
                headline_tr TEXT NOT NULL,
                category TEXT NOT NULL,
                first_seen_at TEXT NOT NULL,
                last_updated_at TEXT NOT NULL,
                article_ids_json TEXT NOT NULL,
                update_count INTEGER NOT NULL DEFAULT 0,
                is_active INTEGER NOT NULL DEFAULT 1
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_stories_last_updated
                ON stories (last_updated_at);
            """,
            """
            CREATE TABLE IF NOT EXISTS story_updates (
                update_id TEXT PRIMARY KEY,
                story_id TEXT NOT NULL,
                development_tr TEXT NOT NULL,
                detected_at TEXT NOT NULL,
                article_ids_json TEXT NOT NULL,
                significance_score INTEGER NOT NULL,
                FOREIGN KEY(story_id) REFERENCES stories(story_id)
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_story_updates_story_id
                ON story_updates (story_id);
            """,
            """
            CREATE TABLE IF NOT EXISTS notifications (
                notification_id TEXT PRIMARY KEY,
                story_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                channel TEXT NOT NULL,
                sent_at TEXT NOT NULL,
                status TEXT NOT NULL,
                message_text TEXT NOT NULL,
                headline_tr TEXT NOT NULL,
                score INTEGER NOT NULL,
                error_message TEXT
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_notifications_status
                ON notifications (status);
            """,
        ],
    ),
    MigrationStep(
        version=2,
        description="Enhanced story intelligence, lease tracking, and assessment records",
        statements=[
            """
            CREATE TABLE IF NOT EXISTS editorial_assessments (
                assessment_id TEXT PRIMARY KEY,
                story_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                score INTEGER NOT NULL,
                headline_tr TEXT NOT NULL,
                cover_title_tr TEXT NOT NULL,
                caption_idea_tr TEXT NOT NULL,
                why_efso_tr TEXT NOT NULL,
                suggested_format TEXT NOT NULL,
                category TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_assessments_story_id
                ON editorial_assessments (story_id);
            """,
        ],
    ),
    MigrationStep(
        version=3,
        description="Owner feedback storage for AI calibration",
        statements=[
            """
            CREATE TABLE IF NOT EXISTS owner_feedback (
                feedback_id TEXT PRIMARY KEY,
                story_id TEXT,
                article_id TEXT,
                rating TEXT NOT NULL,
                notes TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_owner_feedback_rating
                ON owner_feedback (rating);
            """,
        ],
    ),
    MigrationStep(
        version=4,
        description="Candidate backlog persistence to prevent premature loss of deprioritized stories",
        statements=[
            """
            CREATE TABLE IF NOT EXISTS candidate_backlog (
                article_id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                canonical_url TEXT,
                title TEXT NOT NULL,
                source TEXT NOT NULL,
                market TEXT NOT NULL,
                category_hint TEXT,
                snippet TEXT NOT NULL,
                image_url TEXT,
                published_at TEXT NOT NULL,
                discovered_at TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'QUEUED',
                priority_score REAL NOT NULL DEFAULT 0.0
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_candidate_backlog_status
                ON candidate_backlog (status, discovered_at);
            """,
        ],
    ),
    MigrationStep(
        version=5,
        description="Persistent AI token usage ledger and batch cache for cost protection",
        statements=[
            """
            CREATE TABLE IF NOT EXISTS ai_usage_ledger (
                usage_id TEXT PRIMARY KEY,
                run_mode TEXT NOT NULL,
                model_name TEXT NOT NULL,
                batch_hash TEXT NOT NULL,
                candidate_count INTEGER NOT NULL,
                input_tokens INTEGER NOT NULL,
                output_tokens INTEGER NOT NULL,
                estimated_cost_usd REAL NOT NULL,
                response_json TEXT,
                created_at TEXT NOT NULL
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_ai_usage_ledger_created_at
                ON ai_usage_ledger (created_at);
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_ai_usage_ledger_batch_hash
                ON ai_usage_ledger (batch_hash, model_name);
            """,
        ],
    ),
    MigrationStep(
        version=6,
        description="Persistent state contracts: outbox, recovery, budget, admin reports, and run history",
        statements=[
            """
            CREATE TABLE IF NOT EXISTS telegram_delivery_records (
                delivery_id TEXT PRIMARY KEY,
                message_key TEXT NOT NULL,
                recipient_role TEXT NOT NULL,
                recipient_chat_id TEXT NOT NULL,
                category TEXT NOT NULL,
                status TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 3,
                error_message TEXT,
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                sent_at TEXT,
                CONSTRAINT uq_recipient_message UNIQUE (recipient_chat_id, message_key)
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_telegram_delivery_records_status
                ON telegram_delivery_records (status, updated_at);
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_telegram_delivery_records_role
                ON telegram_delivery_records (recipient_role, created_at);
            """,
            """
            CREATE TABLE IF NOT EXISTS durable_recovery_state (
                state_key TEXT PRIMARY KEY,
                stage TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                batch_id TEXT,
                last_processed_id TEXT,
                state_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_durable_recovery_stage
                ON durable_recovery_state (stage, updated_at);
            """,
            """
            CREATE TABLE IF NOT EXISTS admin_operational_reports (
                report_date TEXT PRIMARY KEY,
                dispatched_at TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                status TEXT NOT NULL,
                recipient_chat_id TEXT NOT NULL,
                summary_json TEXT NOT NULL
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS experiment_budget_history (
                record_id TEXT PRIMARY KEY,
                period_month TEXT NOT NULL,
                run_id TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                calls_count INTEGER NOT NULL DEFAULT 0,
                prompt_tokens INTEGER NOT NULL DEFAULT 0,
                completion_tokens INTEGER NOT NULL DEFAULT 0,
                total_tokens INTEGER NOT NULL DEFAULT 0,
                estimated_cost_usd REAL NOT NULL DEFAULT 0.0
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_budget_history_period
                ON experiment_budget_history (period_month, timestamp);
            """,
            """
            CREATE TABLE IF NOT EXISTS scheduled_execution_history (
                run_id TEXT PRIMARY KEY,
                run_type TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                status TEXT NOT NULL,
                articles_collected INTEGER NOT NULL DEFAULT 0,
                candidates_evaluated INTEGER NOT NULL DEFAULT 0,
                notifications_dispatched INTEGER NOT NULL DEFAULT 0,
                error_message TEXT
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_scheduled_execution_started
                ON scheduled_execution_history (started_at);
            """,
        ],
    ),
]


def get_column_migrations() -> list[tuple[str, str, str]]:
    """Return required (table, column, col_type) migrations for existing schemas."""
    return [
        ("notifications", "update_id", "TEXT"),
        ("notifications", "delivered_at", "TEXT"),
        ("notifications", "lease_worker_id", "TEXT"),
        ("notifications", "lease_expires_at", "TEXT"),
    ]



def get_schema_v6_init_statements() -> list[str]:
    """Return the exact consolidated historical Schema v6 DDL statements (15 tables, 129 columns, 15 indexes)."""
    stmts: list[str] = [
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL,
            description TEXT NOT NULL
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS run_locks (
            lock_key TEXT PRIMARY KEY,
            worker_id TEXT NOT NULL,
            acquired_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            heartbeat_at TEXT NOT NULL
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS processed_articles (
            article_id TEXT PRIMARY KEY,
            canonical_url TEXT,
            title TEXT NOT NULL,
            source TEXT NOT NULL,
            published_at TEXT NOT NULL,
            processed_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_processed_articles_processed_at
            ON processed_articles (processed_at);
        """,
        """
        CREATE TABLE IF NOT EXISTS stories (
            story_id TEXT PRIMARY KEY,
            headline_tr TEXT NOT NULL,
            category TEXT NOT NULL,
            first_seen_at TEXT NOT NULL,
            last_updated_at TEXT NOT NULL,
            article_ids_json TEXT NOT NULL,
            update_count INTEGER NOT NULL DEFAULT 0,
            is_active INTEGER NOT NULL DEFAULT 1
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_stories_last_updated
            ON stories (last_updated_at);
        """,
        """
        CREATE TABLE IF NOT EXISTS story_updates (
            update_id TEXT PRIMARY KEY,
            story_id TEXT NOT NULL,
            development_tr TEXT NOT NULL,
            detected_at TEXT NOT NULL,
            article_ids_json TEXT NOT NULL,
            significance_score INTEGER NOT NULL,
            FOREIGN KEY(story_id) REFERENCES stories(story_id)
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_story_updates_story_id
            ON story_updates (story_id);
        """,
        """
        CREATE TABLE IF NOT EXISTS editorial_assessments (
            assessment_id TEXT PRIMARY KEY,
            story_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            score INTEGER NOT NULL,
            headline_tr TEXT NOT NULL,
            cover_title_tr TEXT NOT NULL,
            caption_idea_tr TEXT NOT NULL,
            why_efso_tr TEXT NOT NULL,
            suggested_format TEXT NOT NULL,
            category TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_assessments_story_id
            ON editorial_assessments (story_id);
        """,
        """
        CREATE TABLE IF NOT EXISTS notifications (
            notification_id TEXT PRIMARY KEY,
            story_id TEXT NOT NULL,
            update_id TEXT,
            kind TEXT NOT NULL,
            channel TEXT NOT NULL,
            sent_at TEXT NOT NULL,
            delivered_at TEXT,
            status TEXT NOT NULL,
            message_text TEXT NOT NULL,
            headline_tr TEXT NOT NULL,
            score INTEGER NOT NULL,
            lease_worker_id TEXT,
            lease_expires_at TEXT,
            error_message TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_notifications_status
            ON notifications (status);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_notifications_story_id
            ON notifications (story_id);
        """,
        """
        CREATE TABLE IF NOT EXISTS owner_feedback (
            feedback_id TEXT PRIMARY KEY,
            story_id TEXT,
            article_id TEXT,
            rating TEXT NOT NULL,
            notes TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_owner_feedback_rating
            ON owner_feedback (rating);
        """,
        """
        CREATE TABLE IF NOT EXISTS candidate_backlog (
            article_id TEXT PRIMARY KEY,
            url TEXT NOT NULL,
            canonical_url TEXT,
            title TEXT NOT NULL,
            source TEXT NOT NULL,
            market TEXT NOT NULL,
            category_hint TEXT,
            snippet TEXT NOT NULL,
            image_url TEXT,
            published_at TEXT NOT NULL,
            discovered_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'QUEUED',
            priority_score REAL NOT NULL DEFAULT 0.0
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_candidate_backlog_status
            ON candidate_backlog (status, discovered_at);
        """,
        """
        CREATE TABLE IF NOT EXISTS ai_usage_ledger (
            usage_id TEXT PRIMARY KEY,
            run_mode TEXT NOT NULL,
            model_name TEXT NOT NULL,
            batch_hash TEXT NOT NULL,
            candidate_count INTEGER NOT NULL,
            input_tokens INTEGER NOT NULL,
            output_tokens INTEGER NOT NULL,
            estimated_cost_usd REAL NOT NULL,
            response_json TEXT,
            created_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_ai_usage_ledger_created_at
            ON ai_usage_ledger (created_at);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_ai_usage_ledger_batch_hash
            ON ai_usage_ledger (batch_hash, model_name);
        """,
        """
        CREATE TABLE IF NOT EXISTS telegram_delivery_records (
            delivery_id TEXT PRIMARY KEY,
            message_key TEXT NOT NULL,
            recipient_role TEXT NOT NULL,
            recipient_chat_id TEXT NOT NULL,
            category TEXT NOT NULL,
            status TEXT NOT NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 3,
            error_message TEXT,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            sent_at TEXT,
            CONSTRAINT uq_recipient_message UNIQUE (recipient_chat_id, message_key)
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_telegram_delivery_records_status
            ON telegram_delivery_records (status, updated_at);
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_telegram_delivery_records_role
            ON telegram_delivery_records (recipient_role, created_at);
        """,
        """
        CREATE TABLE IF NOT EXISTS durable_recovery_state (
            state_key TEXT PRIMARY KEY,
            stage TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            batch_id TEXT,
            last_processed_id TEXT,
            state_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_durable_recovery_stage
            ON durable_recovery_state (stage, updated_at);
        """,
        """
        CREATE TABLE IF NOT EXISTS admin_operational_reports (
            report_date TEXT PRIMARY KEY,
            dispatched_at TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            status TEXT NOT NULL,
            recipient_chat_id TEXT NOT NULL,
            summary_json TEXT NOT NULL
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS experiment_budget_history (
            record_id TEXT PRIMARY KEY,
            period_month TEXT NOT NULL,
            run_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            calls_count INTEGER NOT NULL DEFAULT 0,
            prompt_tokens INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            estimated_cost_usd REAL NOT NULL DEFAULT 0.0
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_budget_history_period
            ON experiment_budget_history (period_month, timestamp);
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduled_execution_history (
            run_id TEXT PRIMARY KEY,
            run_type TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            status TEXT NOT NULL,
            articles_collected INTEGER NOT NULL DEFAULT 0,
            candidates_evaluated INTEGER NOT NULL DEFAULT 0,
            notifications_dispatched INTEGER NOT NULL DEFAULT 0,
            error_message TEXT
        );
        """,
        """
        CREATE INDEX IF NOT EXISTS idx_scheduled_execution_started
            ON scheduled_execution_history (started_at);
        """,
    ]
    return stmts


def get_all_init_statements() -> list[str]:
    """Return all DDL statements required to initialize a fresh default (Schema v6) database."""
    return list(get_schema_v6_init_statements())


def _build_digest_batches_table_ddl(*, if_not_exists: bool = True) -> str:
    """Return canonical Application Schema v7 DDL for digest_batches."""
    exists_clause = "IF NOT EXISTS " if if_not_exists else ""
    return f"""
        CREATE TABLE {exists_clause}digest_batches (
            batch_id TEXT PRIMARY KEY NOT NULL CHECK (length(trim(batch_id)) > 0),
            window_id TEXT UNIQUE,
            slot_istanbul_date TEXT NOT NULL CHECK (
                length(trim(slot_istanbul_date)) = 10
                AND slot_istanbul_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
            ),
            mode TEXT NOT NULL CHECK (mode IN ('FIXED_SLOT', 'LEGACY_HYBRID')),
            recipient_role TEXT NOT NULL CHECK (recipient_role = 'PRIMARY_EDITOR'),
            recipient_chat_id TEXT,
            outbox_message_key TEXT NOT NULL CHECK (length(trim(outbox_message_key)) > 0),
            member_notification_ids_json TEXT NOT NULL CHECK (length(trim(member_notification_ids_json)) > 0),
            snapshot_json TEXT NOT NULL CHECK (length(trim(snapshot_json)) > 0),
            status TEXT NOT NULL CHECK (status IN (
                'PREPARED', 'DISPATCHING', 'SENT',
                'FAILED_PRE_DISPATCH', 'FAILED_DELIVERY',
                'DELIVERY_UNCERTAIN', 'EXPIRED_PRE_DISPATCH'
            )),
            worker_id TEXT,
            lease_expires_at TEXT,
            created_at TEXT NOT NULL CHECK (length(trim(created_at)) > 0),
            updated_at TEXT NOT NULL CHECK (length(trim(updated_at)) > 0),
            dispatched_at TEXT,
            error_message TEXT,
            CHECK (
                (mode = 'FIXED_SLOT' AND window_id IS NOT NULL AND length(trim(window_id)) > 0)
                OR (mode = 'LEGACY_HYBRID' AND window_id IS NULL)
            )
        );
        """


APPLICATION_V7_ONLY_TABLES: frozenset[str] = frozenset({"digest_batches"})

_V6_TO_V7_COLUMN_MIGRATIONS: tuple[tuple[str, str, str], ...] = (
    ("candidate_backlog", "metadata_json", "TEXT"),
    ("editorial_assessments", "notification_id", "TEXT"),
    ("editorial_assessments", "update_id", "TEXT"),
    ("editorial_assessments", "payload_json", "TEXT"),
    ("notifications", "digest_batch_id", "TEXT"),
    ("scheduled_execution_history", "window_id", "TEXT"),
)

APPLICATION_V7_ONLY_COLUMNS: dict[str, frozenset[str]] = {
    "candidate_backlog": frozenset({"metadata_json"}),
    "editorial_assessments": frozenset({"notification_id", "update_id", "payload_json"}),
    "notifications": frozenset({"digest_batch_id"}),
    "scheduled_execution_history": frozenset({"window_id"}),
}

APPLICATION_V7_ONLY_INDEXES: frozenset[str] = frozenset({
    "idx_digest_batches_status_date",
    "idx_digest_batches_outbox_key",
    "uq_assessments_notification_id",
    "idx_notifications_digest_batch_id",
    "idx_scheduled_execution_window_id",
})


def get_v6_to_v7_table_statements(*, if_not_exists: bool = False) -> list[str]:
    """Return additive table creation DDL statements for historical v6 -> Application v7 upgrade."""
    return [_build_digest_batches_table_ddl(if_not_exists=if_not_exists)]


def get_v6_to_v7_column_migrations() -> list[tuple[str, str, str]]:
    """Return exact additive nullable (table, column, col_type) migrations for v6 -> Application v7."""
    return list(_V6_TO_V7_COLUMN_MIGRATIONS)


def get_v6_to_v7_index_statements(*, if_not_exists: bool = False) -> list[str]:
    """Return Application v7 explicit index creation statements (must execute AFTER column additions)."""
    exists_clause = "IF NOT EXISTS " if if_not_exists else ""
    return [
        f"""
        CREATE INDEX {exists_clause}idx_digest_batches_status_date
            ON digest_batches (status, slot_istanbul_date);
        """,
        f"""
        CREATE INDEX {exists_clause}idx_digest_batches_outbox_key
            ON digest_batches (outbox_message_key);
        """,
        f"""
        CREATE UNIQUE INDEX {exists_clause}uq_assessments_notification_id
            ON editorial_assessments (notification_id);
        """,
        f"""
        CREATE INDEX {exists_clause}idx_notifications_digest_batch_id
            ON notifications (digest_batch_id);
        """,
        f"""
        CREATE INDEX {exists_clause}idx_scheduled_execution_window_id
            ON scheduled_execution_history (window_id);
        """,
    ]


def get_application_v7_upgrade_statements(*, if_not_exists: bool = False) -> list[str]:
    """Return strictly ordered v6 -> Application v7 DDL statements (table -> columns -> dependent indexes)."""
    stmts: list[str] = []
    stmts.extend(get_v6_to_v7_table_statements(if_not_exists=if_not_exists))
    for table, col, col_type in get_v6_to_v7_column_migrations():
        stmts.append(f"ALTER TABLE {table} ADD COLUMN {col} {col_type};")
    stmts.extend(get_v6_to_v7_index_statements(if_not_exists=if_not_exists))
    return stmts


def _patch_v6_table_ddl_for_v7(sql: str, table_name: str, columns: list[tuple[str, str]], *, strict: bool) -> str:
    """Append additive nullable columns to the end of a v6 CREATE TABLE statement preserving ordinal parity."""
    updated = sql
    if strict:
        updated = updated.replace("CREATE TABLE IF NOT EXISTS ", "CREATE TABLE ", 1)
    closing_idx = updated.rfind(");")
    if closing_idx < 0:
        raise SchemaMigrationError(f"Malformed base table DDL for {table_name}: missing closing ');'.")
    additions = "".join(f",\n            {col} {col_type}" for col, col_type in columns)
    return updated[:closing_idx].rstrip() + additions + "\n        );"


def get_application_v7_init_statements(*, if_not_exists: bool = False) -> list[str]:
    """Return strictly ordered DDL statements for a fresh Application Schema v7 initialization.

    Column ordering on modified v6 tables matches ALTER TABLE ADD COLUMN placement so fresh v7
    and upgraded v6 -> v7 databases share an identical structural profile (16 tables, 151 columns,
    20 explicit indexes) without including staging_run_journal.
    """
    v7_extra_cols: dict[str, list[tuple[str, str]]] = {}
    for table, col, col_type in _V6_TO_V7_COLUMN_MIGRATIONS:
        v7_extra_cols.setdefault(table, []).append((col, col_type))

    table_stmts: list[str] = []
    v6_index_stmts: list[str] = []

    for stmt in get_schema_v6_init_statements():
        upper_stmt = stmt.strip().upper()
        if upper_stmt.startswith("CREATE INDEX "):
            idx_stmt = stmt.replace("CREATE INDEX IF NOT EXISTS ", "CREATE INDEX ", 1) if not if_not_exists else stmt
            v6_index_stmts.append(idx_stmt)
            continue

        matched_table: Optional[str] = None
        for tbl_name in v7_extra_cols:
            if f"CREATE TABLE IF NOT EXISTS {tbl_name} (" in stmt or f"CREATE TABLE {tbl_name} (" in stmt:
                matched_table = tbl_name
                break
        if matched_table is not None:
            table_stmts.append(
                _patch_v6_table_ddl_for_v7(
                    stmt,
                    matched_table,
                    v7_extra_cols[matched_table],
                    strict=not if_not_exists,
                )
            )
        else:
            tbl_stmt = stmt.replace("CREATE TABLE IF NOT EXISTS ", "CREATE TABLE ", 1) if not if_not_exists else stmt
            table_stmts.append(tbl_stmt)

    table_stmts.extend(get_v6_to_v7_table_statements(if_not_exists=if_not_exists))
    all_indexes = v6_index_stmts + get_v6_to_v7_index_statements(if_not_exists=if_not_exists)
    return table_stmts + all_indexes


def _tokenize_sql_preserving_literals(sql: str) -> list[str]:
    """Tokenize SQL DDL preserving single-quoted string literals verbatim (case & content)."""
    tokens: list[str] = []
    n = len(sql)
    i = 0
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        # Line comment --
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        # Block comment /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            end = sql.find("*/", i + 2)
            i = n if end == -1 else end + 2
            continue
        # Single-quoted string literal: preserve verbatim including exact case
        if ch == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    j += 1
                    break
                j += 1
            tokens.append(sql[i:j])
            i = j
            continue
        # Quoted identifiers: "...", [...], `...`
        if ch in ('"', "`", "["):
            close_ch = "]" if ch == "[" else ch
            j = i + 1
            ident_parts: list[str] = []
            while j < n:
                if sql[j] == close_ch:
                    if ch != "[" and j + 1 < n and sql[j + 1] == close_ch:
                        ident_parts.append(close_ch)
                        j += 2
                        continue
                    j += 1
                    break
                ident_parts.append(sql[j])
                j += 1
            ident = "".join(ident_parts)
            if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
                tokens.append(ident.lower())
            else:
                tokens.append(f'"{ident.lower()}"')
            i = j
            continue
        # Two-char operators
        if i + 1 < n and sql[i : i + 2] in ("!=", "<>", "<=", ">=", "||"):
            tokens.append(sql[i : i + 2])
            i += 2
            continue
        # Single-char punctuation
        if ch in ("(", ")", ",", ";", "=", "<", ">"):
            tokens.append(ch)
            i += 1
            continue
        # Unquoted keyword / identifier / numeric literal
        j = i
        while j < n and not sql[j].isspace() and sql[j] not in ("(", ")", ",", ";", "=", "<", ">", "'", '"', "`", "["):
            if sql[j] == "-" and j + 1 < n and sql[j + 1] == "-":
                break
            if sql[j] == "/" and j + 1 < n and sql[j + 1] == "*":
                break
            if sql[j] in ("!", "|") and j + 1 < n and sql[j + 1] in ("=", "|"):
                break
            j += 1
        tokens.append(sql[i:j].lower())
        i = j

    while tokens and tokens[-1] == ";":
        tokens.pop()
    if len(tokens) >= 5 and tokens[:5] == ["create", "table", "if", "not", "exists"]:
        tokens = ["create", "table"] + tokens[5:]
    elif len(tokens) >= 5 and tokens[:5] == ["create", "index", "if", "not", "exists"]:
        tokens = ["create", "index"] + tokens[5:]
    elif len(tokens) >= 6 and tokens[:6] == ["create", "unique", "index", "if", "not", "exists"]:
        tokens = ["create", "unique", "index"] + tokens[6:]
    return tokens


def _normalize_sql_ddl_preserving_literals(sql: str) -> str:
    """Normalize SQL DDL structure/keywords while keeping string literals strictly case-sensitive."""
    return " ".join(_tokenize_sql_preserving_literals(sql))


def _normalize_col_tuple(row: dict[str, Any] | sqlite3.Row) -> tuple[int, str, str, int, Optional[str], int, int]:
    """Normalize a PRAGMA table_xinfo row into an ordered comparable tuple."""
    cid = int(row["cid"])
    name = str(row["name"])
    col_type = str(row["type"] or "").strip().upper()
    notnull = int(row["notnull"])
    raw_dflt = row["dflt_value"]
    dflt = str(raw_dflt).strip() if raw_dflt is not None else None
    pk = int(row["pk"])
    hidden = int(row["hidden"]) if "hidden" in row.keys() else 0  # type: ignore[union-attr]
    return (cid, name, col_type, notnull, dflt, pk, hidden)


@dataclass(frozen=True)
class _CanonicalTableSpec:
    columns: tuple[tuple[int, str, str, int, Optional[str], int, int], ...]
    foreign_keys: tuple[tuple[str, str, str, str, str, str], ...]
    unique_index_specs: frozenset[tuple[int, tuple[tuple[str, int, str], ...]]]
    normalized_ddl: str


@dataclass(frozen=True)
class _CanonicalSchemaProfile:
    version: int
    expected_table_count: int
    expected_column_count: int
    expected_explicit_index_count: int
    tables: dict[str, _CanonicalTableSpec]
    explicit_indexes: dict[str, tuple[str, int, int, tuple[tuple[str, int, str], ...], str]]
    canonical_histories: frozenset[tuple[int, ...]]
    normalized_digest_batches_ddl: Optional[str] = None


@dataclass(frozen=True)
class SchemaInspectionResult:
    """Structured result of non-mutating or in-transaction schema classification."""

    state: SchemaProfileState
    observed_schema_version: Optional[int]
    migration_versions: tuple[int, ...]
    tables_count: int
    columns_count: int
    explicit_indexes_count: int
    reasons: tuple[str, ...]
    has_forbidden_staging_journal: bool = False


def _extract_profile_from_ddl(
    statements: list[str],
    *,
    version: int,
    canonical_histories: frozenset[tuple[int, ...]],
    require_digest_batches_checks: bool,
) -> _CanonicalSchemaProfile:
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.row_factory = sqlite3.Row
        for stmt in statements:
            conn.execute(stmt)

        master_rows = conn.execute(
            "SELECT type, name, tbl_name, sql FROM main.sqlite_master ORDER BY type, name, tbl_name"
        ).fetchall()

        table_sqls: dict[str, str] = {}
        explicit_idx_meta: dict[str, tuple[str, str]] = {}
        for row in master_rows:
            obj_type = str(row["type"])
            obj_name = str(row["name"])
            if obj_name.startswith("sqlite_"):
                continue
            if obj_type == "table":
                table_sqls[obj_name] = str(row["sql"] or "")
            elif obj_type == "index" and row["sql"] is not None:
                explicit_idx_meta[obj_name] = (
                    str(row["tbl_name"]),
                    _normalize_sql_ddl_preserving_literals(str(row["sql"])),
                )

        tables: dict[str, _CanonicalTableSpec] = {}
        explicit_indexes: dict[str, tuple[str, int, int, tuple[tuple[str, int, str], ...], str]] = {}
        total_cols = 0

        for tbl in sorted(table_sqls):
            col_rows = conn.execute(f"PRAGMA main.table_xinfo({tbl})").fetchall()
            cols = tuple(_normalize_col_tuple(r) for r in col_rows)
            if any(c[6] != 0 for c in cols):
                raise RuntimeError(f"Canonical schema table {tbl} contains unexpected hidden columns.")
            total_cols += len(cols)

            fk_rows = conn.execute(f"PRAGMA main.foreign_key_list({tbl})").fetchall()
            fks = tuple(
                sorted(
                    (
                        str(r["table"]),
                        str(r["from"]),
                        str(r["to"]),
                        str(r["on_update"]),
                        str(r["on_delete"]),
                        str(r["match"]),
                    )
                    for r in fk_rows
                )
            )

            idx_rows = conn.execute(f"PRAGMA main.index_list({tbl})").fetchall()
            unique_specs: set[tuple[int, tuple[tuple[str, int, str], ...]]] = set()
            for idx_row in idx_rows:
                idx_name = str(idx_row["name"])
                is_unique = int(idx_row["unique"])
                is_partial = int(idx_row["partial"])
                xinfo_rows = sorted(
                    conn.execute(f"PRAGMA main.index_xinfo({idx_name})").fetchall(),
                    key=lambda x: int(x["seqno"]),
                )
                key_parts = tuple(
                    (str(x["name"]), int(x["desc"]), str(x["coll"]))
                    for x in xinfo_rows
                    if int(x["key"]) == 1 and x["name"] is not None and int(x["cid"]) >= 0
                )
                if is_unique == 1:
                    unique_specs.add((is_partial, key_parts))
                if idx_name in explicit_idx_meta:
                    exp_tbl, norm_idx_ddl = explicit_idx_meta[idx_name]
                    explicit_indexes[idx_name] = (exp_tbl, is_unique, is_partial, key_parts, norm_idx_ddl)

            tables[tbl] = _CanonicalTableSpec(
                columns=cols,
                foreign_keys=fks,
                unique_index_specs=frozenset(unique_specs),
                normalized_ddl=_normalize_sql_ddl_preserving_literals(table_sqls[tbl]),
            )

        digest_batches_ddl: Optional[str] = None
        if require_digest_batches_checks:
            if "digest_batches" not in table_sqls:
                raise RuntimeError("Canonical Application v7 schema missing digest_batches.")
            digest_batches_ddl = tables["digest_batches"].normalized_ddl

        return _CanonicalSchemaProfile(
            version=version,
            expected_table_count=len(tables),
            expected_column_count=total_cols,
            expected_explicit_index_count=len(explicit_indexes),
            tables=tables,
            explicit_indexes=explicit_indexes,
            canonical_histories=canonical_histories,
            normalized_digest_batches_ddl=digest_batches_ddl,
        )


@lru_cache(maxsize=1)
def get_canonical_historical_v6_profile() -> _CanonicalSchemaProfile:
    """Return canonical Historical Schema v6 profile (15 tables, 129 columns, 15 explicit indexes)."""
    profile = _extract_profile_from_ddl(
        get_schema_v6_init_statements(),
        version=HISTORICAL_SCHEMA_V6_VERSION,
        canonical_histories=frozenset({(6,), (1, 2, 3, 4, 5, 6)}),
        require_digest_batches_checks=False,
    )
    if (
        profile.expected_table_count != 15
        or profile.expected_column_count != 129
        or profile.expected_explicit_index_count != 15
    ):
        raise RuntimeError(
            "Canonical Historical v6 profile invariant violated: "
            f"{profile.expected_table_count}/{profile.expected_column_count}/{profile.expected_explicit_index_count}."
        )
    if FORBIDDEN_STAGING_JOURNAL_TABLE in profile.tables:
        raise RuntimeError("Historical Schema v6 profile must not contain staging_run_journal.")
    return profile


@lru_cache(maxsize=1)
def get_canonical_application_v7_profile() -> _CanonicalSchemaProfile:
    """Return canonical Application Schema v7 profile (16 tables, 151 columns, 20 explicit indexes)."""
    profile = _extract_profile_from_ddl(
        get_application_v7_init_statements(if_not_exists=True),
        version=APPLICATION_SCHEMA_V7_VERSION,
        canonical_histories=frozenset({(7,), (6, 7), (1, 2, 3, 4, 5, 6, 7)}),
        require_digest_batches_checks=True,
    )
    if (
        profile.expected_table_count != 16
        or profile.expected_column_count != 151
        or profile.expected_explicit_index_count != 20
    ):
        raise RuntimeError(
            "Canonical Application v7 profile invariant violated: "
            f"{profile.expected_table_count}/{profile.expected_column_count}/{profile.expected_explicit_index_count}."
        )
    if FORBIDDEN_STAGING_JOURNAL_TABLE in profile.tables:
        raise RuntimeError("Application Schema v7 profile must not contain staging_run_journal.")
    db_spec = profile.tables["digest_batches"]
    batch_col = next((c for c in db_spec.columns if c[1] == "batch_id"), None)
    if batch_col is None or batch_col[3] != 1 or batch_col[5] != 1:
        raise RuntimeError("digest_batches.batch_id must be NOT NULL PRIMARY KEY.")
    if not any(spec[0] == 0 and tuple(p[0] for p in spec[1]) == ("window_id",) for spec in db_spec.unique_index_specs):
        raise RuntimeError("digest_batches.window_id must enforce non-partial UNIQUE index.")
    ea_spec = profile.tables["editorial_assessments"]
    if not any(spec[0] == 0 and tuple(p[0] for p in spec[1]) == ("notification_id",) for spec in ea_spec.unique_index_specs):
        raise RuntimeError("editorial_assessments.notification_id must enforce unique index linkage.")
    return profile


def _validate_profile_against_canonical(
    canonical: _CanonicalSchemaProfile,
    table_sqls: dict[str, str],
    explicit_idx_sqls: dict[str, tuple[str, str]],
    table_xinfo_map: dict[str, list[dict[str, Any]]],
    index_list_map: dict[str, list[dict[str, Any]]],
    index_xinfo_map: dict[str, list[dict[str, Any]]],
    fk_list_map: dict[str, list[dict[str, Any]]],
) -> tuple[bool, int, int, list[str]]:
    """Compare observed schema metadata strictly against canonical structure and literal-preserving DDL."""
    reasons: list[str] = []
    observed_tables = set(table_sqls.keys())
    expected_tables = set(canonical.tables.keys())

    missing_tables = sorted(expected_tables - observed_tables)
    extra_tables = sorted(observed_tables - expected_tables)
    if missing_tables:
        reasons.append(f"Missing expected tables: {', '.join(missing_tables)}")
    if extra_tables:
        reasons.append(f"Unexpected tables present: {', '.join(extra_tables)}")

    total_cols = 0
    observed_explicit_indexes: dict[str, tuple[str, int, int, tuple[tuple[str, int, str], ...], str]] = {}

    for tbl in sorted(observed_tables):
        raw_cols = table_xinfo_map.get(tbl)
        if raw_cols is None:
            reasons.append(f"Missing PRAGMA table_xinfo metadata for {tbl}")
            continue
        norm_cols = tuple(_normalize_col_tuple(r) for r in raw_cols)
        total_cols += len(norm_cols)
        if any(c[6] != 0 for c in norm_cols):
            reasons.append(f"Table {tbl} contains unexpected hidden/generated column")

        if tbl in canonical.tables:
            exp_spec = canonical.tables[tbl]
            if norm_cols != exp_spec.columns:
                reasons.append(f"Column definition mismatch on {tbl}")

            obs_norm_ddl = _normalize_sql_ddl_preserving_literals(table_sqls[tbl])
            if obs_norm_ddl != exp_spec.normalized_ddl:
                reasons.append(f"Table DDL/constraint mismatch on {tbl}")

            if tbl not in fk_list_map:
                reasons.append(f"Missing PRAGMA foreign_key_list metadata for {tbl}")
            else:
                raw_fks = fk_list_map[tbl]
                obs_fks = tuple(
                    sorted(
                        (
                            str(r["table"]),
                            str(r["from"]),
                            str(r["to"]),
                            str(r["on_update"]),
                            str(r["on_delete"]),
                            str(r["match"]),
                        )
                        for r in raw_fks
                    )
                )
                if obs_fks != exp_spec.foreign_keys:
                    reasons.append(f"Foreign key mismatch on {tbl}")

            raw_idxs = index_list_map.get(tbl)
            if raw_idxs is None:
                reasons.append(f"Missing PRAGMA index_list metadata for {tbl}")
                continue
            obs_unique_specs: list[tuple[int, tuple[tuple[str, int, str], ...]]] = []
            for idx_row in raw_idxs:
                idx_name = str(idx_row["name"])
                is_unique = int(idx_row["unique"])
                is_partial = int(idx_row["partial"])
                xrows = index_xinfo_map.get(idx_name)
                if xrows is None:
                    reasons.append(f"Missing PRAGMA index_xinfo metadata for index {idx_name}")
                    continue
                xrows_sorted = sorted(xrows, key=lambda x: int(x["seqno"]))
                key_parts = tuple(
                    (str(x["name"]), int(x["desc"]), str(x["coll"]))
                    for x in xrows_sorted
                    if int(x["key"]) == 1 and x["name"] is not None and int(x["cid"]) >= 0
                )
                if is_unique == 1:
                    obs_unique_specs.append((is_partial, key_parts))
                if idx_name in explicit_idx_sqls:
                    raw_idx_tbl, raw_idx_sql = explicit_idx_sqls[idx_name]
                    observed_explicit_indexes[idx_name] = (
                        raw_idx_tbl,
                        is_unique,
                        is_partial,
                        key_parts,
                        _normalize_sql_ddl_preserving_literals(raw_idx_sql),
                    )

            if len(obs_unique_specs) != len(set(obs_unique_specs)) or frozenset(obs_unique_specs) != exp_spec.unique_index_specs:
                reasons.append(f"UNIQUE index semantics mismatch on {tbl}")

    missing_idxs = sorted(set(canonical.explicit_indexes.keys()) - set(observed_explicit_indexes.keys()))
    extra_idxs = sorted(set(observed_explicit_indexes.keys()) - set(canonical.explicit_indexes.keys()))
    if missing_idxs:
        reasons.append(f"Missing explicit indexes: {', '.join(missing_idxs)}")
    if extra_idxs:
        reasons.append(f"Unexpected explicit indexes: {', '.join(extra_idxs)}")

    for idx_name, exp_idx_spec in canonical.explicit_indexes.items():
        if idx_name in observed_explicit_indexes and observed_explicit_indexes[idx_name] != exp_idx_spec:
            reasons.append(f"Index definition/collation mismatch on {idx_name}")

    return (len(reasons) == 0, total_cols, len(explicit_idx_sqls), reasons)


def classify_observed_schema(
    master_rows: list[dict[str, Any]],
    table_xinfo_map: dict[str, list[dict[str, Any]]],
    index_list_map: dict[str, list[dict[str, Any]]],
    index_xinfo_map: dict[str, list[dict[str, Any]]],
    fk_list_map: dict[str, list[dict[str, Any]]],
    migration_rows: Optional[list[dict[str, Any]]],
    *,
    temp_master_rows: Optional[list[dict[str, Any]]] = None,
) -> SchemaInspectionResult:
    """Classify an observed schema snapshot strictly into an explicit SchemaProfileState."""
    v6_profile = get_canonical_historical_v6_profile()
    v7_profile = get_canonical_application_v7_profile()

    table_sqls: dict[str, str] = {}
    explicit_idx_sqls: dict[str, tuple[str, str]] = {}
    unexpected_objects: list[str] = []

    for row in master_rows:
        obj_type = str(row.get("type") or "").strip().lower()
        obj_name = str(row.get("name") or "")
        tbl_name = str(row.get("tbl_name") or "")
        if obj_name.startswith("sqlite_"):
            continue
        if obj_type == "table":
            table_sqls[obj_name] = str(row.get("sql") or "")
        elif obj_type == "index":
            if row.get("sql") is not None:
                explicit_idx_sqls[obj_name] = (tbl_name, str(row.get("sql") or ""))
        else:
            unexpected_objects.append(f"{obj_type}:{obj_name}")

    # Check TEMP schema poisoning / shadowing
    for trow in temp_master_rows or ():
        ttype = str(trow.get("type") or "").strip().lower()
        tname = str(trow.get("name") or "")
        if ttype == "trigger":
            unexpected_objects.append(f"temp.trigger:{tname}")
        elif tname.lower() in {n.lower() for n in v7_profile.tables} or tname.lower() == FORBIDDEN_STAGING_JOURNAL_TABLE:
            unexpected_objects.append(f"temp.{ttype}:{tname}")
        elif tname.lower() in {n.lower() for n in v7_profile.explicit_indexes}:
            unexpected_objects.append(f"temp.{ttype}:{tname}")

    has_forbidden_journal = FORBIDDEN_STAGING_JOURNAL_TABLE in {k.lower() for k in table_sqls}
    total_cols_observed = sum(len(table_xinfo_map.get(t, [])) for t in table_sqls)

    if unexpected_objects:
        return SchemaInspectionResult(
            state=SchemaProfileState.UNKNOWN_OR_DRIFTED,
            observed_schema_version=None,
            migration_versions=(),
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=(f"Unexpected database objects detected: {', '.join(sorted(unexpected_objects))}",),
            has_forbidden_staging_journal=has_forbidden_journal,
        )

    if has_forbidden_journal:
        return SchemaInspectionResult(
            state=SchemaProfileState.STAGING_CANDIDATE_JOURNAL,
            observed_schema_version=None,
            migration_versions=(),
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=("Historical staging_run_journal table detected; incompatible with application v6/v7 profiles.",),
            has_forbidden_staging_journal=True,
        )

    if not table_sqls and not explicit_idx_sqls:
        return SchemaInspectionResult(
            state=SchemaProfileState.EMPTY_UNINITIALIZED,
            observed_schema_version=None,
            migration_versions=(),
            tables_count=0,
            columns_count=0,
            explicit_indexes_count=0,
            reasons=(),
        )

    if "schema_migrations" not in table_sqls:
        return SchemaInspectionResult(
            state=SchemaProfileState.MIXED_OR_PARTIAL,
            observed_schema_version=None,
            migration_versions=(),
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=("Database contains tables without schema_migrations table.",),
        )

    parsed_versions: list[int] = []
    if not migration_rows:
        return SchemaInspectionResult(
            state=SchemaProfileState.MIXED_OR_PARTIAL,
            observed_schema_version=None,
            migration_versions=(),
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=("schema_migrations contains no recorded versions.",),
        )

    for mrow in migration_rows:
        ver = mrow.get("version")
        applied_at = mrow.get("applied_at")
        desc = mrow.get("description")
        if (
            type(ver) is not int
            or not isinstance(applied_at, str)
            or not applied_at.strip()
            or not isinstance(desc, str)
            or not desc.strip()
        ):
            return SchemaInspectionResult(
                state=SchemaProfileState.UNKNOWN_OR_DRIFTED,
                observed_schema_version=None,
                migration_versions=(),
                tables_count=len(table_sqls),
                columns_count=total_cols_observed,
                explicit_indexes_count=len(explicit_idx_sqls),
                reasons=("Malformed schema_migrations row detected.",),
            )
        parsed_versions.append(ver)

    versions_tuple = tuple(sorted(parsed_versions))
    if len(set(parsed_versions)) != len(parsed_versions) or any(v < 1 for v in parsed_versions):
        return SchemaInspectionResult(
            state=SchemaProfileState.UNKNOWN_OR_DRIFTED,
            observed_schema_version=max(parsed_versions),
            migration_versions=versions_tuple,
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=(f"Invalid schema_migrations version sequence: {versions_tuple}",),
        )

    observed_ver = max(parsed_versions)
    lower_tables = {t.lower() for t in table_sqls}
    lower_indexes = {idx.lower() for idx in explicit_idx_sqls}
    xinfo_by_lower_tbl = {t.lower(): rows for t, rows in table_xinfo_map.items()}
    has_v7_markers = (
        any(t.lower() in lower_tables for t in APPLICATION_V7_ONLY_TABLES)
        or any(
            any(str(c.get("name") or "").lower() in {cc.lower() for cc in cols} for c in xinfo_by_lower_tbl.get(tbl.lower(), []))
            for tbl, cols in APPLICATION_V7_ONLY_COLUMNS.items()
        )
        or any(idx.lower() in lower_indexes for idx in APPLICATION_V7_ONLY_INDEXES)
    )

    if observed_ver < HISTORICAL_SCHEMA_V6_VERSION or observed_ver > APPLICATION_SCHEMA_V7_VERSION:
        return SchemaInspectionResult(
            state=SchemaProfileState.UNSUPPORTED_VERSION,
            observed_schema_version=observed_ver,
            migration_versions=versions_tuple,
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=(f"Unsupported schema_migrations version {observed_ver} (expected 6 or 7).",),
        )

    if observed_ver == HISTORICAL_SCHEMA_V6_VERSION:
        if has_v7_markers:
            return SchemaInspectionResult(
                state=SchemaProfileState.MIXED_OR_PARTIAL,
                observed_schema_version=observed_ver,
                migration_versions=versions_tuple,
                tables_count=len(table_sqls),
                columns_count=total_cols_observed,
                explicit_indexes_count=len(explicit_idx_sqls),
                reasons=("Database reports schema version 6 but contains Application v7 objects.",),
            )
        if tuple(parsed_versions) not in v6_profile.canonical_histories:
            return SchemaInspectionResult(
                state=SchemaProfileState.MIXED_OR_PARTIAL,
                observed_schema_version=observed_ver,
                migration_versions=versions_tuple,
                tables_count=len(table_sqls),
                columns_count=total_cols_observed,
                explicit_indexes_count=len(explicit_idx_sqls),
                reasons=(f"Non-canonical Schema v6 migration history: {tuple(parsed_versions)}",),
            )
        ok, cols_cnt, idxs_cnt, reasons = _validate_profile_against_canonical(
            v6_profile,
            table_sqls,
            explicit_idx_sqls,
            table_xinfo_map,
            index_list_map,
            index_xinfo_map,
            fk_list_map,
        )
        return SchemaInspectionResult(
            state=SchemaProfileState.EXACT_HISTORICAL_V6 if ok else SchemaProfileState.UNKNOWN_OR_DRIFTED,
            observed_schema_version=observed_ver,
            migration_versions=tuple(parsed_versions),
            tables_count=len(table_sqls),
            columns_count=cols_cnt,
            explicit_indexes_count=idxs_cnt,
            reasons=tuple(reasons),
        )

    # observed_ver == APPLICATION_SCHEMA_V7_VERSION
    if tuple(parsed_versions) not in v7_profile.canonical_histories:
        return SchemaInspectionResult(
            state=SchemaProfileState.MIXED_OR_PARTIAL,
            observed_schema_version=observed_ver,
            migration_versions=versions_tuple,
            tables_count=len(table_sqls),
            columns_count=total_cols_observed,
            explicit_indexes_count=len(explicit_idx_sqls),
            reasons=(f"Non-canonical Application v7 migration history: {tuple(parsed_versions)}",),
        )

    ok, cols_cnt, idxs_cnt, reasons = _validate_profile_against_canonical(
        v7_profile,
        table_sqls,
        explicit_idx_sqls,
        table_xinfo_map,
        index_list_map,
        index_xinfo_map,
        fk_list_map,
    )
    if not ok:
        is_partial = any(r.startswith(("Missing expected tables", "Missing explicit indexes", "Column definition mismatch")) for r in reasons)
        return SchemaInspectionResult(
            state=SchemaProfileState.MIXED_OR_PARTIAL if is_partial else SchemaProfileState.UNKNOWN_OR_DRIFTED,
            observed_schema_version=observed_ver,
            migration_versions=tuple(parsed_versions),
            tables_count=len(table_sqls),
            columns_count=cols_cnt,
            explicit_indexes_count=idxs_cnt,
            reasons=tuple(reasons),
        )

    return SchemaInspectionResult(
        state=SchemaProfileState.EXACT_APPLICATION_V7,
        observed_schema_version=observed_ver,
        migration_versions=tuple(parsed_versions),
        tables_count=len(table_sqls),
        columns_count=cols_cnt,
        explicit_indexes_count=idxs_cnt,
        reasons=(),
    )


def verify_application_v7_structure(
    master_rows: list[dict[str, Any]],
    table_xinfo_map: dict[str, list[dict[str, Any]]],
    index_list_map: dict[str, list[dict[str, Any]]],
    index_xinfo_map: dict[str, list[dict[str, Any]]],
    fk_list_map: dict[str, list[dict[str, Any]]],
    *,
    temp_master_rows: Optional[list[dict[str, Any]]] = None,
) -> tuple[bool, int, int, int, list[str]]:
    """Validate structural Application Schema v7 contract prior to recording the final version marker."""
    v7_profile = get_canonical_application_v7_profile()
    table_sqls: dict[str, str] = {}
    explicit_idx_sqls: dict[str, tuple[str, str]] = {}
    unexpected_objects: list[str] = []

    for row in master_rows:
        obj_type = str(row.get("type") or "").strip().lower()
        obj_name = str(row.get("name") or "")
        tbl_name = str(row.get("tbl_name") or "")
        if obj_name.startswith("sqlite_"):
            continue
        if obj_type == "table":
            table_sqls[obj_name] = str(row.get("sql") or "")
        elif obj_type == "index":
            if row.get("sql") is not None:
                explicit_idx_sqls[obj_name] = (tbl_name, str(row.get("sql") or ""))
        else:
            unexpected_objects.append(f"{obj_type}:{obj_name}")

    for trow in temp_master_rows or ():
        ttype = str(trow.get("type") or "").strip().lower()
        tname = str(trow.get("name") or "")
        if ttype == "trigger" or tname.lower() in {n.lower() for n in v7_profile.tables} or tname.lower() in {
            n.lower() for n in v7_profile.explicit_indexes
        } or tname.lower() == FORBIDDEN_STAGING_JOURNAL_TABLE:
            unexpected_objects.append(f"temp.{ttype}:{tname}")

    if unexpected_objects:
        return (False, len(table_sqls), 0, len(explicit_idx_sqls), [f"Unexpected objects: {', '.join(unexpected_objects)}"])
    if FORBIDDEN_STAGING_JOURNAL_TABLE in {k.lower() for k in table_sqls}:
        return (False, len(table_sqls), 0, len(explicit_idx_sqls), ["Forbidden staging_run_journal present"])

    ok, cols_cnt, idxs_cnt, reasons = _validate_profile_against_canonical(
        v7_profile,
        table_sqls,
        explicit_idx_sqls,
        table_xinfo_map,
        index_list_map,
        index_xinfo_map,
        fk_list_map,
    )
    return (ok, len(table_sqls), cols_cnt, idxs_cnt, reasons)


def _reject_nonfinite_json_constant(token: str) -> Any:
    """Reject non-standard JSON constants such as NaN, Infinity, and -Infinity."""
    raise SchemaPayloadValidationError(f"Non-standard JSON numeric constant '{token}' is prohibited.")


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Decode JSON object pairs while rejecting duplicate keys at any nesting level."""
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise SchemaPayloadValidationError(f"Duplicate JSON key detected: {key!r}")
        obj[key] = value
    return obj


def _assert_no_nonfinite_floats(value: Any, *, field_name: str) -> None:
    """Recursively reject NaN/Infinity floats inside already-decoded dicts or lists."""
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SchemaPayloadValidationError(f"{field_name} contains non-finite float value.")
    elif isinstance(value, dict):
        for k, v in value.items():
            _assert_no_nonfinite_floats(v, field_name=f"{field_name}.{k}")
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            _assert_no_nonfinite_floats(item, field_name=f"{field_name}[{idx}]")


def _decode_json_strict(raw: Any, *, field_name: str) -> Any:
    """Strictly parse JSON rejecting duplicate keys, NaN/Infinity constants, and non-finite floats."""
    if isinstance(raw, str):
        if not raw.strip():
            raise SchemaPayloadValidationError(f"{field_name} cannot be blank.")
        try:
            parsed = json.loads(
                raw,
                object_pairs_hook=_reject_duplicate_json_keys,
                parse_constant=_reject_nonfinite_json_constant,
            )
        except SchemaPayloadValidationError:
            raise
        except Exception as exc:
            raise SchemaPayloadValidationError(f"{field_name} contains invalid JSON.") from exc
    else:
        parsed = raw
    _assert_no_nonfinite_floats(parsed, field_name=field_name)
    return parsed


def _decode_json_object(raw: Any, *, field_name: str) -> dict[str, Any]:
    """Parse a JSON string or dict into a dict fail-closed (no None/bool/list coercion)."""
    if not isinstance(raw, (str, dict)):
        raise SchemaPayloadValidationError(f"{field_name} must be a JSON object or dict.")
    parsed = _decode_json_strict(raw, field_name=field_name)
    if not isinstance(parsed, dict):
        raise SchemaPayloadValidationError(f"{field_name} must decode to a JSON object.")
    return parsed


def _validate_http_url(value: Any, *, field_name: str) -> str:
    """Require a valid http/https URL with non-empty host."""
    if not isinstance(value, str) or not value.strip():
        raise SchemaPayloadValidationError(f"{field_name} must be a nonblank HTTP(S) URL.")
    parsed = urlparse(value.strip())
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc or not parsed.hostname:
        raise SchemaPayloadValidationError(f"{field_name} is not a valid HTTP(S) URL: {value!r}")
    return value.strip()


def _validate_aware_iso_timestamp(value: Any, *, field_name: str) -> str:
    """Require a valid ISO-8601 timestamp carrying explicit timezone offset."""
    if not isinstance(value, str) or not value.strip():
        raise SchemaPayloadValidationError(f"{field_name} must be a nonblank ISO-8601 timestamp.")
    cleaned = value.strip()
    iso_candidate = f"{cleaned[:-1]}+00:00" if cleaned.endswith("Z") else cleaned
    try:
        dt = datetime.fromisoformat(iso_candidate)
    except ValueError as exc:
        raise SchemaPayloadValidationError(f"{field_name} is not a valid ISO-8601 timestamp: {value!r}") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise SchemaPayloadValidationError(f"{field_name} must include explicit timezone offset: {value!r}")
    return cleaned


def _require_nonblank_str_list(val: Any, *, field_name: str, allow_empty: bool = False) -> list[str]:
    if not isinstance(val, list):
        raise SchemaPayloadValidationError(f"{field_name} must be a list of strings.")
    if not allow_empty and len(val) == 0:
        raise SchemaPayloadValidationError(f"{field_name} cannot be empty.")
    out: list[str] = []
    for item in val:
        if not isinstance(item, str) or not item.strip():
            raise SchemaPayloadValidationError(f"{field_name} entries must be nonblank strings.")
        out.append(item.strip())
    return out


def validate_slot_istanbul_date(value: Any) -> str:
    """Validate an Istanbul calendar date YYYY-MM-DD against the actual Gregorian calendar."""
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise SchemaPayloadValidationError("slot_istanbul_date must match YYYY-MM-DD.")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise SchemaPayloadValidationError(f"slot_istanbul_date is not a valid calendar date: {value!r}") from exc
    return value


def validate_fixed_slot_window_id(value: Any) -> str:
    """Validate fixed-slot EDITORIAL_DIGEST window identity EDITORIAL_DIGEST:YYYY-MM-DDTHH:MM."""
    if not isinstance(value, str):
        raise SchemaPayloadValidationError("window_id must be a string.")
    match = re.fullmatch(r"EDITORIAL_DIGEST:(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})", value)
    if not match:
        raise SchemaPayloadValidationError("window_id must match EDITORIAL_DIGEST:YYYY-MM-DDTHH:MM.")
    validate_slot_istanbul_date(match.group(1))
    if match.group(2) not in APPROVED_FIXED_EDITORIAL_SLOTS:
        raise SchemaPayloadValidationError(
            f"window_id slot '{match.group(2)}' is not an approved fixed editorial slot."
        )
    return value


def validate_digest_batch_member_ids(raw: Any) -> list[str]:
    """Validate digest_batches.member_notification_ids_json as non-empty unique nonblank IDs."""
    parsed = _decode_json_strict(raw, field_name="member_notification_ids_json")
    ids = _require_nonblank_str_list(parsed, field_name="member_notification_ids", allow_empty=False)
    if len(set(ids)) != len(ids):
        raise SchemaPayloadValidationError("member_notification_ids cannot contain duplicates.")
    return ids


_ASSESSMENT_PAYLOAD_ALLOWED_KEYS = frozenset({
    "schema_version",
    "article_ids",
    "parent_story_id",
    "development_tr",
    "relevance_reason_tr",
    "uncertainties_tr",
    "verification_status",
    "source_urls",
    "supporting_articles",
    "is_publishable",
    "disposition",
})
_ASSESSMENT_PAYLOAD_REQUIRED_KEYS = frozenset({
    "schema_version",
    "article_ids",
    "verification_status",
    "is_publishable",
    "source_urls",
    "supporting_articles",
})
_ASSESSMENT_SUPPORTING_ARTICLE_ALLOWED_KEYS = frozenset({
    "id",
    "title",
    "url",
    "canonical_url",
    "source",
    "market",
    "published_at",
    "snippet",
})
_ALLOWED_VERIFICATION_STATUSES = frozenset(item.value for item in VerificationStatus)
_ALLOWED_DISPOSITIONS = frozenset(item.value for item in EditorialDisposition)
_ALLOWED_MARKETS = frozenset(item.value for item in Market)


def _validate_supporting_article_entry(
    entry: Any,
    *,
    allowed_keys: frozenset[str],
    allow_reliability_score: bool,
    field_prefix: str,
) -> None:
    """Validate a single bounded supporting article evidence dictionary."""
    if not isinstance(entry, dict):
        raise SchemaPayloadValidationError(f"{field_prefix} must be a dict.")
    extra = set(entry.keys()) - allowed_keys
    if extra:
        raise SchemaPayloadValidationError(f"Unexpected keys in {field_prefix}: {sorted(extra)}")
    for req_k in ("id", "title", "source"):
        if not isinstance(entry.get(req_k), str) or not str(entry.get(req_k)).strip():
            raise SchemaPayloadValidationError(f"{field_prefix}.{req_k} must be nonblank str.")

    _validate_http_url(entry.get("url"), field_name=f"{field_prefix}.url")
    canonical_url = entry.get("canonical_url")
    if canonical_url is not None:
        _validate_http_url(canonical_url, field_name=f"{field_prefix}.canonical_url")

    market = entry.get("market")
    if not isinstance(market, str) or market not in _ALLOWED_MARKETS:
        raise SchemaPayloadValidationError(
            f"{field_prefix}.market must be one of {sorted(_ALLOWED_MARKETS)}; got {market!r}"
        )

    _validate_aware_iso_timestamp(entry.get("published_at"), field_name=f"{field_prefix}.published_at")

    snippet = entry.get("snippet")
    if snippet is not None and not isinstance(snippet, str):
        raise SchemaPayloadValidationError(f"{field_prefix}.snippet must be str or None.")

    if allow_reliability_score:
        ev_rel = entry.get("reliability_score")
        if ev_rel is not None and (
            isinstance(ev_rel, bool)
            or not isinstance(ev_rel, (int, float))
            or not math.isfinite(float(ev_rel))
        ):
            raise SchemaPayloadValidationError(
                f"{field_prefix}.reliability_score must be a finite number or None."
            )


def validate_editorial_assessment_payload(raw: Any) -> dict[str, Any]:
    """Validate versioned editorial_assessments.payload_json (schema_version=1) fail-closed."""
    obj = _decode_json_object(raw, field_name="editorial_assessment.payload_json")
    ver = obj.get("schema_version")
    if type(ver) is not int or ver != EDITORIAL_ASSESSMENT_PAYLOAD_SCHEMA_VERSION:
        raise SchemaPayloadValidationError(
            f"Unsupported editorial_assessment payload_json schema_version: {ver!r}"
        )
    unknown_keys = set(obj.keys()) - _ASSESSMENT_PAYLOAD_ALLOWED_KEYS
    if unknown_keys:
        raise SchemaPayloadValidationError(f"Unexpected keys in editorial payload: {sorted(unknown_keys)}")
    missing_keys = _ASSESSMENT_PAYLOAD_REQUIRED_KEYS - set(obj.keys())
    if missing_keys:
        raise SchemaPayloadValidationError(f"Missing required keys in editorial payload: {sorted(missing_keys)}")

    _require_nonblank_str_list(obj["article_ids"], field_name="article_ids", allow_empty=False)
    source_urls = _require_nonblank_str_list(obj["source_urls"], field_name="source_urls", allow_empty=True)
    for idx, src_url in enumerate(source_urls):
        _validate_http_url(src_url, field_name=f"source_urls[{idx}]")

    verif = obj["verification_status"]
    if not isinstance(verif, str) or verif not in _ALLOWED_VERIFICATION_STATUSES:
        raise SchemaPayloadValidationError(f"Invalid verification_status: {verif!r}")
    if type(obj["is_publishable"]) is not bool:
        raise SchemaPayloadValidationError("is_publishable must be an explicit boolean.")

    for opt_str_key in ("parent_story_id", "development_tr", "relevance_reason_tr", "uncertainties_tr"):
        val = obj.get(opt_str_key)
        if val is not None and not isinstance(val, str):
            raise SchemaPayloadValidationError(f"{opt_str_key} must be str or None.")

    disp = obj.get("disposition")
    if disp is not None and (not isinstance(disp, str) or disp not in _ALLOWED_DISPOSITIONS):
        raise SchemaPayloadValidationError(f"Invalid disposition: {disp!r}")

    supporting = obj["supporting_articles"]
    if not isinstance(supporting, list):
        raise SchemaPayloadValidationError("supporting_articles must be a list.")
    for idx, entry in enumerate(supporting):
        _validate_supporting_article_entry(
            entry,
            allowed_keys=_ASSESSMENT_SUPPORTING_ARTICLE_ALLOWED_KEYS,
            allow_reliability_score=False,
            field_prefix=f"supporting_articles[{idx}]",
        )
    return obj


_CANDIDATE_META_ALLOWED_KEYS = frozenset({
    "schema_version",
    "reliability_score",
    "priority_reasons",
    "cluster_article_ids",
    "cluster_size",
    "cluster_publishers",
    "cluster_headlines",
    "cluster_supporting_articles",
    "kind",
})
_CANDIDATE_CLUSTER_EVIDENCE_ALLOWED_KEYS = frozenset(
    _ASSESSMENT_SUPPORTING_ARTICLE_ALLOWED_KEYS | {"reliability_score"}
)


def validate_candidate_metadata_payload(raw: Any) -> dict[str, Any]:
    """Validate versioned candidate_backlog.metadata_json (schema_version=1) fail-closed."""
    obj = _decode_json_object(raw, field_name="candidate_backlog.metadata_json")
    ver = obj.get("schema_version")
    if type(ver) is not int or ver != CANDIDATE_METADATA_SCHEMA_VERSION:
        raise SchemaPayloadValidationError(f"Unsupported candidate metadata_json schema_version: {ver!r}")
    unknown_keys = set(obj.keys()) - _CANDIDATE_META_ALLOWED_KEYS
    if unknown_keys:
        raise SchemaPayloadValidationError(f"Unexpected keys in candidate metadata: {sorted(unknown_keys)}")

    rel = obj.get("reliability_score")
    if rel is not None and (
        isinstance(rel, bool)
        or not isinstance(rel, (int, float))
        or not math.isfinite(float(rel))
    ):
        raise SchemaPayloadValidationError("reliability_score must be a finite number or None.")

    if "priority_reasons" in obj:
        _require_nonblank_str_list(obj["priority_reasons"], field_name="priority_reasons", allow_empty=True)
    if "cluster_article_ids" in obj:
        _require_nonblank_str_list(obj["cluster_article_ids"], field_name="cluster_article_ids", allow_empty=True)
    if "cluster_publishers" in obj:
        _require_nonblank_str_list(obj["cluster_publishers"], field_name="cluster_publishers", allow_empty=True)
    if "cluster_headlines" in obj:
        _require_nonblank_str_list(obj["cluster_headlines"], field_name="cluster_headlines", allow_empty=True)
    if "cluster_size" in obj:
        csize = obj["cluster_size"]
        if type(csize) is not int or csize < 1:
            raise SchemaPayloadValidationError("cluster_size must be a positive integer.")
    if "kind" in obj and obj["kind"] is not None and not isinstance(obj["kind"], str):
        raise SchemaPayloadValidationError("kind must be str or None.")

    if "cluster_supporting_articles" in obj:
        evidence = obj["cluster_supporting_articles"]
        if not isinstance(evidence, list):
            raise SchemaPayloadValidationError("cluster_supporting_articles must be a list.")
        if len(evidence) > MAX_CANDIDATE_CLUSTER_EVIDENCE_ITEMS:
            raise SchemaPayloadValidationError(
                f"cluster_supporting_articles exceeds maximum bound {MAX_CANDIDATE_CLUSTER_EVIDENCE_ITEMS}."
            )
        for idx, item in enumerate(evidence):
            _validate_supporting_article_entry(
                item,
                allowed_keys=_CANDIDATE_CLUSTER_EVIDENCE_ALLOWED_KEYS,
                allow_reliability_score=True,
                field_prefix=f"cluster_supporting_articles[{idx}]",
            )
    return obj


_SNAPSHOT_ALLOWED_KEYS = frozenset({
    "schema_version",
    "window_label",
    "editorial_revision_id",
    "stable_digest_id",
    "items",
    "snapshot_sha256",
})
_SNAPSHOT_REQUIRED_KEYS = _SNAPSHOT_ALLOWED_KEYS


def compute_digest_snapshot_sha256(snapshot_payload: dict[str, Any]) -> str:
    """Compute canonical SHA-256 hash of a digest batch snapshot excluding the snapshot_sha256 field."""
    hashable = {k: v for k, v in snapshot_payload.items() if k != "snapshot_sha256"}
    _assert_no_nonfinite_floats(hashable, field_name="digest_batches.snapshot_json")
    try:
        encoded = json.dumps(
            hashable,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except ValueError as exc:
        raise SchemaPayloadValidationError("snapshot_json contains non-serializable or non-finite values.") from exc
    return hashlib.sha256(encoded).hexdigest()


def validate_digest_batch_snapshot_payload(raw: Any) -> dict[str, Any]:
    """Validate versioned digest_batches.snapshot_json (schema_version=1) and its snapshot_sha256."""
    obj = _decode_json_object(raw, field_name="digest_batches.snapshot_json")
    ver = obj.get("schema_version")
    if type(ver) is not int or ver != DIGEST_BATCH_SNAPSHOT_SCHEMA_VERSION:
        raise SchemaPayloadValidationError(f"Unsupported digest snapshot_json schema_version: {ver!r}")
    unknown_keys = set(obj.keys()) - _SNAPSHOT_ALLOWED_KEYS
    if unknown_keys:
        raise SchemaPayloadValidationError(f"Unexpected keys in snapshot_json: {sorted(unknown_keys)}")
    missing_keys = _SNAPSHOT_REQUIRED_KEYS - set(obj.keys())
    if missing_keys:
        raise SchemaPayloadValidationError(f"Missing required keys in snapshot_json: {sorted(missing_keys)}")

    for str_key in ("window_label", "editorial_revision_id", "stable_digest_id", "snapshot_sha256"):
        if not isinstance(obj[str_key], str) or not obj[str_key].strip():
            raise SchemaPayloadValidationError(f"snapshot_json.{str_key} must be a nonblank string.")

    items = obj["items"]
    if not isinstance(items, list) or len(items) == 0:
        raise SchemaPayloadValidationError("snapshot_json.items must be a non-empty list.")
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            raise SchemaPayloadValidationError(f"snapshot_json.items[{idx}] must be a dict.")

    expected_sha = compute_digest_snapshot_sha256(obj)
    if obj["snapshot_sha256"] != expected_sha:
        raise SchemaPayloadValidationError("snapshot_json.snapshot_sha256 digest mismatch.")
    return obj
