"""Turso (libSQL over HTTP) implementation of the StateRepository interface.

Portable with SqliteStateRepository, uses parameterized Hrana v2 HTTP pipelines,
supports remote schema migrations, run locking, and notification claim leases.
"""
from __future__ import annotations

import json
import logging
import weakref
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Literal, Optional
from urllib.parse import urlparse
import httpx

from efso_radar.domain import (
    AdminOperationalReport,
    Article,
    BudgetHistoryConflictError,
    DeliveryIdentityConflictError,
    DeliveryStateError,
    DeliveryStatus,
    DeliveryStatusRegressionError,
    DurableRecoveryRecord,
    EditorialAssessment,
    EditorialKind,
    ExperimentBudgetRecord,
    Market,
    NotificationRecord,
    OwnerFeedback,
    OwnerFeedbackRating,
    ScheduledExecutionRecord,
    Story,
    StoryCategory,
    StoryUpdate,
    SuggestedFormat,
    TelegramDeliveryRecord,
    TelegramNotificationCategory,
    mask_chat_id,
    normalize_text,
    utc_now,
    validate_delivery_status_transition,
)
from efso_radar.repositories.base import StateRepository
from efso_radar.repositories.schema import (
    APPLICATION_SCHEMA_V7_VERSION,
    APPLICATION_V7_ONLY_COLUMNS,
    APPLICATION_V7_ONLY_INDEXES,
    APPLICATION_V7_ONLY_TABLES,
    CURRENT_SCHEMA_VERSION,
    FORBIDDEN_STAGING_JOURNAL_TABLE,
    SchemaInspectionResult,
    SchemaMigrationError,
    SchemaProfileState,
    classify_observed_schema,
    get_all_init_statements,
    get_application_v7_init_statements,
    get_canonical_application_v7_profile,
    get_canonical_historical_v6_profile,
    get_column_migrations,
    get_v6_to_v7_column_migrations,
    get_v6_to_v7_index_statements,
    get_v6_to_v7_table_statements,
    verify_application_v7_structure,
)
from efso_radar.repositories.turso_client import (
    TursoAmbiguousTransactionError,
    TursoClientError,
    TursoHTTPClient,
    TursoQueryResult,
)

logger = logging.getLogger("efso-radar.repository.turso")

_SYNTHETIC_TURSO_ALLOWED_HOST_SUFFIXES = (".test", ".invalid", ".internal", ".example")
_SYNTHETIC_TURSO_ALLOWED_EXACT_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "[::1]"})
# In-process latch tracking transports that experienced an ambiguous (UNKNOWN) transaction outcome
# so fresh TursoStateRepository wrapper reconstruction cannot bypass UNKNOWN halt state.
_HALTED_SYNTHETIC_TRANSPORTS: weakref.WeakSet[httpx.BaseTransport] = weakref.WeakSet()

_EXPECTED_SQLITE_MASTER_COLS: tuple[str, ...] = ("type", "name", "tbl_name", "sql")
_EXPECTED_SCHEMA_MIGRATIONS_COLS: tuple[str, ...] = ("version", "applied_at", "description")
_EXPECTED_TABLE_XINFO_COLS: tuple[str, ...] = ("cid", "name", "type", "notnull", "dflt_value", "pk", "hidden")
_EXPECTED_INDEX_LIST_COLS: tuple[str, ...] = ("seq", "name", "unique", "origin", "partial")
_EXPECTED_FOREIGN_KEY_LIST_COLS: tuple[str, ...] = ("id", "seq", "table", "from", "to", "on_update", "on_delete", "match")
_EXPECTED_INDEX_XINFO_COLS: tuple[str, ...] = ("seqno", "cid", "name", "desc", "coll", "key")


def _validate_synthetic_turso_target(
    database_url: str,
    auth_token: str,
    transport: Optional[httpx.BaseTransport],
) -> None:
    """Enforce strict synthetic-only Turso endpoint, credential, and MockTransport pinning before I/O."""
    if not isinstance(transport, httpx.MockTransport):
        raise PermissionError(
            "Synthetic Application v7 Turso fixture requires an explicitly injected httpx.MockTransport."
        )
    if not database_url or not isinstance(database_url, str) or not database_url.strip():
        raise PermissionError("Synthetic Application v7 Turso fixture requires a non-empty synthetic database_url.")

    raw_lower = database_url.strip().lower()
    if ".turso.io" in raw_lower or "efso-radar-staging" in raw_lower:
        raise PermissionError(
            "Safety violation: Application v7 synthetic Turso seam denies real/staging *.turso.io endpoints."
        )

    normalized_host_probe = raw_lower.replace("libsql://", "https://", 1) if raw_lower.startswith("libsql://") else raw_lower
    if "://" not in normalized_host_probe:
        normalized_host_probe = f"https://{normalized_host_probe}"
    hostname = (urlparse(normalized_host_probe).hostname or "").lower()
    is_allowed_host = (
        hostname in _SYNTHETIC_TURSO_ALLOWED_EXACT_HOSTS
        or any(hostname.endswith(sfx) for sfx in _SYNTHETIC_TURSO_ALLOWED_HOST_SUFFIXES)
    )
    if not hostname or not is_allowed_host:
        raise PermissionError(
            f"Safety violation: host '{hostname or '<empty>'}' is not an authorized synthetic Turso host."
        )

    token = (auth_token or "").strip()
    if not token:
        raise PermissionError("Synthetic Application v7 Turso fixture requires a synthetic non-empty auth_token.")
    # Reject JWT-shaped tokens that resemble real Turso credentials
    if token.count(".") == 2 and token.startswith("eyJ"):
        raise PermissionError(
            "Safety violation: JWT-shaped credential rejected by synthetic Application v7 Turso seam."
        )

_CLAIMABLE_NOTIFICATION_STATUSES = (
    DeliveryStatus.PENDING.value,
    DeliveryStatus.HELD_QUIET_HOURS.value,
    DeliveryStatus.FAILED.value,
)


class TursoStateRepository(StateRepository):
    """Turso-backed state repository communicating over HTTP /v2/pipeline."""

    def __init__(
        self,
        database_url: str,
        auth_token: str = "",
        timeout_seconds: float = 15.0,
        transport: Optional[httpx.BaseTransport] = None,
        client: Optional[TursoHTTPClient] = None,
        init_schema: bool = False,
        read_only: bool = False,
    ):
        self.read_only = bool(read_only)
        if client is not None:
            if self.read_only and not getattr(client, "read_only", False):
                raise ValueError(
                    "Security violation: cannot inject a writable TursoHTTPClient "
                    "into a read-only repository. Client must have read_only=True."
                )
            self.client = client
        else:
            self.client = TursoHTTPClient(
                database_url=database_url,
                auth_token=auth_token,
                timeout_seconds=timeout_seconds,
                transport=transport,
                read_only=self.read_only,
            )
        if init_schema and not self.read_only:
            self._init_db()

    def _assert_writable(self) -> None:
        """Enforce read-only constraint for safe inspection and preflight."""
        if getattr(self, "read_only", False):
            raise PermissionError(
                "TursoStateRepository is operating in read-only mode. Mutating operations are prohibited."
            )

    def initialize_schema(self) -> None:
        """Explicitly initialize schema v6 tables and migrations (mutating operation)."""
        self._assert_writable()
        self._init_db()

    def close(self) -> None:
        """Close underlying HTTP client."""
        if hasattr(self, "client") and self.client is not None:
            self.client.close()

    def __enter__(self) -> TursoStateRepository:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        mode_str = "READ_ONLY" if getattr(self, "read_only", False) else "WRITABLE"
        client_repr = repr(self.client) if hasattr(self, "client") and self.client else "None"
        return f"TursoStateRepository({client_repr}, mode={mode_str})"

    def _init_db(self) -> None:
        """Initialize default Schema v6 tables and migrations without swallowing errors."""
        if getattr(self, "read_only", False):
            raise PermissionError("Cannot initialize database schema in read-only mode.")
        if getattr(self, "_ambiguous_migration_state", False):
            raise TursoAmbiguousTransactionError(
                "Ambiguous previous migration outcome (UNKNOWN): mutating initialization denied. "
                "Use read-only synthetic inspection only."
            )

        # Refuse to initialize default v6 over unready Application v7 or historical staging candidate schemas
        master_res = self.client.execute(
            "SELECT type, name, tbl_name, sql FROM main.sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        )
        master_rows = master_res.fetchall()
        existing_tables_by_lower = {
            str(r["name"]).lower(): str(r["name"])
            for r in master_rows
            if str(r.get("type") or "").lower() == "table" and r.get("name")
        }
        existing_tables = set(existing_tables_by_lower.keys())
        existing_indexes = {
            str(r["name"]).lower()
            for r in master_rows
            if str(r.get("type") or "").lower() == "index" and r.get("name")
        }

        if FORBIDDEN_STAGING_JOURNAL_TABLE.lower() in existing_tables:
            raise SchemaMigrationError(
                "Default Schema v6 initialization refused: staging_run_journal present."
            )
        if any(t.lower() in existing_tables for t in APPLICATION_V7_ONLY_TABLES):
            raise SchemaMigrationError(
                "Default Schema v6 initialization refused: Application v7 table digest_batches present."
            )
        if any(idx.lower() in existing_indexes for idx in APPLICATION_V7_ONLY_INDEXES):
            raise SchemaMigrationError(
                "Default Schema v6 initialization refused: Application v7 indexes present."
            )
        for tbl, forbidden_cols in APPLICATION_V7_ONLY_COLUMNS.items():
            tbl_lower = tbl.lower()
            if tbl_lower in existing_tables:
                actual_tbl = existing_tables_by_lower[tbl_lower]
                col_res = self.client.execute(f"PRAGMA main.table_info({actual_tbl})")
                cols = {str(r["name"]).lower() for r in col_res.fetchall() if r.get("name")}
                forbidden_lower = {c.lower() for c in forbidden_cols}
                overlap = sorted(cols & forbidden_lower)
                if overlap:
                    raise SchemaMigrationError(
                        f"Default Schema v6 initialization refused: Application v7 columns present on {tbl}: {overlap}."
                    )
        if "schema_migrations" in existing_tables:
            ver_res = self.client.execute("SELECT MAX(version) AS ver FROM schema_migrations")
            ver_row = ver_res.fetchone()
            ver = ver_row.get("ver") if ver_row else None
            if type(ver) is int and ver > CURRENT_SCHEMA_VERSION:
                raise SchemaMigrationError(
                    f"Default Schema v6 initialization refused: database schema version {ver} exceeds {CURRENT_SCHEMA_VERSION}."
                )

        stmts: list[tuple[str, list[Any]]] = [
            (ddl.strip(), []) for ddl in get_all_init_statements() if ddl.strip()
        ]

        # Inspect and add missing legacy columns across ALL tables in get_column_migrations() before recording version
        col_migrations = get_column_migrations()
        checked_tables: dict[str, set[str]] = {}
        for table, col, col_type in col_migrations:
            tbl_lower = table.lower()
            if tbl_lower in existing_tables and tbl_lower not in checked_tables:
                actual_tbl = existing_tables_by_lower[tbl_lower]
                res = self.client.execute(f"PRAGMA main.table_info({actual_tbl})")
                checked_tables[tbl_lower] = {str(row["name"]).lower() for row in res.fetchall() if "name" in row}
            if tbl_lower in checked_tables and col.lower() not in checked_tables[tbl_lower]:
                stmts.append((f"ALTER TABLE {table} ADD COLUMN {col} {col_type};", []))
                checked_tables[tbl_lower].add(col.lower())

        now_iso = utc_now().isoformat()
        stmts.append((
            """
            INSERT OR IGNORE INTO schema_migrations (version, applied_at, description)
            VALUES (?, ?, ?)
            """,
            [CURRENT_SCHEMA_VERSION, now_iso, "Turso schema initialization"],
        ))
        self.client.execute_transaction(stmts)

    def _assert_pinned_synthetic_transport(
        self,
        *,
        effective_client: Optional[httpx.Client] = None,
        effective_pipeline_url: Optional[str] = None,
    ) -> None:
        """Verify synthetic fixture authority, pinned URL/token/headers, and pinned MockTransport identity."""
        self._assert_writable()
        if not getattr(self, "_synthetic_v7_authorized", False):
            raise PermissionError(
                "Application v7 Turso operation requires explicit synthetic fixture creation via "
                "TursoStateRepository.create_synthetic_v7_fixture()."
            )
        pinned_transport = getattr(self, "_pinned_synthetic_transport", None)
        pinned_database_url = getattr(self, "_pinned_synthetic_database_url", None)
        pinned_auth_token = getattr(self, "_pinned_synthetic_auth_token", None)
        pinned_pipeline_url = getattr(self, "_pinned_synthetic_pipeline_url", None)

        _validate_synthetic_turso_target(
            self.client.database_url,
            self.client.auth_token,
            self.client.transport,
        )
        if pinned_transport is None or self.client.transport is not pinned_transport:
            raise PermissionError(
                "Hermetic transport boundary violation: TursoHTTPClient transport is missing or substituted."
            )
        if pinned_database_url is None or self.client.database_url != pinned_database_url:
            raise PermissionError(
                "Hermetic transport boundary violation: TursoHTTPClient database_url was modified."
            )
        if pinned_pipeline_url is None or self.client.pipeline_url != pinned_pipeline_url:
            raise PermissionError(
                "Hermetic transport boundary violation: TursoHTTPClient pipeline_url was modified."
            )
        if effective_pipeline_url is not None and effective_pipeline_url != pinned_pipeline_url:
            raise PermissionError(
                "Hermetic transport boundary violation: dispatch pipeline URL does not match pinned synthetic target."
            )
        if pinned_auth_token is None or self.client.auth_token != pinned_auth_token:
            raise PermissionError(
                "Hermetic transport boundary violation: TursoHTTPClient auth_token was modified."
            )
        inner_client = effective_client if effective_client is not None else getattr(self.client, "_client", None)
        if inner_client is not None:
            if getattr(inner_client, "_transport", None) is not pinned_transport:
                raise PermissionError(
                    "Hermetic transport boundary violation: cached httpx.Client transport does not match pinned MockTransport."
                )
            if getattr(inner_client, "_mounts", None):
                raise PermissionError(
                    "Hermetic transport boundary violation: unexpected mounted transports on cached httpx.Client."
                )
            auth_header = inner_client.headers.get("Authorization")
            if auth_header != f"Bearer {pinned_auth_token}":
                raise PermissionError(
                    "Hermetic transport boundary violation: Authorization header does not match pinned synthetic credential."
                )

    @classmethod
    def create_synthetic_v7_fixture(
        cls,
        database_url: str,
        auth_token: str,
        *,
        transport: httpx.BaseTransport,
        init_mode: Literal["none", "v6", "v7"] = "none",
        read_only: bool = False,
    ) -> TursoStateRepository:
        """Create an explicitly authorized, transport-pinned synthetic Turso fixture."""
        if read_only:
            raise PermissionError(
                "Cannot create writable synthetic v7 Turso fixture with read_only=True."
            )
        _validate_synthetic_turso_target(database_url, auth_token, transport)
        repo = cls(
            database_url=database_url,
            auth_token=auth_token,
            transport=transport,
            init_schema=False,
            read_only=False,
        )
        repo._synthetic_v7_authorized = True
        repo._pinned_synthetic_transport = transport
        repo._pinned_synthetic_database_url = database_url
        repo._pinned_synthetic_auth_token = auth_token
        repo._pinned_synthetic_pipeline_url = repo.client.pipeline_url

        try:
            transport_halted = transport in _HALTED_SYNTHETIC_TRANSPORTS
        except TypeError:
            transport_halted = False
        repo._ambiguous_migration_state = bool(transport_halted)
        repo.client._synthetic_unknown_halted = bool(transport_halted)

        def _on_unknown() -> None:
            repo._ambiguous_migration_state = True
            repo.client._synthetic_unknown_halted = True
            try:
                _HALTED_SYNTHETIC_TRANSPORTS.add(transport)
            except TypeError:
                pass

        def _pre_dispatch_guard(eff_client: httpx.Client, eff_pipeline_url: str, is_mutating: bool) -> None:
            repo._assert_pinned_synthetic_transport(
                effective_client=eff_client,
                effective_pipeline_url=eff_pipeline_url,
            )
            if is_mutating:
                try:
                    t_halted = transport in _HALTED_SYNTHETIC_TRANSPORTS
                except TypeError:
                    t_halted = False
                if repo._ambiguous_migration_state or repo.client._synthetic_unknown_halted or t_halted:
                    raise TursoAmbiguousTransactionError(
                        "Ambiguous previous migration outcome (UNKNOWN): all mutating Turso operations denied. "
                        "Use read-only synthetic inspection only."
                    )

        repo.client._on_unknown_callback = _on_unknown
        repo.client._pre_dispatch_guard = _pre_dispatch_guard

        if init_mode == "v6":
            repo._init_db()
        elif init_mode == "v7":
            repo.initialize_application_v7_synthetic()
        elif init_mode != "none":
            raise ValueError(f"Unsupported init_mode: {init_mode!r}")
        return repo

    @classmethod
    def reopen_synthetic_v7_fixture(
        cls,
        database_url: str,
        auth_token: str,
        *,
        transport: httpx.BaseTransport,
    ) -> TursoStateRepository:
        """Reopen an existing synthetic Application v7 Turso fixture idempotently with zero DDL/DML writes."""
        repo = cls.create_synthetic_v7_fixture(
            database_url=database_url,
            auth_token=auth_token,
            transport=transport,
            init_mode="none",
        )
        inspection = repo.inspect_schema_readonly_synthetic()
        if inspection.state != SchemaProfileState.EXACT_APPLICATION_V7:
            raise SchemaMigrationError(
                "Synthetic v7 Turso fixture failed strict verification on reopen: "
                f"state={inspection.state.value}; reasons={'; '.join(inspection.reasons)}"
            )
        return repo

    @staticmethod
    def _assert_metadata_query_cols(
        res: TursoQueryResult,
        expected_cols: tuple[str, ...],
        query_label: str,
        *,
        in_tx: bool,
    ) -> None:
        """Fail closed if a metadata query returns missing or mismatched column descriptors (even on 0 rows)."""
        actual = tuple(c.lower() for c in res.cols)
        if actual != expected_cols:
            msg = f"Unexpected column descriptors for {query_label}: expected {expected_cols}, got {actual}."
            if in_tx:
                raise TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {msg}")
            raise TursoClientError(msg)

    def _collect_synthetic_schema_metadata(
        self,
    ) -> tuple[
        list[dict[str, Any]],
        list[dict[str, Any]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
        Optional[list[dict[str, Any]]],
    ]:
        """Collect schema metadata via read-only SELECT/PRAGMA queries over pinned MockTransport."""
        self._assert_pinned_synthetic_transport()
        master_res = self.client.execute(
            "SELECT type, name, tbl_name, sql FROM main.sqlite_master ORDER BY type, name, tbl_name"
        )
        self._assert_metadata_query_cols(master_res, _EXPECTED_SQLITE_MASTER_COLS, "main.sqlite_master", in_tx=False)
        master_rows = master_res.fetchall()

        temp_res = self.client.execute(
            "SELECT type, name, tbl_name, sql FROM temp.sqlite_master ORDER BY type, name, tbl_name"
        )
        self._assert_metadata_query_cols(temp_res, _EXPECTED_SQLITE_MASTER_COLS, "temp.sqlite_master", in_tx=False)
        temp_rows = temp_res.fetchall()

        table_xinfo_map: dict[str, list[dict[str, Any]]] = {}
        index_list_map: dict[str, list[dict[str, Any]]] = {}
        index_xinfo_map: dict[str, list[dict[str, Any]]] = {}
        fk_list_map: dict[str, list[dict[str, Any]]] = {}

        table_names = [
            str(r["name"])
            for r in master_rows
            if str(r.get("type") or "").lower() == "table" and not str(r.get("name") or "").startswith("sqlite_")
        ]
        for tbl in table_names:
            tx_res = self.client.execute(f"PRAGMA main.table_xinfo({tbl})")
            self._assert_metadata_query_cols(tx_res, _EXPECTED_TABLE_XINFO_COLS, f"PRAGMA main.table_xinfo({tbl})", in_tx=False)
            table_xinfo_map[tbl] = tx_res.fetchall()

            idx_list_res = self.client.execute(f"PRAGMA main.index_list({tbl})")
            self._assert_metadata_query_cols(idx_list_res, _EXPECTED_INDEX_LIST_COLS, f"PRAGMA main.index_list({tbl})", in_tx=False)
            idx_rows = idx_list_res.fetchall()
            index_list_map[tbl] = idx_rows

            fk_res = self.client.execute(f"PRAGMA main.foreign_key_list({tbl})")
            self._assert_metadata_query_cols(fk_res, _EXPECTED_FOREIGN_KEY_LIST_COLS, f"PRAGMA main.foreign_key_list({tbl})", in_tx=False)
            fk_list_map[tbl] = fk_res.fetchall()

            for idx_row in idx_rows:
                idx_name = str(idx_row["name"])
                ix_res = self.client.execute(f"PRAGMA main.index_xinfo({idx_name})")
                self._assert_metadata_query_cols(ix_res, _EXPECTED_INDEX_XINFO_COLS, f"PRAGMA main.index_xinfo({idx_name})", in_tx=False)
                index_xinfo_map[idx_name] = ix_res.fetchall()

        migration_rows: Optional[list[dict[str, Any]]] = None
        if "schema_migrations" in table_names:
            mig_res = self.client.execute(
                "SELECT version, applied_at, description FROM main.schema_migrations ORDER BY version ASC"
            )
            self._assert_metadata_query_cols(mig_res, _EXPECTED_SCHEMA_MIGRATIONS_COLS, "main.schema_migrations", in_tx=False)
            migration_rows = mig_res.fetchall()

        return (
            master_rows,
            temp_rows,
            table_xinfo_map,
            index_list_map,
            index_xinfo_map,
            fk_list_map,
            migration_rows,
        )

    def inspect_schema_readonly_synthetic(self) -> SchemaInspectionResult:
        """Read-only inspection and classification of synthetic Turso fixture (allowed post-UNKNOWN)."""
        self._assert_pinned_synthetic_transport()
        (
            master_rows,
            temp_rows,
            table_xinfo_map,
            index_list_map,
            index_xinfo_map,
            fk_list_map,
            migration_rows,
        ) = self._collect_synthetic_schema_metadata()
        return classify_observed_schema(
            master_rows=master_rows,
            table_xinfo_map=table_xinfo_map,
            index_list_map=index_list_map,
            index_xinfo_map=index_xinfo_map,
            fk_list_map=fk_list_map,
            migration_rows=migration_rows,
            temp_master_rows=temp_rows,
        )

    def _build_in_tx_v7_validation_queries(
        self,
        expected_v7_tables: list[str],
        expected_v7_indexes: list[str],
    ) -> list[tuple[str, list[Any]]]:
        """Return ordered SQL queries to capture full v7 schema metadata inside an active transaction."""
        queries: list[tuple[str, list[Any]]] = [
            ("SELECT type, name, tbl_name, sql FROM main.sqlite_master ORDER BY type, name, tbl_name", []),
            ("SELECT type, name, tbl_name, sql FROM temp.sqlite_master ORDER BY type, name, tbl_name", []),
        ]
        for tbl in expected_v7_tables:
            queries.append((f"PRAGMA main.table_xinfo({tbl})", []))
            queries.append((f"PRAGMA main.index_list({tbl})", []))
            queries.append((f"PRAGMA main.foreign_key_list({tbl})", []))
        for idx_name in expected_v7_indexes:
            queries.append((f"PRAGMA main.index_xinfo({idx_name})", []))
        return queries

    @classmethod
    def _parse_in_tx_v7_metadata(
        cls,
        results: list[TursoQueryResult],
        start_idx: int,
        expected_v7_tables: list[str],
        expected_v7_indexes: list[str],
    ) -> tuple[
        int,
        list[dict[str, Any]],
        list[dict[str, Any]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
    ]:
        cursor = start_idx
        cls._assert_metadata_query_cols(results[cursor], _EXPECTED_SQLITE_MASTER_COLS, "in-tx main.sqlite_master", in_tx=True)
        master_rows = results[cursor].fetchall()
        cursor += 1
        cls._assert_metadata_query_cols(results[cursor], _EXPECTED_SQLITE_MASTER_COLS, "in-tx temp.sqlite_master", in_tx=True)
        temp_rows = results[cursor].fetchall()
        cursor += 1

        table_xinfo_map: dict[str, list[dict[str, Any]]] = {}
        index_list_map: dict[str, list[dict[str, Any]]] = {}
        fk_list_map: dict[str, list[dict[str, Any]]] = {}
        for tbl in expected_v7_tables:
            cls._assert_metadata_query_cols(results[cursor], _EXPECTED_TABLE_XINFO_COLS, f"in-tx PRAGMA main.table_xinfo({tbl})", in_tx=True)
            table_xinfo_map[tbl] = results[cursor].fetchall()
            cursor += 1
            cls._assert_metadata_query_cols(results[cursor], _EXPECTED_INDEX_LIST_COLS, f"in-tx PRAGMA main.index_list({tbl})", in_tx=True)
            index_list_map[tbl] = results[cursor].fetchall()
            cursor += 1
            cls._assert_metadata_query_cols(results[cursor], _EXPECTED_FOREIGN_KEY_LIST_COLS, f"in-tx PRAGMA main.foreign_key_list({tbl})", in_tx=True)
            fk_list_map[tbl] = results[cursor].fetchall()
            cursor += 1

        index_xinfo_map: dict[str, list[dict[str, Any]]] = {}
        for idx_name in expected_v7_indexes:
            cls._assert_metadata_query_cols(results[cursor], _EXPECTED_INDEX_XINFO_COLS, f"in-tx PRAGMA main.index_xinfo({idx_name})", in_tx=True)
            index_xinfo_map[idx_name] = results[cursor].fetchall()
            cursor += 1

        return (
            cursor,
            master_rows,
            temp_rows,
            table_xinfo_map,
            index_list_map,
            index_xinfo_map,
            fk_list_map,
        )

    @staticmethod
    def _expected_v7_all_index_names() -> list[str]:
        v7_profile = get_canonical_application_v7_profile()
        names = set(v7_profile.explicit_indexes.keys())
        for tbl in v7_profile.tables:
            names.add(f"sqlite_autoindex_{tbl}_1")
        names.add("sqlite_autoindex_digest_batches_2")
        names.add("sqlite_autoindex_telegram_delivery_records_2")
        return sorted(names)

    def initialize_application_v7_synthetic(
        self,
        *,
        _extra_pre_commit_validator: Optional[Callable[[list[TursoQueryResult]], None]] = None,
    ) -> dict[str, Any]:
        """Atomically initialize fresh Application Schema v7 on an authorized synthetic Turso fixture."""
        self._assert_pinned_synthetic_transport()
        if getattr(self, "_ambiguous_migration_state", False):
            raise TursoAmbiguousTransactionError(
                "Ambiguous previous migration outcome (UNKNOWN): automatic retry denied. "
                "Use read-only synthetic inspection only."
            )

        pre_state = self.inspect_schema_readonly_synthetic()
        if pre_state.state == SchemaProfileState.EXACT_APPLICATION_V7:
            return {
                "status": "ALREADY_V7",
                "upgraded": False,
                "schema_version": APPLICATION_SCHEMA_V7_VERSION,
                "tables_count": pre_state.tables_count,
                "columns_count": pre_state.columns_count,
                "explicit_indexes_count": pre_state.explicit_indexes_count,
            }
        if pre_state.state != SchemaProfileState.EMPTY_UNINITIALIZED:
            raise SchemaMigrationError(
                f"Fresh Application v7 initialization requires empty database; found {pre_state.state.value} "
                f"({'; '.join(pre_state.reasons)})"
            )

        v7_profile = get_canonical_application_v7_profile()
        expected_v7_tables = sorted(v7_profile.tables.keys())
        expected_v7_indexes = self._expected_v7_all_index_names()

        # Stage 1 (in-TX fence BEFORE any DDL/DML dispatch): verify DB is still uninitialized inside TX
        preflight_stmts: list[tuple[str, list[Any]]] = [
            ("SELECT type, name, tbl_name, sql FROM main.sqlite_master ORDER BY type, name, tbl_name", []),
            ("SELECT type, name, tbl_name, sql FROM temp.sqlite_master ORDER BY type, name, tbl_name", []),
        ]

        # Stage 2 statements (only dispatched if Stage 1 in-TX fence passes)
        mut_stmts: list[tuple[str, list[Any]]] = [
            (ddl.strip(), []) for ddl in get_application_v7_init_statements(if_not_exists=False)
        ]
        idx_post_struct_start = len(mut_stmts)
        mut_stmts.extend(self._build_in_tx_v7_validation_queries(expected_v7_tables, expected_v7_indexes))
        now_iso = utc_now().isoformat()
        idx_marker_insert = len(mut_stmts)
        mut_stmts.append((
            "INSERT INTO schema_migrations (version, applied_at, description) VALUES (?, ?, ?)",
            [APPLICATION_SCHEMA_V7_VERSION, now_iso, "Turso Application Schema v7 synthetic initialization"],
        ))
        idx_marker_select = len(mut_stmts)
        mut_stmts.append(("SELECT version, applied_at, description FROM main.schema_migrations ORDER BY version ASC", []))

        captured_stage1: list[TursoQueryResult] = []

        def _stage1_validate(stage1_results: list[TursoQueryResult]) -> list[tuple[str, list[Any]]]:
            captured_stage1.clear()
            captured_stage1.extend(stage1_results)
            self._assert_metadata_query_cols(
                stage1_results[0], _EXPECTED_SQLITE_MASTER_COLS, "Stage 1 main.sqlite_master", in_tx=True
            )
            self._assert_metadata_query_cols(
                stage1_results[1], _EXPECTED_SQLITE_MASTER_COLS, "Stage 1 temp.sqlite_master", in_tx=True
            )
            if stage1_results[0].fetchall() or stage1_results[1].fetchall():
                raise SchemaMigrationError(
                    "In-transaction fence aborted Application v7 init: database was modified concurrently before BEGIN."
                )
            return mut_stmts

        def _stage2_validate(stage2_results: list[TursoQueryResult]) -> None:
            (
                _,
                master_rows,
                temp_rows,
                table_xinfo_map,
                index_list_map,
                index_xinfo_map,
                fk_list_map,
            ) = self._parse_in_tx_v7_metadata(
                stage2_results,
                idx_post_struct_start,
                expected_v7_tables,
                expected_v7_indexes,
            )
            ok, t_cnt, c_cnt, i_cnt, reasons = verify_application_v7_structure(
                master_rows,
                table_xinfo_map,
                index_list_map,
                index_xinfo_map,
                fk_list_map,
                temp_master_rows=temp_rows,
            )
            if not ok:
                raise SchemaMigrationError(
                    f"Pre-COMMIT v7 structural validation failed ({t_cnt}/{c_cnt}/{i_cnt}): {'; '.join(reasons)}"
                )

            marker_affected = stage2_results[idx_marker_insert].affected_row_count
            if type(marker_affected) is not int or marker_affected != 1:
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): unexpected affected_row_count={marker_affected!r} "
                    "recording schema version 7."
                )

            self._assert_metadata_query_cols(
                stage2_results[idx_marker_select],
                _EXPECTED_SCHEMA_MIGRATIONS_COLS,
                "Stage 2 post-init schema_migrations",
                in_tx=True,
            )
            post_cls = classify_observed_schema(
                master_rows=master_rows,
                table_xinfo_map=table_xinfo_map,
                index_list_map=index_list_map,
                index_xinfo_map=index_xinfo_map,
                fk_list_map=fk_list_map,
                migration_rows=stage2_results[idx_marker_select].fetchall(),
                temp_master_rows=temp_rows,
            )
            if post_cls.state != SchemaProfileState.EXACT_APPLICATION_V7:
                raise SchemaMigrationError(
                    f"Pre-COMMIT final schema classification failed: {post_cls.state.value} "
                    f"({'; '.join(post_cls.reasons)})"
                )

            if _extra_pre_commit_validator is not None:
                _extra_pre_commit_validator(captured_stage1 + stage2_results)

        self._assert_pinned_synthetic_transport()
        try:
            self.client.execute_staged_transaction(
                preflight_statements=preflight_stmts,
                preflight_validator=_stage1_validate,
                post_mutation_validator=_stage2_validate,
            )
        except TursoAmbiguousTransactionError:
            self._ambiguous_migration_state = True
            self.client._synthetic_unknown_halted = True
            pinned = getattr(self, "_pinned_synthetic_transport", None)
            if pinned is not None:
                try:
                    _HALTED_SYNTHETIC_TRANSPORTS.add(pinned)
                except TypeError:
                    pass
            raise

        return {
            "status": "INITIALIZED_V7",
            "upgraded": False,
            "schema_version": APPLICATION_SCHEMA_V7_VERSION,
            "tables_count": v7_profile.expected_table_count,
            "columns_count": v7_profile.expected_column_count,
            "explicit_indexes_count": v7_profile.expected_explicit_index_count,
        }

    def upgrade_v6_to_application_v7_synthetic(
        self,
        *,
        _extra_pre_commit_validator: Optional[Callable[[list[TursoQueryResult]], None]] = None,
    ) -> dict[str, Any]:
        """Atomically upgrade an exact Historical v6 synthetic Turso fixture to Application Schema v7."""
        self._assert_pinned_synthetic_transport()
        if getattr(self, "_ambiguous_migration_state", False):
            raise TursoAmbiguousTransactionError(
                "Ambiguous previous migration outcome (UNKNOWN): automatic retry denied. "
                "Use read-only synthetic inspection only."
            )

        pre_state = self.inspect_schema_readonly_synthetic()
        if pre_state.state == SchemaProfileState.EXACT_APPLICATION_V7:
            return {
                "status": "ALREADY_V7",
                "upgraded": False,
                "schema_version": APPLICATION_SCHEMA_V7_VERSION,
                "tables_count": pre_state.tables_count,
                "columns_count": pre_state.columns_count,
                "explicit_indexes_count": pre_state.explicit_indexes_count,
            }
        if pre_state.state != SchemaProfileState.EXACT_HISTORICAL_V6:
            raise SchemaMigrationError(
                f"v6 -> Application v7 upgrade denied for starting profile {pre_state.state.value}: "
                f"{'; '.join(pre_state.reasons)}"
            )

        v6_profile = get_canonical_historical_v6_profile()
        v7_profile = get_canonical_application_v7_profile()
        expected_v6_tables = sorted(v6_profile.tables.keys())
        expected_v6_indexes = sorted(
            set(v6_profile.explicit_indexes.keys())
            | {f"sqlite_autoindex_{t}_1" for t in v6_profile.tables}
            | {"sqlite_autoindex_telegram_delivery_records_2"}
        )
        expected_v7_tables = sorted(v7_profile.tables.keys())
        expected_v7_indexes = self._expected_v7_all_index_names()

        # Stage 1 (in-TX fence BEFORE any DDL/DML dispatch): revalidate exact v6 starting profile inside TX
        preflight_stmts: list[tuple[str, list[Any]]] = []
        idx_pre_struct_start = len(preflight_stmts)
        preflight_stmts.extend(self._build_in_tx_v7_validation_queries(expected_v6_tables, expected_v6_indexes))
        idx_pre_migrations = len(preflight_stmts)
        preflight_stmts.append(("SELECT version, applied_at, description FROM main.schema_migrations ORDER BY version ASC", []))

        # Stage 2 (only dispatched if Stage 1 in-TX fence proves EXACT_HISTORICAL_V6)
        mut_stmts: list[tuple[str, list[Any]]] = []
        for ddl in get_v6_to_v7_table_statements(if_not_exists=False):
            mut_stmts.append((ddl.strip(), []))
        for table, col, col_type in get_v6_to_v7_column_migrations():
            mut_stmts.append((f"ALTER TABLE {table} ADD COLUMN {col} {col_type};", []))
        for idx_ddl in get_v6_to_v7_index_statements(if_not_exists=False):
            mut_stmts.append((idx_ddl.strip(), []))

        idx_post_struct_start = len(mut_stmts)
        mut_stmts.extend(self._build_in_tx_v7_validation_queries(expected_v7_tables, expected_v7_indexes))
        now_iso = utc_now().isoformat()
        idx_marker_insert = len(mut_stmts)
        mut_stmts.append((
            "INSERT INTO schema_migrations (version, applied_at, description) VALUES (?, ?, ?)",
            [APPLICATION_SCHEMA_V7_VERSION, now_iso, "Turso Application Schema v7 synthetic migration"],
        ))
        idx_marker_select = len(mut_stmts)
        mut_stmts.append(("SELECT version, applied_at, description FROM main.schema_migrations ORDER BY version ASC", []))

        captured_stage1: list[TursoQueryResult] = []

        def _stage1_validate(stage1_results: list[TursoQueryResult]) -> list[tuple[str, list[Any]]]:
            captured_stage1.clear()
            captured_stage1.extend(stage1_results)
            (
                _,
                pre_master,
                pre_temp,
                pre_xinfo,
                pre_idx_list,
                pre_idx_xinfo,
                pre_fk,
            ) = self._parse_in_tx_v7_metadata(
                stage1_results,
                idx_pre_struct_start,
                expected_v6_tables,
                expected_v6_indexes,
            )
            self._assert_metadata_query_cols(
                stage1_results[idx_pre_migrations],
                _EXPECTED_SCHEMA_MIGRATIONS_COLS,
                "Stage 1 schema_migrations",
                in_tx=True,
            )
            pre_cls = classify_observed_schema(
                master_rows=pre_master,
                table_xinfo_map=pre_xinfo,
                index_list_map=pre_idx_list,
                index_xinfo_map=pre_idx_xinfo,
                fk_list_map=pre_fk,
                migration_rows=stage1_results[idx_pre_migrations].fetchall(),
                temp_master_rows=pre_temp,
            )
            if pre_cls.state != SchemaProfileState.EXACT_HISTORICAL_V6:
                raise SchemaMigrationError(
                    f"In-transaction fence aborted upgrade before DDL dispatch: starting state drifted to "
                    f"{pre_cls.state.value} ({'; '.join(pre_cls.reasons)})"
                )
            return mut_stmts

        def _stage2_validate(stage2_results: list[TursoQueryResult]) -> None:
            (
                _,
                post_master,
                post_temp,
                post_xinfo,
                post_idx_list,
                post_idx_xinfo,
                post_fk,
            ) = self._parse_in_tx_v7_metadata(
                stage2_results,
                idx_post_struct_start,
                expected_v7_tables,
                expected_v7_indexes,
            )
            ok, t_cnt, c_cnt, i_cnt, reasons = verify_application_v7_structure(
                post_master,
                post_xinfo,
                post_idx_list,
                post_idx_xinfo,
                post_fk,
                temp_master_rows=post_temp,
            )
            if not ok:
                raise SchemaMigrationError(
                    f"Pre-COMMIT v7 structural validation failed ({t_cnt}/{c_cnt}/{i_cnt}): {'; '.join(reasons)}"
                )

            marker_affected = stage2_results[idx_marker_insert].affected_row_count
            if type(marker_affected) is not int or marker_affected != 1:
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): unexpected affected_row_count={marker_affected!r} "
                    "recording schema version 7."
                )

            self._assert_metadata_query_cols(
                stage2_results[idx_marker_select],
                _EXPECTED_SCHEMA_MIGRATIONS_COLS,
                "Stage 2 post-init schema_migrations",
                in_tx=True,
            )
            post_cls = classify_observed_schema(
                master_rows=post_master,
                table_xinfo_map=post_xinfo,
                index_list_map=post_idx_list,
                index_xinfo_map=post_idx_xinfo,
                fk_list_map=post_fk,
                migration_rows=stage2_results[idx_marker_select].fetchall(),
                temp_master_rows=post_temp,
            )
            if post_cls.state != SchemaProfileState.EXACT_APPLICATION_V7:
                raise SchemaMigrationError(
                    f"Pre-COMMIT final schema classification failed: {post_cls.state.value} "
                    f"({'; '.join(post_cls.reasons)})"
                )

            if _extra_pre_commit_validator is not None:
                _extra_pre_commit_validator(captured_stage1 + stage2_results)

        self._assert_pinned_synthetic_transport()
        try:
            self.client.execute_staged_transaction(
                preflight_statements=preflight_stmts,
                preflight_validator=_stage1_validate,
                post_mutation_validator=_stage2_validate,
            )
        except TursoAmbiguousTransactionError:
            self._ambiguous_migration_state = True
            self.client._synthetic_unknown_halted = True
            pinned = getattr(self, "_pinned_synthetic_transport", None)
            if pinned is not None:
                try:
                    _HALTED_SYNTHETIC_TRANSPORTS.add(pinned)
                except TypeError:
                    pass
            raise

        return {
            "status": "UPGRADED_V6_TO_V7",
            "upgraded": True,
            "schema_version": APPLICATION_SCHEMA_V7_VERSION,
            "tables_count": v7_profile.expected_table_count,
            "columns_count": v7_profile.expected_column_count,
            "explicit_indexes_count": v7_profile.expected_explicit_index_count,
        }


    def get_schema_version(self) -> int:
        res = self.client.execute("SELECT MAX(version) AS ver FROM schema_migrations")
        row = res.fetchone()
        return int(row["ver"]) if row and row.get("ver") is not None else 0

    # --- Run Locking & Concurrency ---
    def acquire_run_lock(
        self, worker_id: str, timeout_minutes: int = 15, now: Optional[datetime] = None
    ) -> bool:
        self._assert_writable()
        ref_now = (now or utc_now()).astimezone(timezone.utc)
        now_iso = ref_now.isoformat()
        expires_at = (ref_now + timedelta(minutes=timeout_minutes)).isoformat()

        res = self.client.execute(
            """
            INSERT INTO run_locks (lock_key, worker_id, acquired_at, expires_at, heartbeat_at)
            VALUES ('radar_cron', ?, ?, ?, ?)
            ON CONFLICT(lock_key) DO UPDATE SET
                worker_id = excluded.worker_id,
                acquired_at = excluded.acquired_at,
                expires_at = excluded.expires_at,
                heartbeat_at = excluded.heartbeat_at
            WHERE run_locks.expires_at < ? OR run_locks.worker_id = ?
            """,
            [worker_id, now_iso, expires_at, now_iso, now_iso, worker_id],
        )
        return res.affected_row_count > 0

    def renew_run_lock(self, worker_id: str, extend_minutes: int = 15) -> bool:
        self._assert_writable()
        now = utc_now()
        now_iso = now.isoformat()
        expires_at = (now + timedelta(minutes=extend_minutes)).isoformat()
        res = self.client.execute(
            """
            UPDATE run_locks
            SET expires_at = ?, heartbeat_at = ?
            WHERE lock_key = 'radar_cron' AND worker_id = ? AND expires_at >= ?
            """,
            [expires_at, now_iso, worker_id, now_iso],
        )
        return res.affected_row_count > 0

    def release_run_lock(self, worker_id: str) -> None:
        self._assert_writable()
        self.client.execute(
            "DELETE FROM run_locks WHERE lock_key = 'radar_cron' AND worker_id = ?",
            [worker_id],
        )

    # --- Article Deduplication & Tracking ---
    def is_article_processed(self, article_id: str) -> bool:
        res = self.client.execute(
            "SELECT 1 FROM processed_articles WHERE article_id = ?",
            [article_id],
        )
        return res.fetchone() is not None

    def mark_articles_processed(self, articles: list[Article]) -> None:
        self._assert_writable()
        if not articles:
            return
        now_iso = utc_now().isoformat()
        stmts: list[tuple[str, list[Any]]] = [
            (
                """
                INSERT OR IGNORE INTO processed_articles
                (article_id, canonical_url, title, source, published_at, processed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    a.id,
                    a.canonical_url or a.url,
                    a.title,
                    a.source,
                    a.published_at.isoformat(),
                    now_iso,
                ],
            )
            for a in articles
        ]
        self.client.execute_transaction(stmts)

    # --- Candidate Backlog & Lifecycle Integrity ---
    def save_pending_candidates(self, candidates: list[Article]) -> None:
        """Persist fresh candidates into durable backlog in Turso."""
        self._assert_writable()
        if not candidates:
            return
        now_iso = utc_now().isoformat()
        stmts: list[tuple[str, list[Any]]] = [
            (
                """
                INSERT OR IGNORE INTO candidate_backlog
                (article_id, url, canonical_url, title, source, market, category_hint,
                 snippet, image_url, published_at, discovered_at, status, priority_score)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    a.id,
                    a.url,
                    a.canonical_url,
                    a.title,
                    a.source,
                    a.market.value,
                    a.source_category or a.raw_metadata.get("kind") or "",
                    a.snippet,
                    a.image_url,
                    a.published_at.isoformat(),
                    now_iso,
                    "QUEUED",
                    float(a.raw_metadata.get("priority_score", 0.0)),
                ],
            )
            for a in candidates
        ]
        self.client.execute_transaction(stmts)

    def get_pending_candidates(
        self,
        max_age_hours: int = 24,
        now: Optional[datetime] = None,
        limit: Optional[int] = None,
        min_update_priority: float = 0.0,
    ) -> list[Article]:
        """Retrieve unexpired candidates from backlog that are still awaiting evaluation.
        
        Preserves candidates within max_age_hours, plus high-priority UPDATE candidates regardless of age.
        """
        ref_now = now or utc_now()
        cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
        query = """
            SELECT cb.article_id, cb.url, cb.canonical_url, cb.title, cb.source, cb.market,
                   cb.category_hint, cb.snippet, cb.image_url, cb.published_at, cb.priority_score
            FROM candidate_backlog cb
            LEFT JOIN processed_articles pa ON cb.article_id = pa.article_id
            WHERE cb.status = 'QUEUED'
              AND (cb.published_at >= ? OR (cb.category_hint = 'UPDATE' AND cb.priority_score >= ?))
              AND pa.article_id IS NULL
            ORDER BY cb.priority_score DESC, cb.published_at DESC, cb.article_id ASC
        """
        params: list[Any] = [cutoff, float(min_update_priority)]
        if limit is not None:
            query += " LIMIT ?"
            params.append(int(limit))

        res = self.client.execute(query, params)
        return [
            Article(
                id=r["article_id"],
                title=r["title"],
                url=r["url"],
                canonical_url=r["canonical_url"],
                source=r["source"],
                market=Market(r["market"]),
                published_at=datetime.fromisoformat(r["published_at"]),
                source_category=r["category_hint"] or None,
                image_url=r["image_url"],
                snippet=r["snippet"] or "",
                raw_metadata={"priority_score": float(r["priority_score"]), "from_backlog": True},
            )
            for r in res.fetchall()
        ]

    def mark_candidates_evaluated(self, article_ids: list[str]) -> None:
        """Transition candidates in backlog to EVALUATED status."""
        self._assert_writable()
        if not article_ids:
            return
        stmts: list[tuple[str, list[Any]]] = [
            ("UPDATE candidate_backlog SET status = 'EVALUATED' WHERE article_id = ?", [aid])
            for aid in article_ids
        ]
        self.client.execute_transaction(stmts)

    def expire_stale_backlog_candidates(
        self,
        max_age_hours: int = 24,
        now: Optional[datetime] = None,
        min_update_priority: float = 0.0,
    ) -> int:
        """Transition candidates older than max_age_hours to EXPIRED status, preserving legitimate UPDATEs."""
        self._assert_writable()
        ref_now = now or utc_now()
        cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
        res = self.client.execute(
            """
            UPDATE candidate_backlog
            SET status = 'EXPIRED'
            WHERE status = 'QUEUED'
              AND published_at < ?
              AND (category_hint IS NULL OR category_hint != 'UPDATE' OR priority_score < ?)
            """,
            [cutoff, float(min_update_priority)],
        )
        return res.affected_row_count

    # --- Story Intelligence & Lineage ---
    def get_recent_stories(self, limit: int = 80, days: int = 30) -> list[Story]:
        cutoff = (utc_now() - timedelta(days=days)).isoformat()
        res = self.client.execute(
            """
            SELECT story_id, headline_tr, category, first_seen_at, last_updated_at,
                   article_ids_json, update_count, is_active
            FROM stories
            WHERE last_updated_at >= ?
            ORDER BY last_updated_at DESC
            LIMIT ?
            """,
            [cutoff, limit],
        )
        return [
            Story(
                story_id=r["story_id"],
                headline_tr=r["headline_tr"],
                category=StoryCategory(r["category"]),
                first_seen_at=datetime.fromisoformat(r["first_seen_at"]),
                last_updated_at=datetime.fromisoformat(r["last_updated_at"]),
                article_ids=json.loads(r["article_ids_json"]),
                update_count=int(r["update_count"]),
                is_active=bool(r["is_active"]),
            )
            for r in res.fetchall()
        ]

    def get_story_by_id(self, story_id: str) -> Optional[Story]:
        res = self.client.execute(
            """
            SELECT story_id, headline_tr, category, first_seen_at, last_updated_at,
                   article_ids_json, update_count, is_active
            FROM stories
            WHERE story_id = ?
            """,
            [story_id],
        )
        r = res.fetchone()
        if not r:
            return None
        return Story(
            story_id=r["story_id"],
            headline_tr=r["headline_tr"],
            category=StoryCategory(r["category"]),
            first_seen_at=datetime.fromisoformat(r["first_seen_at"]),
            last_updated_at=datetime.fromisoformat(r["last_updated_at"]),
            article_ids=json.loads(r["article_ids_json"]),
            update_count=int(r["update_count"]),
            is_active=bool(r["is_active"]),
        )

    def record_new_story(self, story: Story, assessment: EditorialAssessment) -> None:
        self._assert_writable()
        now_iso = utc_now().isoformat()
        import uuid
        asm_id = f"ASM-{now_iso[:10]}-{uuid.uuid4().hex[:8]}"

        stmts: list[tuple[str, list[Any]]] = [
            (
                """
                INSERT OR REPLACE INTO stories
                (story_id, headline_tr, category, first_seen_at, last_updated_at,
                 article_ids_json, update_count, is_active)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    story.story_id,
                    story.headline_tr,
                    story.category.value,
                    story.first_seen_at.isoformat(),
                    story.last_updated_at.isoformat(),
                    json.dumps(story.article_ids),
                    story.update_count,
                    1 if story.is_active else 0,
                ],
            ),
            (
                """
                INSERT OR REPLACE INTO editorial_assessments
                (assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
                 caption_idea_tr, why_efso_tr, suggested_format, category, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    asm_id,
                    story.story_id,
                    assessment.kind.value,
                    assessment.score,
                    assessment.headline_tr,
                    assessment.cover_title_tr,
                    assessment.caption_idea_tr,
                    assessment.why_efso_tr,
                    assessment.suggested_format.value,
                    assessment.category.value,
                    now_iso,
                ],
            ),
        ]
        self.client.execute_transaction(stmts)

    def record_story_update(self, update: StoryUpdate, assessment: EditorialAssessment) -> None:
        self._assert_writable()
        now_iso = utc_now().isoformat()
        import uuid
        asm_id = f"ASM-{now_iso[:10]}-{uuid.uuid4().hex[:8]}"

        stmts: list[tuple[str, list[Any]]] = [
            (
                """
                INSERT OR REPLACE INTO story_updates
                (update_id, story_id, development_tr, detected_at, article_ids_json, significance_score)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    update.update_id,
                    update.story_id,
                    update.development_tr,
                    update.detected_at.isoformat(),
                    json.dumps(update.article_ids),
                    update.significance_score,
                ],
            ),
            (
                """
                UPDATE stories
                SET last_updated_at = ?, update_count = update_count + 1
                WHERE story_id = ?
                """,
                [update.detected_at.isoformat(), update.story_id],
            ),
            (
                """
                INSERT OR REPLACE INTO editorial_assessments
                (assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
                 caption_idea_tr, why_efso_tr, suggested_format, category, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    asm_id,
                    update.story_id,
                    assessment.kind.value,
                    assessment.score,
                    assessment.headline_tr,
                    assessment.cover_title_tr,
                    assessment.caption_idea_tr,
                    assessment.why_efso_tr,
                    assessment.suggested_format.value,
                    assessment.category.value,
                    now_iso,
                ],
            ),
        ]
        self.client.execute_transaction(stmts)

    def record_editorial_assessment(self, assessment: EditorialAssessment, story_id: str) -> None:
        self._assert_writable()
        import uuid
        now_iso = utc_now().isoformat()
        asm_id = f"ASM-{now_iso[:10]}-{uuid.uuid4().hex[:8]}"
        self.client.execute(
            """
            INSERT OR REPLACE INTO editorial_assessments
            (assessment_id, story_id, kind, score, headline_tr, cover_title_tr,
             caption_idea_tr, why_efso_tr, suggested_format, category, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                asm_id,
                story_id,
                assessment.kind.value,
                assessment.score,
                assessment.headline_tr,
                assessment.cover_title_tr,
                assessment.caption_idea_tr,
                assessment.why_efso_tr,
                assessment.suggested_format.value,
                assessment.category.value,
                now_iso,
            ],
        )

    def has_story_been_alerted(
        self,
        story_id: str,
        kind: EditorialKind = EditorialKind.NEW,
        development_tr: Optional[str] = None,
    ) -> bool:
        if kind == EditorialKind.NEW:
            res = self.client.execute(
                """
                SELECT 1 FROM notifications
                WHERE story_id = ? AND kind = 'NEW'
                  AND status IN ('SENT', 'HELD_QUIET_HOURS', 'DISPATCHING', 'QUEUED_FOR_DIGEST', 'HELD_FOR_VERIFICATION', 'HELD_FOR_SENSITIVE_REVIEW', 'DELIVERY_UNCERTAIN')
                LIMIT 1
                """,
                [story_id],
            )
            return res.fetchone() is not None
        else:
            if development_tr:
                clean_dev = normalize_text(development_tr)
                res = self.client.execute(
                    "SELECT development_tr FROM story_updates WHERE story_id = ?",
                    [story_id],
                )
                for r in res.fetchall():
                    if normalize_text(r.get("development_tr", "")) == clean_dev:
                        return True
            return False

    # --- Notification Reliability & Lease Management ---
    def claim_notification_for_dispatch(
        self,
        notification_id: str,
        story_id: str,
        kind: EditorialKind,
        headline_tr: str,
        score: int,
        message_text: str,
        worker_id: str,
        lease_seconds: int = 300,
        now: Optional[datetime] = None,
    ) -> bool:
        self._assert_writable()
        if not worker_id or not str(worker_id).strip():
            return False

        ref_now = now or utc_now()
        now_iso = ref_now.isoformat()
        lease_exp = (ref_now + timedelta(seconds=lease_seconds)).isoformat()

        res = self.client.execute(
            """
            SELECT status, lease_worker_id, lease_expires_at
            FROM notifications
            WHERE notification_id = ?
            """,
            [notification_id],
        )
        row = res.fetchone()

        if row and row["status"] not in _CLAIMABLE_NOTIFICATION_STATUSES:
            return False

        res_exec = self.client.execute(
            """
            INSERT INTO notifications
            (notification_id, story_id, kind, channel, sent_at, status,
             message_text, headline_tr, score, lease_worker_id, lease_expires_at)
            VALUES (?, ?, ?, 'TELEGRAM', ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(notification_id) DO UPDATE SET
                status = ?,
                lease_worker_id = excluded.lease_worker_id,
                lease_expires_at = excluded.lease_expires_at
            WHERE notifications.status IN ('PENDING', 'HELD_QUIET_HOURS', 'FAILED')
            """,
            [
                notification_id,
                story_id,
                kind.value,
                now_iso,
                DeliveryStatus.DISPATCHING.value,
                message_text,
                headline_tr,
                score,
                worker_id,
                lease_exp,
                DeliveryStatus.DISPATCHING.value,
            ],
        )
        return res_exec.affected_row_count > 0

    def record_notification(self, record: NotificationRecord) -> None:
        self._assert_writable()
        if getattr(record, "is_preview", False):
            logger.debug("Skipping durable persistence for preview notification %s", record.notification_id)
            return

        delivered_iso = record.sent_at.isoformat() if record.status == DeliveryStatus.SENT else None
        self.client.execute(
            """
            INSERT INTO notifications
            (notification_id, story_id, update_id, kind, channel, sent_at, delivered_at, status,
             message_text, headline_tr, score, error_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(notification_id) DO UPDATE SET
                story_id = excluded.story_id,
                update_id = excluded.update_id,
                kind = excluded.kind,
                channel = excluded.channel,
                sent_at = excluded.sent_at,
                delivered_at = COALESCE(notifications.delivered_at, excluded.delivered_at),
                status = excluded.status,
                message_text = excluded.message_text,
                headline_tr = excluded.headline_tr,
                score = excluded.score,
                error_message = excluded.error_message
            WHERE notifications.status NOT IN ('SENT', 'DELIVERY_UNCERTAIN', 'DISPATCHING')
            """,
            [
                record.notification_id,
                record.story_id,
                record.update_id,
                record.kind.value,
                record.channel,
                record.sent_at.isoformat(),
                delivered_iso,
                record.status.value,
                record.message_text,
                record.headline_tr,
                record.score,
                record.error_message,
            ],
        )

    def mark_notification_delivered(
        self,
        notification_id: str,
        delivered_at: datetime,
        worker_id: Optional[str] = None,
        now: Optional[datetime] = None,
        expected_status: Optional[DeliveryStatus] = None,
    ) -> bool:
        self._assert_writable()
        now_iso = (now or utc_now()).isoformat()
        if worker_id is not None:
            owner = str(worker_id).strip()
            if not owner:
                return False
            if expected_status is not None and expected_status != DeliveryStatus.DISPATCHING:
                return False
            res = self.client.execute(
                """
                UPDATE notifications
                SET status = ?, delivered_at = ?, lease_worker_id = NULL,
                    lease_expires_at = NULL, error_message = NULL
                WHERE notification_id = ?
                  AND status = ?
                  AND lease_worker_id = ?
                  AND lease_expires_at IS NOT NULL
                  AND lease_expires_at > ?
                """,
                [
                    DeliveryStatus.SENT.value,
                    delivered_at.isoformat(),
                    notification_id,
                    DeliveryStatus.DISPATCHING.value,
                    owner,
                    now_iso,
                ],
            )
        else:
            if expected_status is not None:
                if expected_status.value not in _CLAIMABLE_NOTIFICATION_STATUSES:
                    return False
                allowed_statuses = (expected_status.value,)
            else:
                allowed_statuses = _CLAIMABLE_NOTIFICATION_STATUSES
            placeholders = ", ".join("?" for _ in allowed_statuses)
            res = self.client.execute(
                f"""
                UPDATE notifications
                SET status = ?, delivered_at = ?, lease_worker_id = NULL,
                    lease_expires_at = NULL, error_message = NULL
                WHERE notification_id = ?
                  AND status IN ({placeholders})
                  AND lease_worker_id IS NULL
                  AND lease_expires_at IS NULL
                """,
                [DeliveryStatus.SENT.value, delivered_at.isoformat(), notification_id, *allowed_statuses],
            )
        return res.affected_row_count > 0

    def record_notification_failure(
        self,
        notification_id: str,
        error_message: str,
        status: DeliveryStatus = DeliveryStatus.FAILED,
        worker_id: Optional[str] = None,
        now: Optional[datetime] = None,
        expected_status: Optional[DeliveryStatus] = None,
    ) -> bool:
        self._assert_writable()
        if status == DeliveryStatus.SENT:
            raise ValueError("Use mark_notification_delivered() to record confirmed SENT delivery.")

        now_iso = (now or utc_now()).isoformat()
        if worker_id is not None:
            owner = str(worker_id).strip()
            if not owner:
                return False
            if expected_status is not None and expected_status != DeliveryStatus.DISPATCHING:
                return False
            if status == DeliveryStatus.DELIVERY_UNCERTAIN:
                res = self.client.execute(
                    """
                    UPDATE notifications
                    SET status = ?, lease_worker_id = NULL, lease_expires_at = NULL, error_message = ?
                    WHERE notification_id = ?
                      AND status = ?
                      AND lease_worker_id = ?
                      AND lease_expires_at IS NOT NULL
                    """,
                    [
                        status.value,
                        error_message,
                        notification_id,
                        DeliveryStatus.DISPATCHING.value,
                        owner,
                    ],
                )
            else:
                res = self.client.execute(
                    """
                    UPDATE notifications
                    SET status = ?, lease_worker_id = NULL, lease_expires_at = NULL, error_message = ?
                    WHERE notification_id = ?
                      AND status = ?
                      AND lease_worker_id = ?
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at > ?
                    """,
                    [
                        status.value,
                        error_message,
                        notification_id,
                        DeliveryStatus.DISPATCHING.value,
                        owner,
                        now_iso,
                    ],
                )
        else:
            if expected_status is not None:
                if expected_status.value not in _CLAIMABLE_NOTIFICATION_STATUSES:
                    return False
                allowed_statuses = (expected_status.value,)
            else:
                allowed_statuses = _CLAIMABLE_NOTIFICATION_STATUSES
            placeholders = ", ".join("?" for _ in allowed_statuses)
            res = self.client.execute(
                f"""
                UPDATE notifications
                SET status = ?, lease_worker_id = NULL, lease_expires_at = NULL, error_message = ?
                WHERE notification_id = ?
                  AND status IN ({placeholders})
                  AND lease_worker_id IS NULL
                  AND lease_expires_at IS NULL
                """,
                [status.value, error_message, notification_id, *allowed_statuses],
            )
        return res.affected_row_count > 0

    def get_held_notifications(
        self, max_age_hours: Optional[int] = None, now: Optional[datetime] = None
    ) -> list[NotificationRecord]:
        if max_age_hours is not None:
            ref_now = now or utc_now()
            cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'HELD_QUIET_HOURS' AND sent_at >= ?
                ORDER BY sent_at ASC
                """,
                [cutoff],
            )
        else:
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'HELD_QUIET_HOURS'
                ORDER BY sent_at ASC
                """
            )
        return [
            NotificationRecord(
                notification_id=r["notification_id"],
                story_id=r["story_id"],
                update_id=r.get("update_id"),
                kind=EditorialKind(r["kind"]),
                channel=r["channel"],
                sent_at=datetime.fromisoformat(r["sent_at"]),
                status=DeliveryStatus(r["status"]),
                message_text=r["message_text"],
                headline_tr=r["headline_tr"],
                score=int(r["score"]),
                error_message=r.get("error_message"),
            )
            for r in res.fetchall()
        ]

    def expire_stale_held_notifications(
        self, max_age_hours: int, now: Optional[datetime] = None
    ) -> int:
        self._assert_writable()
        ref_now = now or utc_now()
        cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
        res = self.client.execute(
            """
            UPDATE notifications
            SET status = ?, error_message = 'Expired due to exceeding quiet hours hold freshness limit'
            WHERE status = 'HELD_QUIET_HOURS' AND sent_at < ?
            """,
            [DeliveryStatus.EXPIRED_STALE.value, cutoff],
        )
        return res.affected_row_count

    def recover_expired_dispatch_claims(self, now: Optional[datetime] = None) -> int:
        self._assert_writable()
        now_iso = (now or utc_now()).isoformat()
        res = self.client.execute(
            """
            UPDATE notifications
            SET status = ?,
                error_message = 'Dispatch lease expired without confirmation; external delivery effect is uncertain',
                lease_worker_id = NULL,
                lease_expires_at = NULL
            WHERE status = ?
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at <= ?
            """,
            [DeliveryStatus.DELIVERY_UNCERTAIN.value, DeliveryStatus.DISPATCHING.value, now_iso],
        )
        return res.affected_row_count

    # --- Maintenance & Migrations ---
    def purge_expired_records(self, retention_days: int = 35) -> int:
        self._assert_writable()
        cutoff = (utc_now() - timedelta(days=retention_days)).isoformat()
        res = self.client.execute(
            "DELETE FROM processed_articles WHERE processed_at < ?",
            [cutoff],
        )
        return res.affected_row_count

    # --- Editorial Feedback & Calibration ---
    def record_owner_feedback(self, feedback: OwnerFeedback) -> None:
        """Store explicit owner editorial feedback in Turso."""
        self._assert_writable()
        self.client.execute(
            """
            INSERT OR REPLACE INTO owner_feedback
            (feedback_id, story_id, article_id, rating, notes, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                feedback.feedback_id,
                feedback.story_id,
                feedback.article_id,
                feedback.rating.value,
                feedback.notes,
                feedback.created_at.isoformat(),
            ],
        )

    def import_owner_feedback_batch(self, feedbacks: list[OwnerFeedback]) -> int:
        """Atomically and idempotently import a batch of owner feedback records into Turso."""
        self._assert_writable()
        if not feedbacks:
            return 0
        sql = """
        INSERT OR REPLACE INTO owner_feedback
        (feedback_id, story_id, article_id, rating, notes, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """
        statements = [
            (
                sql,
                [
                    fb.feedback_id,
                    fb.story_id,
                    fb.article_id,
                    fb.rating.value,
                    fb.notes,
                    fb.created_at.isoformat(),
                ],
            )
            for fb in feedbacks
        ]
        self.client.execute_transaction(statements)
        return len(feedbacks)

    def get_owner_feedback(self, limit: int = 100) -> list[OwnerFeedback]:
        """Retrieve recorded editorial feedback from Turso ordered by newest first."""
        res = self.client.execute(
            """
            SELECT feedback_id, story_id, article_id, rating, notes, created_at
            FROM owner_feedback
            ORDER BY created_at DESC, feedback_id ASC
            LIMIT ?
            """,
            [limit],
        )
        results: list[OwnerFeedback] = []
        for r in res.fetchall():
            results.append(
                OwnerFeedback(
                    feedback_id=r["feedback_id"],
                    story_id=r.get("story_id"),
                    article_id=r.get("article_id"),
                    rating=OwnerFeedbackRating(r["rating"]),
                    notes=r.get("notes") or "",
                    created_at=datetime.fromisoformat(r["created_at"]),
                )
            )
        return results

    # --- Digest Queue & Verification Hold Persistence ---
    def get_queued_digest_notifications(
        self, max_age_hours: Optional[int] = None, now: Optional[datetime] = None
    ) -> list[NotificationRecord]:
        if max_age_hours is not None:
            ref_now = now or utc_now()
            cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'QUEUED_FOR_DIGEST' AND sent_at >= ?
                ORDER BY score DESC, sent_at ASC, notification_id ASC
                """,
                [cutoff],
            )
        else:
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'QUEUED_FOR_DIGEST'
                ORDER BY score DESC, sent_at ASC, notification_id ASC
                """
            )
        return [
            NotificationRecord(
                notification_id=r["notification_id"],
                story_id=r["story_id"],
                update_id=r.get("update_id"),
                kind=EditorialKind(r["kind"]),
                channel=r["channel"],
                sent_at=datetime.fromisoformat(r["sent_at"]),
                status=DeliveryStatus(r["status"]),
                message_text=r["message_text"],
                headline_tr=r["headline_tr"],
                score=int(r["score"]),
                error_message=r.get("error_message"),
            )
            for r in res.fetchall()
        ]

    def mark_digest_notifications_dispatched(
        self, notification_ids: list[str], delivered_at: datetime
    ) -> int:
        self._assert_writable()
        if not notification_ids:
            return 0
        delivered_iso = delivered_at.isoformat()
        placeholders = ",".join("?" for _ in notification_ids)
        res = self.client.execute(
            f"""
            UPDATE notifications
            SET status = ?, delivered_at = ?, channel = 'TELEGRAM_DIGEST',
                lease_worker_id = NULL, lease_expires_at = NULL, error_message = NULL
            WHERE notification_id IN ({placeholders})
            """,
            [DeliveryStatus.SENT.value, delivered_iso, *notification_ids],
        )
        return res.affected_row_count

    def get_verification_held_notifications(
        self, max_age_hours: Optional[int] = None, now: Optional[datetime] = None
    ) -> list[NotificationRecord]:
        if max_age_hours is not None:
            ref_now = now or utc_now()
            cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'HELD_FOR_VERIFICATION' AND sent_at >= ?
                ORDER BY sent_at ASC, notification_id ASC
                """,
                [cutoff],
            )
        else:
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'HELD_FOR_VERIFICATION'
                ORDER BY sent_at ASC, notification_id ASC
                """
            )
        return [
            NotificationRecord(
                notification_id=r["notification_id"],
                story_id=r["story_id"],
                update_id=r.get("update_id"),
                kind=EditorialKind(r["kind"]),
                channel=r["channel"],
                sent_at=datetime.fromisoformat(r["sent_at"]),
                status=DeliveryStatus(r["status"]),
                message_text=r["message_text"],
                headline_tr=r["headline_tr"],
                score=int(r["score"]),
                error_message=r.get("error_message"),
            )
            for r in res.fetchall()
        ]

    def get_sensitive_review_notifications(
        self, max_age_hours: Optional[int] = None, now: Optional[datetime] = None
    ) -> list[NotificationRecord]:
        if max_age_hours is not None:
            ref_now = now or utc_now()
            cutoff = (ref_now - timedelta(hours=max_age_hours)).isoformat()
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'HELD_FOR_SENSITIVE_REVIEW' AND sent_at >= ?
                ORDER BY sent_at ASC, notification_id ASC
                """,
                [cutoff],
            )
        else:
            res = self.client.execute(
                """
                SELECT notification_id, story_id, update_id, kind, channel, sent_at,
                       status, message_text, headline_tr, score, error_message
                FROM notifications
                WHERE status = 'HELD_FOR_SENSITIVE_REVIEW'
                ORDER BY sent_at ASC, notification_id ASC
                """
            )
        return [
            NotificationRecord(
                notification_id=r["notification_id"],
                story_id=r["story_id"],
                update_id=r.get("update_id"),
                kind=EditorialKind(r["kind"]),
                channel=r["channel"],
                sent_at=datetime.fromisoformat(r["sent_at"]),
                status=DeliveryStatus(r["status"]),
                message_text=r["message_text"],
                headline_tr=r["headline_tr"],
                score=int(r["score"]),
                error_message=r.get("error_message"),
            )
            for r in res.fetchall()
        ]

    def get_daily_sent_message_count(self, now: Optional[datetime] = None) -> int:
        ref_now = (now or utc_now()).astimezone(timezone.utc)
        day_prefix = ref_now.strftime("%Y-%m-%d")
        res = self.client.execute(
            """
            SELECT channel, delivered_at, sent_at, notification_id
            FROM notifications
            WHERE status = 'SENT'
              AND (COALESCE(delivered_at, sent_at) LIKE ?)
            """,
            [f"{day_prefix}%"],
        )
        individual_count = 0
        digest_batches: set[str] = set()
        for r in res.fetchall():
            if r.get("channel") == "TELEGRAM_DIGEST":
                batch_key = r.get("delivered_at") or r.get("sent_at") or ""
                digest_batches.add(str(batch_key))
            else:
                individual_count += 1
        return individual_count + len(digest_batches)

    def get_last_digest_sent_at(self) -> Optional[datetime]:
        res = self.client.execute(
            """
            SELECT COALESCE(delivered_at, sent_at) AS ts
            FROM notifications
            WHERE status = 'SENT' AND channel = 'TELEGRAM_DIGEST'
            ORDER BY COALESCE(delivered_at, sent_at) DESC
            LIMIT 1
            """
        )
        row = res.fetchone()
        if row and row.get("ts"):
            return datetime.fromisoformat(str(row["ts"]))
        return None

    # --- Persistent AI Token & Cost Accounting ---
    def record_ai_usage(
        self,
        usage_id: str,
        run_mode: str,
        model_name: str,
        batch_hash: str,
        candidate_count: int,
        input_tokens: int,
        output_tokens: int,
        estimated_cost_usd: float,
        response_json: Optional[str] = None,
        created_at: Optional[datetime] = None,
    ) -> None:
        self._assert_writable()
        ts_iso = (created_at or utc_now()).isoformat()
        self.client.execute(
            """
            INSERT OR REPLACE INTO ai_usage_ledger
            (usage_id, run_mode, model_name, batch_hash, candidate_count,
             input_tokens, output_tokens, estimated_cost_usd, response_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                usage_id,
                run_mode,
                model_name,
                batch_hash,
                candidate_count,
                input_tokens,
                output_tokens,
                estimated_cost_usd,
                response_json,
                ts_iso,
            ],
        )

    def get_monthly_ai_usage(
        self, year_month_prefix: Optional[str] = None, now: Optional[datetime] = None
    ) -> dict[str, float | int]:
        ref_now = (now or utc_now()).astimezone(timezone.utc)
        ym = year_month_prefix or ref_now.strftime("%Y-%m")
        res = self.client.execute(
            """
            SELECT COUNT(*) AS call_count,
                   COALESCE(SUM(input_tokens), 0) AS input_tokens,
                   COALESCE(SUM(output_tokens), 0) AS output_tokens,
                   COALESCE(SUM(estimated_cost_usd), 0.0) AS total_cost_usd
            FROM ai_usage_ledger
            WHERE created_at LIKE ?
            """,
            [f"{ym}%"],
        )
        row = res.fetchone() or {}
        return {
            "call_count": int(row.get("call_count") or 0),
            "input_tokens": int(row.get("input_tokens") or 0),
            "output_tokens": int(row.get("output_tokens") or 0),
            "total_cost_usd": round(float(row.get("total_cost_usd") or 0.0), 6),
        }

    def get_cached_ai_batch_response(self, batch_hash: str, model_name: str) -> Optional[str]:
        res = self.client.execute(
            """
            SELECT response_json
            FROM ai_usage_ledger
            WHERE batch_hash = ? AND model_name = ? AND response_json IS NOT NULL
            ORDER BY created_at DESC
            LIMIT 1
            """,
            [batch_hash, model_name],
        )
        row = res.fetchone()
        return str(row["response_json"]) if row and row.get("response_json") else None

    # --- Telegram Delivery Outbox & Recipient Lifecycle ---
    def claim_telegram_delivery(
        self,
        delivery_id: str,
        message_key: str,
        recipient_role: str,
        recipient_chat_id: str,
        category: TelegramNotificationCategory,
        payload: Optional[dict[str, Any]] = None,
        max_attempts: int = 1,
    ) -> bool:
        """Atomically acquire a recipient-specific delivery claim before external HTTP dispatch."""
        self._assert_writable()
        now_iso = utc_now().isoformat()
        res = self.client.execute(
            """
            SELECT delivery_id, message_key, recipient_role, recipient_chat_id,
                   category, status, attempt_count, max_attempts
            FROM telegram_delivery_records
            WHERE recipient_chat_id = ? AND message_key = ?
            """,
            [recipient_chat_id, message_key],
        )
        existing = res.fetchone()
        if existing:
            # 1. Reject conflicting identities
            if existing["recipient_role"] != recipient_role:
                raise DeliveryIdentityConflictError(
                    f"Conflicting recipient role for {mask_chat_id(recipient_chat_id)}:{message_key}: "
                    f"existing '{existing['recipient_role']}' vs new '{recipient_role}'"
                )
            if existing["category"] != category.value:
                raise DeliveryIdentityConflictError(
                    f"Conflicting notification category for {mask_chat_id(recipient_chat_id)}:{message_key}: "
                    f"existing '{existing['category']}' vs new '{category.value}'"
                )

            # 2. Block if already SENT, DELIVERY_UNCERTAIN, or in-flight DISPATCHING
            existing_status = DeliveryStatus(existing["status"])
            if existing_status in (
                DeliveryStatus.SENT,
                DeliveryStatus.DELIVERY_UNCERTAIN,
                DeliveryStatus.DISPATCHING,
            ):
                return False

            # 3. Block if max_attempts reached
            if int(existing["attempt_count"]) >= int(existing["max_attempts"]):
                return False

        # 4. Atomic conditional insert or update
        res_exec = self.client.execute(
            """
            INSERT INTO telegram_delivery_records (
                delivery_id, message_key, recipient_role, recipient_chat_id,
                category, status, attempt_count, max_attempts, error_message,
                payload_json, created_at, updated_at, sent_at
            ) VALUES (?, ?, ?, ?, ?, 'DISPATCHING', 1, ?, NULL, ?, ?, ?, NULL)
            ON CONFLICT(recipient_chat_id, message_key) DO UPDATE SET
                status = 'DISPATCHING',
                attempt_count = telegram_delivery_records.attempt_count + 1,
                updated_at = excluded.updated_at
            WHERE telegram_delivery_records.status NOT IN ('SENT', 'DELIVERY_UNCERTAIN', 'DISPATCHING')
              AND telegram_delivery_records.attempt_count < telegram_delivery_records.max_attempts
            """,
            [
                delivery_id,
                message_key,
                recipient_role,
                recipient_chat_id,
                category.value,
                max_attempts,
                json.dumps(payload or {}, ensure_ascii=False),
                now_iso,
                now_iso,
            ],
        )
        return res_exec.affected_row_count > 0

    def record_telegram_delivery(self, delivery: TelegramDeliveryRecord) -> None:
        self._assert_writable()
        # 1. Fetch existing delivery record if any
        res = self.client.execute(
            """
            SELECT delivery_id, message_key, recipient_role, recipient_chat_id,
                   category, status, sent_at, payload_json
            FROM telegram_delivery_records
            WHERE recipient_chat_id = ? AND message_key = ?
            """,
            [delivery.recipient_chat_id, delivery.message_key],
        )
        existing = res.fetchone()
        if existing:
            # Reject conflicting identities
            if existing["recipient_role"] != delivery.recipient_role:
                raise DeliveryIdentityConflictError(
                    f"Conflicting recipient role for {delivery.masked_recipient_chat_id}:{delivery.message_key}: "
                    f"existing '{existing['recipient_role']}' vs new '{delivery.recipient_role}'"
                )
            if existing["category"] != delivery.category.value:
                raise DeliveryIdentityConflictError(
                    f"Conflicting notification category for {delivery.masked_recipient_chat_id}:{delivery.message_key}: "
                    f"existing '{existing['category']}' vs new '{delivery.category.value}'"
                )

            # Legal status transition validation
            existing_status = DeliveryStatus(existing["status"])
            validate_delivery_status_transition(existing_status, delivery.status)

            # Terminal SENT or DELIVERY_UNCERTAIN idempotent replay
            if existing_status == DeliveryStatus.SENT and delivery.status == DeliveryStatus.SENT:
                return
            if existing_status == DeliveryStatus.DELIVERY_UNCERTAIN and delivery.status == DeliveryStatus.DELIVERY_UNCERTAIN:
                return

        # Execute guarded atomic upsert
        self.client.execute(
            """
            INSERT INTO telegram_delivery_records (
                delivery_id, message_key, recipient_role, recipient_chat_id,
                category, status, attempt_count, max_attempts, error_message,
                payload_json, created_at, updated_at, sent_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(recipient_chat_id, message_key) DO UPDATE SET
                status = excluded.status,
                attempt_count = MAX(telegram_delivery_records.attempt_count, excluded.attempt_count),
                error_message = excluded.error_message,
                payload_json = excluded.payload_json,
                updated_at = excluded.updated_at,
                sent_at = COALESCE(telegram_delivery_records.sent_at, excluded.sent_at)
            WHERE telegram_delivery_records.status NOT IN ('SENT', 'DELIVERY_UNCERTAIN')
            """,
            [
                delivery.delivery_id,
                delivery.message_key,
                delivery.recipient_role,
                delivery.recipient_chat_id,
                delivery.category.value,
                delivery.status.value,
                delivery.attempt_count,
                delivery.max_attempts,
                delivery.error_message,
                json.dumps(delivery.payload, ensure_ascii=False),
                delivery.created_at.isoformat(),
                delivery.updated_at.isoformat(),
                delivery.sent_at.isoformat() if delivery.sent_at else None,
            ],
        )

    def get_telegram_delivery(self, recipient_chat_id: str, message_key: str) -> Optional[TelegramDeliveryRecord]:
        res = self.client.execute(
            """
            SELECT delivery_id, message_key, recipient_role, recipient_chat_id,
                   category, status, attempt_count, max_attempts, error_message,
                   payload_json, created_at, updated_at, sent_at
            FROM telegram_delivery_records
            WHERE recipient_chat_id = ? AND message_key = ?
            """,
            [recipient_chat_id, message_key],
        )
        row = res.fetchone()
        if not row:
            return None
        return TelegramDeliveryRecord(
            delivery_id=row["delivery_id"],
            message_key=row["message_key"],
            recipient_role=row["recipient_role"],
            recipient_chat_id=row["recipient_chat_id"],
            category=TelegramNotificationCategory(row["category"]),
            status=DeliveryStatus(row["status"]),
            attempt_count=int(row["attempt_count"]),
            max_attempts=int(row["max_attempts"]),
            error_message=row["error_message"],
            payload=json.loads(row["payload_json"] or "{}"),
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            sent_at=datetime.fromisoformat(row["sent_at"]) if row.get("sent_at") else None,
        )

    def update_telegram_delivery_status(
        self,
        delivery_id: str,
        status: DeliveryStatus,
        error_message: Optional[str] = None,
        sent_at: Optional[datetime] = None,
    ) -> bool:
        self._assert_writable()
        # Fetch existing status first
        res = self.client.execute(
            "SELECT status, sent_at FROM telegram_delivery_records WHERE delivery_id = ?",
            [delivery_id],
        )
        row = res.fetchone()
        if not row:
            return False
        existing_status = DeliveryStatus(row["status"])
        validate_delivery_status_transition(existing_status, status)
        if existing_status == DeliveryStatus.SENT and status == DeliveryStatus.SENT:
            return True
        if existing_status == DeliveryStatus.DELIVERY_UNCERTAIN and status == DeliveryStatus.DELIVERY_UNCERTAIN:
            return True

        now_iso = utc_now().isoformat()
        sent_iso = sent_at.isoformat() if sent_at else (now_iso if status == DeliveryStatus.SENT else None)
        res_upd = self.client.execute(
            """
            UPDATE telegram_delivery_records
            SET status = ?,
                error_message = ?,
                updated_at = ?,
                sent_at = COALESCE(sent_at, ?),
                attempt_count = CASE
                    WHEN status IN ('PENDING', 'HELD_QUIET_HOURS', 'HELD_FOR_VERIFICATION', 'HELD_FOR_SENSITIVE_REVIEW', 'FAILED')
                         AND ? IN ('SENT', 'FAILED', 'DELIVERY_UNCERTAIN') THEN MAX(attempt_count, 1)
                    ELSE attempt_count
                END
            WHERE delivery_id = ?
              AND status NOT IN ('SENT', 'DELIVERY_UNCERTAIN')
            """,
            [status.value, error_message, now_iso, sent_iso, status.value, delivery_id],
        )
        return res_upd.affected_row_count > 0

    def reconcile_uncertain_delivery(
        self,
        delivery_id: str,
        reconciliation_proof: dict[str, Any],
        reconciled_at: Optional[datetime] = None,
        *,
        operator_authorized: bool = False,
        live_mode: bool = False,
    ) -> TelegramDeliveryRecord:
        """Reconcile a DELIVERY_UNCERTAIN record to SENT using operator-supplied evidence metadata.

        NOTE:
        - Production reconciliation for Turso-backed repositories is NOT IMPLEMENTED and is
          unconditionally disabled during Phase 5B.3B.
        - Neither caller-supplied live_mode=False nor operator_authorized=True may override this prohibition.
        - Offline reconciliation testing is isolated to explicitly owned synthetic SQLite fixtures or mock helpers.
        """
        self._assert_writable()
        raise DeliveryStateError(
            "Reconciliation of DELIVERY_UNCERTAIN records on Turso-backed repositories is NOT IMPLEMENTED "
            "and is unconditionally disabled during Phase 5B.3B. Offline reconciliation is restricted "
            "to explicitly owned synthetic SQLite test fixtures."
        )

    def is_digest_delivered_to_recipient(self, recipient_chat_id: str, message_key: str) -> bool:
        res = self.client.execute(
            """
            SELECT 1 FROM telegram_delivery_records
            WHERE recipient_chat_id = ? AND message_key = ? AND status = 'SENT'
            """,
            [recipient_chat_id, message_key],
        )
        return res.fetchone() is not None

    def find_legacy_editorial_delivery(
        self,
        recipient_chat_id: str,
        stable_digest_id: str,
        category: TelegramNotificationCategory = TelegramNotificationCategory.EDITORIAL_DIGEST,
        batch_size: int = 100,
    ) -> Optional[TelegramDeliveryRecord]:
        if batch_size <= 0:
            raise ValueError(f"batch_size must be a positive integer, got {batch_size}")
        last_created_at: Optional[str] = None
        last_delivery_id: Optional[str] = None
        legacy_matches: list[TelegramDeliveryRecord] = []

        while True:
            if last_created_at is None or last_delivery_id is None:
                res = self.client.execute(
                    """
                    SELECT delivery_id, message_key, recipient_role, recipient_chat_id,
                           category, status, attempt_count, max_attempts, error_message,
                           payload_json, created_at, updated_at, sent_at
                    FROM telegram_delivery_records
                    WHERE recipient_chat_id = ? AND category = ?
                    ORDER BY created_at DESC, delivery_id DESC
                    LIMIT ?
                    """,
                    [recipient_chat_id, category.value, batch_size],
                )
            else:
                res = self.client.execute(
                    """
                    SELECT delivery_id, message_key, recipient_role, recipient_chat_id,
                           category, status, attempt_count, max_attempts, error_message,
                           payload_json, created_at, updated_at, sent_at
                    FROM telegram_delivery_records
                    WHERE recipient_chat_id = ? AND category = ?
                      AND (created_at < ? OR (created_at = ? AND delivery_id < ?))
                    ORDER BY created_at DESC, delivery_id DESC
                    LIMIT ?
                    """,
                    [
                        recipient_chat_id,
                        category.value,
                        last_created_at,
                        last_created_at,
                        last_delivery_id,
                        batch_size,
                    ],
                )
            rows = res.fetchall()
            if not rows:
                break

            for row in rows:
                raw_payload = row["payload_json"]
                try:
                    payload = json.loads(raw_payload or "{}")
                    if not isinstance(payload, dict):
                        raise ValueError(f"Payload in delivery record '{row['delivery_id']}' is not a valid JSON object.")
                except Exception as exc:
                    raise ValueError(
                        f"Corrupted delivery record detected for recipient '{mask_chat_id(recipient_chat_id)}': "
                        f"record '{row['delivery_id']}' has unparseable payload_json ({exc})."
                    ) from exc

                rec_stable_id = payload.get("stable_digest_id")
                rec_key = row["message_key"]

                if rec_stable_id == stable_digest_id or rec_key == stable_digest_id:
                    # Exclude modern records with canonical_outbox_key from legacy unkeyed matches
                    if payload.get("canonical_outbox_key") is not None:
                        continue

                    deliv_rec = TelegramDeliveryRecord(
                        delivery_id=row["delivery_id"],
                        message_key=row["message_key"],
                        recipient_role=row["recipient_role"],
                        recipient_chat_id=row["recipient_chat_id"],
                        category=TelegramNotificationCategory(row["category"]),
                        status=DeliveryStatus(row["status"]),
                        attempt_count=int(row["attempt_count"]),
                        max_attempts=int(row["max_attempts"]),
                        error_message=row["error_message"],
                        payload=payload,
                        created_at=datetime.fromisoformat(row["created_at"]),
                        updated_at=datetime.fromisoformat(row["updated_at"]),
                        sent_at=datetime.fromisoformat(row["sent_at"]) if row.get("sent_at") else None,
                    )
                    legacy_matches.append(deliv_rec)

            last_created_at = rows[-1]["created_at"]
            last_delivery_id = rows[-1]["delivery_id"]

            if len(rows) < batch_size:
                break

        if not legacy_matches:
            return None

        # Prioritize blocking legacy records: SENT > DELIVERY_UNCERTAIN > DISPATCHING > PENDING > others
        status_priority = {
            DeliveryStatus.SENT: 1,
            DeliveryStatus.DELIVERY_UNCERTAIN: 2,
            DeliveryStatus.DISPATCHING: 3,
            DeliveryStatus.PENDING: 4,
        }
        legacy_matches.sort(
            key=lambda r: (status_priority.get(r.status, 99), -r.created_at.timestamp())
        )
        return legacy_matches[0]

    def get_pending_telegram_deliveries(self, limit: int = 50) -> list[TelegramDeliveryRecord]:
        res = self.client.execute(
            """
            SELECT delivery_id, message_key, recipient_role, recipient_chat_id,
                   category, status, attempt_count, max_attempts, error_message,
                   payload_json, created_at, updated_at, sent_at
            FROM telegram_delivery_records
            WHERE status IN ('PENDING', 'DISPATCHING')
            ORDER BY created_at ASC
            LIMIT ?
            """,
            [limit],
        )
        records: list[TelegramDeliveryRecord] = []
        for row in res.fetchall():
            records.append(
                TelegramDeliveryRecord(
                    delivery_id=row["delivery_id"],
                    message_key=row["message_key"],
                    recipient_role=row["recipient_role"],
                    recipient_chat_id=row["recipient_chat_id"],
                    category=TelegramNotificationCategory(row["category"]),
                    status=DeliveryStatus(row["status"]),
                    attempt_count=int(row["attempt_count"]),
                    max_attempts=int(row["max_attempts"]),
                    error_message=row["error_message"],
                    payload=json.loads(row["payload_json"] or "{}"),
                    created_at=datetime.fromisoformat(row["created_at"]),
                    updated_at=datetime.fromisoformat(row["updated_at"]),
                    sent_at=datetime.fromisoformat(row["sent_at"]) if row.get("sent_at") else None,
                )
            )
        return records

    # --- Durable Cloud Recovery State ---
    def save_recovery_state(
        self,
        stage: str,
        worker_id: str,
        state_payload: dict[str, Any],
        batch_id: Optional[str] = None,
        last_processed_id: Optional[str] = None,
    ) -> None:
        self._assert_writable()
        now_iso = utc_now().isoformat()
        state_key = f"{stage}::current"
        self.client.execute(
            """
            INSERT INTO durable_recovery_state (
                state_key, stage, worker_id, batch_id, last_processed_id,
                state_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(state_key) DO UPDATE SET
                stage = excluded.stage,
                worker_id = excluded.worker_id,
                batch_id = excluded.batch_id,
                last_processed_id = excluded.last_processed_id,
                state_json = excluded.state_json,
                updated_at = excluded.updated_at
            """,
            [
                state_key,
                stage,
                worker_id,
                batch_id,
                last_processed_id,
                json.dumps(state_payload, ensure_ascii=False),
                now_iso,
                now_iso,
            ],
        )

    def get_recovery_state(self, stage: str) -> Optional[dict[str, Any]]:
        state_key = f"{stage}::current"
        res = self.client.execute(
            """
            SELECT state_key, stage, worker_id, batch_id, last_processed_id,
                   state_json, created_at, updated_at
            FROM durable_recovery_state
            WHERE state_key = ?
            """,
            [state_key],
        )
        row = res.fetchone()
        if not row:
            return None
        return {
            "state_key": row["state_key"],
            "stage": row["stage"],
            "worker_id": row["worker_id"],
            "batch_id": row["batch_id"],
            "last_processed_id": row["last_processed_id"],
            "state_payload": json.loads(row["state_json"] or "{}"),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def clear_recovery_state(self, stage: str) -> None:
        self._assert_writable()
        state_key = f"{stage}::current"
        self.client.execute("DELETE FROM durable_recovery_state WHERE state_key = ?", [state_key])

    # --- At-Most-Once Daily Admin Operational Reports ---
    def record_admin_report(
        self,
        report_date: str,
        worker_id: str,
        status: DeliveryStatus,
        recipient_chat_id: str,
        summary_payload: dict[str, Any],
    ) -> bool:
        self._assert_writable()
        now_iso = utc_now().isoformat()
        res = self.client.execute(
            """
            INSERT OR IGNORE INTO admin_operational_reports (
                report_date, dispatched_at, worker_id, status, recipient_chat_id, summary_json
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                report_date,
                now_iso,
                worker_id,
                status.value,
                recipient_chat_id,
                json.dumps(summary_payload, ensure_ascii=False),
            ],
        )
        return res.affected_row_count > 0

    def has_admin_report_been_dispatched(self, report_date: str) -> bool:
        res = self.client.execute(
            "SELECT 1 FROM admin_operational_reports WHERE report_date = ? AND status = 'SENT'",
            [report_date],
        )
        return res.fetchone() is not None

    # --- Experiment Budget Ledger & Monthly Consumption ---
    def record_budget_usage(
        self,
        period_month: str,
        run_id: str,
        worker_id: str,
        calls_count: int,
        prompt_tokens: int,
        completion_tokens: int,
        total_tokens: int,
        estimated_cost_usd: float,
        timestamp: Optional[datetime] = None,
        record_id: Optional[str] = None,
    ) -> bool:
        self._assert_writable()
        clean_run = run_id.strip()
        rec_id = record_id or f"bud_{period_month}_{clean_run}"
        ts_iso = (timestamp or utc_now()).isoformat()

        res = self.client.execute(
            """
            SELECT record_id, period_month, run_id, worker_id, timestamp, calls_count,
                   prompt_tokens, completion_tokens, total_tokens, estimated_cost_usd
            FROM experiment_budget_history
            WHERE record_id = ?
            """,
            [rec_id],
        )
        existing = res.fetchone()
        if existing:
            is_identical = (
                existing["period_month"] == period_month
                and existing["run_id"] == clean_run
                and existing["worker_id"] == worker_id
                and existing["timestamp"] == ts_iso
                and int(existing["calls_count"]) == int(calls_count)
                and int(existing["prompt_tokens"]) == int(prompt_tokens)
                and int(existing["completion_tokens"]) == int(completion_tokens)
                and int(existing["total_tokens"]) == int(total_tokens)
                and abs(float(existing["estimated_cost_usd"]) - float(estimated_cost_usd)) < 1e-9
            )
            if is_identical:
                return True
            raise BudgetHistoryConflictError(
                f"Conflict in immutable budget event '{rec_id}': existing "
                f"(period={existing['period_month']}, run={existing['run_id']}, worker={existing['worker_id']}, "
                f"ts={existing['timestamp']}, calls={existing['calls_count']}, prompt={existing['prompt_tokens']}, "
                f"cost={existing['estimated_cost_usd']}) vs new "
                f"(period={period_month}, run={clean_run}, worker={worker_id}, ts={ts_iso}, "
                f"calls={calls_count}, prompt={prompt_tokens}, cost={estimated_cost_usd})"
            )

        self.client.execute(
            """
            INSERT INTO experiment_budget_history (
                record_id, period_month, run_id, worker_id, timestamp,
                calls_count, prompt_tokens, completion_tokens, total_tokens,
                estimated_cost_usd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                rec_id,
                period_month,
                clean_run,
                worker_id,
                ts_iso,
                calls_count,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                estimated_cost_usd,
            ],
        )
        return True

    def get_monthly_budget_summary(self, period_month: str) -> dict[str, Any]:
        res = self.client.execute(
            """
            SELECT COUNT(*) AS entry_count,
                   COALESCE(SUM(calls_count), 0) AS total_calls,
                   COALESCE(SUM(prompt_tokens), 0) AS total_prompt_tokens,
                   COALESCE(SUM(completion_tokens), 0) AS total_completion_tokens,
                   COALESCE(SUM(total_tokens), 0) AS total_tokens,
                   COALESCE(SUM(estimated_cost_usd), 0.0) AS total_cost_usd
            FROM experiment_budget_history
            WHERE period_month = ?
            """,
            [period_month],
        )
        row = res.fetchone() or {}
        return {
            "period_month": period_month,
            "entry_count": int(row.get("entry_count") or 0),
            "total_calls": int(row.get("total_calls") or 0),
            "total_prompt_tokens": int(row.get("total_prompt_tokens") or 0),
            "total_completion_tokens": int(row.get("total_completion_tokens") or 0),
            "total_tokens": int(row.get("total_tokens") or 0),
            "total_cost_usd": round(float(row.get("total_cost_usd") or 0.0), 6),
        }

    def get_budget_record(self, record_id: str) -> Optional[dict[str, Any]]:
        res = self.client.execute(
            """
            SELECT record_id, period_month, run_id, worker_id, timestamp,
                   calls_count, prompt_tokens, completion_tokens, total_tokens,
                   estimated_cost_usd
            FROM experiment_budget_history
            WHERE record_id = ?
            """,
            [record_id],
        )
        row = res.fetchone()
        if not row:
            return None
        return {
            "record_id": row["record_id"],
            "period_month": row["period_month"],
            "run_id": row["run_id"],
            "worker_id": row["worker_id"],
            "timestamp": row["timestamp"],
            "calls_count": int(row["calls_count"]),
            "prompt_tokens": int(row["prompt_tokens"]),
            "completion_tokens": int(row["completion_tokens"]),
            "total_tokens": int(row["total_tokens"]),
            "estimated_cost_usd": float(row["estimated_cost_usd"]),
        }

    # --- Scheduled Cloud Execution Audit History ---
    def record_scheduled_execution_start(
        self,
        run_id: str,
        run_type: str,
        worker_id: str,
        started_at: Optional[datetime] = None,
    ) -> None:
        self._assert_writable()
        start_iso = (started_at or utc_now()).isoformat()
        self.client.execute(
            """
            INSERT OR REPLACE INTO scheduled_execution_history (
                run_id, run_type, worker_id, started_at, status
            ) VALUES (?, ?, ?, ?, 'RUNNING')
            """,
            [run_id, run_type, worker_id, start_iso],
        )

    def record_scheduled_execution_finish(
        self,
        run_id: str,
        status: str,
        articles_collected: int = 0,
        candidates_evaluated: int = 0,
        notifications_dispatched: int = 0,
        error_message: Optional[str] = None,
        finished_at: Optional[datetime] = None,
    ) -> None:
        self._assert_writable()
        fin_iso = (finished_at or utc_now()).isoformat()
        self.client.execute(
            """
            UPDATE scheduled_execution_history
            SET finished_at = ?,
                status = ?,
                articles_collected = ?,
                candidates_evaluated = ?,
                notifications_dispatched = ?,
                error_message = ?
            WHERE run_id = ?
            """,
            [
                fin_iso,
                status,
                articles_collected,
                candidates_evaluated,
                notifications_dispatched,
                error_message,
                run_id,
            ],
        )

    def get_scheduled_execution(self, run_id: str) -> Optional[dict[str, Any]]:
        res = self.client.execute(
            """
            SELECT run_id, run_type, worker_id, started_at, finished_at,
                   status, articles_collected, candidates_evaluated,
                   notifications_dispatched, error_message
            FROM scheduled_execution_history
            WHERE run_id = ?
            """,
            [run_id],
        )
        row = res.fetchone()
        if not row:
            return None
        return dict(row)





class TursoReadOnlyStateRepository(TursoStateRepository):
    """Turso-backed state repository for strictly non-mutating remote inspection.

    Guarantees:
    - Never executes schema initialization or migrations during construction.
    - Zero outbound SQL requests are sent upon initialization.
    - Strictly rejects any mutating DDL or DML operation with PermissionError.
    - Safe for preflight validation, connection readiness checks, and recovery diagnostics.
    """

    def __init__(
        self,
        database_url: str,
        auth_token: str = "",
        timeout_seconds: float = 15.0,
        transport: Optional[httpx.BaseTransport] = None,
        client: Optional[TursoHTTPClient] = None,
    ):
        super().__init__(
            database_url=database_url,
            auth_token=auth_token,
            timeout_seconds=timeout_seconds,
            transport=transport,
            client=client,
            init_schema=False,
            read_only=True,
        )

    def __repr__(self) -> str:
        client_repr = repr(self.client) if hasattr(self, "client") and self.client else "None"
        return f"TursoReadOnlyStateRepository({client_repr})"
