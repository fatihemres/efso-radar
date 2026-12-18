"""Official Turso (libSQL) HTTP Hrana v2 pipeline client.

Implements parameter serialization, URL normalization, batched execution,
read-only query safety, and type mapping over Turso's /v2/pipeline endpoint.
Requires zero C-extensions or external platform-dependent binaries.
"""
from __future__ import annotations

import base64
import logging
import math
import re
from typing import Any, Callable, Optional
from urllib.parse import urlparse
import httpx

logger = logging.getLogger("efso-radar.repository.turso_client")

ALLOWED_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "[::1]"})


class TursoClientError(Exception):
    """Raised when Turso libSQL HTTP API returns an error or fails."""
    pass


class TursoAmbiguousTransactionError(TursoClientError):
    """Raised when a Turso multi-statement transaction commit outcome is ambiguous (UNKNOWN)."""
    pass


def _format_http_status_error(status_code: int) -> str:
    """Format safe HTTP status error without untrusted response body content."""
    categories = {
        400: "Bad Request",
        401: "Unauthorized / Authentication Failed",
        403: "Forbidden / Insufficient Permissions",
        404: "Endpoint Not Found",
        408: "Request Timeout",
        429: "Rate Limit Exceeded",
        500: "Internal Server Error",
        502: "Bad Gateway",
        503: "Service Unavailable",
        504: "Gateway Timeout",
    }
    category = categories.get(status_code, "HTTP Error")
    return f"Turso API returned HTTP status {status_code} ({category})."


SAFE_HRANA_ERROR_CATEGORIES: dict[str, str] = {
    "SQLITE_ERROR": "Generic SQL execution failure",
    "SQLITE_BUSY": "Database engine is busy or locked",
    "SQLITE_LOCKED": "Database table is locked",
    "SQLITE_NOMEM": "A malloc has failed",
    "SQLITE_READONLY": "Attempt to write a readonly database",
    "SQLITE_IOERR": "Disk I/O error occurred",
    "SQLITE_CORRUPT": "Database disk image is malformed",
    "SQLITE_NOTFOUND": "Unknown opcode or table not found",
    "SQLITE_FULL": "Insertion failed because database is full",
    "SQLITE_CANTOPEN": "Unable to open the database file",
    "SQLITE_PROTOCOL": "Database lock protocol error",
    "SQLITE_SCHEMA": "Database schema has changed",
    "SQLITE_TOOBIG": "String or BLOB exceeds size limit",
    "SQLITE_CONSTRAINT": "Abort due to constraint violation",
    "SQLITE_MISMATCH": "Data type mismatch",
    "SQLITE_MISUSE": "Library used incorrectly",
    "SQLITE_AUTH": "Authorization denied",
    "SQLITE_RANGE": "Column index out of range",
    "SQLITE_NOTADB": "File is not a database",
    "HRANA_ERROR": "Hrana protocol execution error",
}


def _sanitize_hrana_error(raw_code: Any) -> tuple[str, str]:
    """Validate remote error code and return a safe (code, category) pair without untrusted messages."""
    if isinstance(raw_code, str):
        cleaned_code = raw_code.strip().upper()
        if re.fullmatch(r"^[A-Z0-9_]{1,32}$", cleaned_code):
            category = SAFE_HRANA_ERROR_CATEGORIES.get(cleaned_code, "Remote database statement execution failed")
            return cleaned_code, category
    return "UNKNOWN", "Remote database statement execution failed"


def mask_turso_url(url: str) -> str:
    """Return a safely sanitized database URL for logging (no credentials, tokens, arbitrary paths, or query params).

    Guarantees:
    - Never preserves secret-bearing arbitrary URL paths, query parameters, or userinfo.
    - Discards malformed raw input and returns a safe fallback placeholder.
    - Canonicalizes valid endpoints to scheme://hostname[:port]/v2/pipeline.
    """
    if not url or not isinstance(url, str) or not url.strip():
        return "<EMPTY>"
    raw = url.strip()
    try:
        # Strip userinfo before parsing
        if "@" in raw:
            scheme_part, rest = raw.split("://", 1) if "://" in raw else ("https", raw)
            rest = rest.split("@", 1)[1]
            raw = f"{scheme_part}://{rest}"

        if "://" in raw:
            scheme, remainder = raw.split("://", 1)
            scheme = scheme.lower()
        else:
            scheme = "https"
            remainder = raw

        effective_scheme = "https" if scheme in ("libsql", "https") else ("http" if scheme == "http" else None)
        if effective_scheme is None:
            return "<unsupported_scheme_url>"

        parsed = urlparse(f"{effective_scheme}://{remainder}")
        host = (parsed.hostname or "").lower()
        if not host:
            return "<invalid_host_url>"

        port_str = f":{parsed.port}" if parsed.port and parsed.port not in (80, 443) else ""
        formatted_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
        return f"{effective_scheme}://{formatted_host}{port_str}/v2/pipeline"
    except Exception:
        return "<malformed_url>"


def normalize_turso_url(raw_url: str, allow_localhost_http: bool = True) -> str:
    """Normalize and strictly validate Turso database URL to the /v2/pipeline endpoint.

    Guarantees:
    - Rejects empty, whitespace, or malformed URLs.
    - Strictly permits only 'libsql://', 'https://', and 'http://' (for exact loopback hosts only).
    - Prohibits insecure remote 'http://' endpoints, regardless of parameters, substrings, or paths.
    - Prohibits embedded username/password credentials in the URL.
    - Normalizes 'libsql://' to 'https://' and appends '/v2/pipeline'.
    """
    if not raw_url or not isinstance(raw_url, str) or not raw_url.strip():
        raise ValueError("Turso database URL cannot be empty.")

    url = raw_url.strip()

    # Reject embedded userinfo/passwords in URL to prevent credential leakage in logs
    if "@" in url:
        raise ValueError(
            "Turso database URL must not contain embedded username or password credentials. "
            "Supply authentication credentials exclusively via TURSO_AUTH_TOKEN."
        )

    if "://" in url:
        scheme, remainder = url.split("://", 1)
        scheme = scheme.lower()
    else:
        scheme = "https"
        remainder = url

    allowed_schemes = {"libsql", "https", "http"}
    if scheme not in allowed_schemes:
        raise ValueError(
            f"Unsupported Turso URL scheme: '{scheme}'. "
            f"Only 'libsql://' and 'https://' (or 'http://' for localhost) are supported."
        )

    effective_scheme = "https" if scheme == "libsql" else scheme
    parsed = urlparse(f"{effective_scheme}://{remainder}")

    if parsed.username or parsed.password:
        raise ValueError(
            "Turso database URL must not contain embedded username or password credentials. "
            "Supply authentication credentials exclusively via TURSO_AUTH_TOKEN."
        )

    hostname = (parsed.hostname or "").lower()
    if not hostname:
        raise ValueError(f"Invalid Turso database URL: missing hostname in '{mask_turso_url(url)}'.")

    if effective_scheme == "http":
        if hostname not in ALLOWED_LOOPBACK_HOSTS:
            raise ValueError(
                f"Insecure unencrypted HTTP connection to remote Turso host '{hostname}' is prohibited. "
                f"Use 'https://' or 'libsql://'."
            )
        if not allow_localhost_http:
            raise ValueError("Plaintext HTTP connection to localhost is disabled.")

    port_str = f":{parsed.port}" if parsed.port and parsed.port not in (80, 443) else ""
    formatted_host = f"[{hostname}]" if ":" in hostname and not hostname.startswith("[") else hostname
    return f"{effective_scheme}://{formatted_host}{port_str}/v2/pipeline"


def validate_read_only_sql(sql: str) -> None:
    """Strictly validate that an outbound SQL statement is read-only (SELECT, WITH, or allowed PRAGMA).

    Raises ValueError if any DDL, DML, CTE writes, or mutating PRAGMAs are detected.
    """
    if not sql or not isinstance(sql, str) or not sql.strip():
        raise ValueError("SQL query cannot be empty.")

    cleaned = sql.strip()

    # Reject SQL comments to prevent token-splitting evasion
    if "--" in cleaned or "/*" in cleaned or "*/" in cleaned:
        raise ValueError("Preflight query safety violation: SQL comments are prohibited in read-only queries.")

    # Reject multiple statements
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    if ";" in cleaned:
        raise ValueError("Preflight query safety violation: multiple statements are prohibited.")

    # Strip string literals to avoid false positives for keywords inside strings
    no_strings = re.sub(r"'(''|[^'])*'", "'STRING'", cleaned)
    no_strings = re.sub(r'"(""|[^"])*"', '"STRING"', no_strings)
    upper = no_strings.upper()

    # Check allowed starting verbs
    if upper.startswith("PRAGMA"):
        arg_pragmas = {"table_info", "table_xinfo", "index_list", "index_info", "index_xinfo", "foreign_key_list"}
        bare_pragmas = {"collation_list", "database_list", "compile_options", "user_version"}
        m_arg = re.fullmatch(r"PRAGMA\s+(?:main\.)?([A-Z_]+)\s*\(\s*[A-Za-z_][A-Za-z0-9_]*\s*\)", upper, flags=re.IGNORECASE)
        m_bare = re.fullmatch(r"PRAGMA\s+(?:main\.)?([A-Z_]+)", upper, flags=re.IGNORECASE)
        if m_arg and m_arg.group(1).lower() in arg_pragmas:
            return
        if m_bare and m_bare.group(1).lower() in bare_pragmas:
            return
        raise ValueError(
            f"Preflight query safety violation: PRAGMA is not an allowed read-only form: {sql[:40]}"
        )

    if not (upper.startswith("SELECT") or upper.startswith("WITH")):
        raise ValueError(
            f"Preflight query safety violation: query must start with SELECT, WITH, or allowed PRAGMA: {sql[:40]}"
        )

    # Strictly prohibit mutating verbs anywhere in the statement
    prohibited_verbs = {
        "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "REPLACE",
        "ATTACH", "DETACH", "VACUUM", "REINDEX", "UPSERT", "SAVEPOINT",
        "RELEASE", "GRANT", "REVOKE", "PRAGMA", "LOAD_EXTENSION", "BEGIN", "COMMIT",
        "ROLLBACK", "ANALYZE",
    }
    words = set(re.findall(r"\b[A-Za-z_]+\b", upper))
    found_prohibited = words.intersection(prohibited_verbs)
    if found_prohibited:
        raise ValueError(
            f"Preflight query safety violation: query contains prohibited mutating keywords "
            f"{sorted(found_prohibited)}: {sql[:50]}"
        )


def serialize_hrana_arg(val: Any) -> dict[str, Any]:
    """Serialize a Python value into a Hrana/libSQL v2 typed parameter value."""
    if val is None:
        return {"type": "null"}
    elif isinstance(val, bool):
        return {"type": "integer", "value": "1" if val else "0"}
    elif isinstance(val, int):
        return {"type": "integer", "value": str(val)}
    elif isinstance(val, float):
        return {"type": "float", "value": val}
    elif isinstance(val, (bytes, bytearray)):
        return {"type": "blob", "base64": base64.b64encode(val).decode("ascii")}
    else:
        return {"type": "text", "value": str(val)}


MAX_HRANA_RESULT_ROWS: int = 5000
MAX_HRANA_RESPONSE_BYTES: int = 5 * 1024 * 1024  # 5 MB


def deserialize_hrana_value(item: Any) -> Any:
    """Deserialize a Hrana/libSQL v2 value into a native Python object."""
    if not isinstance(item, dict):
        raise TursoClientError(f"Malformed Hrana cell: expected dict, got {type(item).__name__}.")

    val_type = item.get("type")
    if val_type == "null":
        return None
    elif val_type == "integer":
        raw = item.get("value")
        if isinstance(raw, bool) or raw is None or isinstance(raw, float):
            raise TursoClientError("Invalid integer value in Hrana cell.")
        if isinstance(raw, int):
            if -9223372036854775808 <= raw <= 9223372036854775807:
                return raw
            raise TursoClientError("Invalid integer value in Hrana cell.")
        if isinstance(raw, str):
            if re.fullmatch(r"^-?\d+$", raw):
                try:
                    val = int(raw)
                    if -9223372036854775808 <= val <= 9223372036854775807:
                        return val
                except Exception:
                    pass
            raise TursoClientError("Invalid integer value in Hrana cell.")
        raise TursoClientError("Invalid integer value in Hrana cell.")
    elif val_type == "float":
        raw = item.get("value")
        if isinstance(raw, bool) or raw is None:
            raise TursoClientError("Invalid float value in Hrana cell.")
        if isinstance(raw, (int, float)):
            try:
                val = float(raw)
            except (OverflowError, ValueError, TypeError):
                raise TursoClientError("Invalid float value in Hrana cell.") from None
            if math.isnan(val) or math.isinf(val):
                raise TursoClientError("Invalid float value in Hrana cell.")
            return val
        if isinstance(raw, str):
            if re.fullmatch(r"^-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$", raw):
                try:
                    val = float(raw)
                    if not (math.isnan(val) or math.isinf(val)):
                        return val
                except (OverflowError, ValueError, TypeError):
                    pass
            raise TursoClientError("Invalid float value in Hrana cell.")
        raise TursoClientError("Invalid float value in Hrana cell.")
    elif val_type == "text":
        raw = item.get("value")
        if not isinstance(raw, str):
            raise TursoClientError("Invalid text value in Hrana cell.")
        return raw
    elif val_type == "blob":
        raw_b64 = item.get("base64")
        if not isinstance(raw_b64, str):
            raise TursoClientError("Invalid blob value in Hrana cell.")
        try:
            return base64.b64decode(raw_b64)
        except Exception:
            raise TursoClientError("Invalid base64 payload in Hrana blob cell.") from None
    else:
        raise TursoClientError("Unrecognized or unsupported Hrana cell type.")


def _parse_hrana_exec_result(
    res: Any,
    max_rows: int = MAX_HRANA_RESULT_ROWS,
    *,
    strict: bool = False,
) -> TursoQueryResult:
    """Validate and decode a single Hrana execute statement result object."""
    if not isinstance(res, dict):
        raise TursoClientError(f"Malformed statement result: expected dict, got {type(res).__name__}.")

    res_type = res.get("type")
    if res_type == "error":
        err = res.get("error", {})
        valid_code, category = _sanitize_hrana_error(err.get("code") if isinstance(err, dict) else None)
        raise TursoClientError(f"Turso statement execution error ({valid_code}): {category}")

    if res_type != "ok":
        raise TursoClientError("Unexpected statement result type. Expected 'ok'.")

    response_data = res.get("response")
    if not isinstance(response_data, dict):
        raise TursoClientError(f"Malformed statement response: expected dict, got {type(response_data).__name__}.")

    resp_type = response_data.get("type")
    if resp_type != "execute":
        raise TursoClientError("Unexpected statement response type. Expected 'execute'.")

    exec_result = response_data.get("result")
    if not isinstance(exec_result, dict):
        raise TursoClientError(f"Malformed execute result: expected dict, got {type(exec_result).__name__}.")

    raw_cols = exec_result.get("cols")
    if not isinstance(raw_cols, list):
        raise TursoClientError("Missing or invalid 'cols' list in execute result.")

    cols: list[str] = []
    seen_cols_lower: set[str] = set()
    for i, c in enumerate(raw_cols):
        if not isinstance(c, dict) or not isinstance(c.get("name"), str) or not c.get("name"):
            raise TursoClientError(f"Invalid column descriptor at index {i} in Hrana result.")
        col_name = c["name"]
        if strict:
            col_key = col_name.lower()
            if col_key in seen_cols_lower:
                raise TursoClientError("Duplicate column descriptor in Hrana execute result.")
            seen_cols_lower.add(col_key)
        cols.append(col_name)

    raw_rows = exec_result.get("rows")
    if not isinstance(raw_rows, list):
        raise TursoClientError("Missing or invalid 'rows' list in execute result.")

    if len(raw_rows) > max_rows:
        raise TursoClientError(f"Hrana result row count {len(raw_rows)} exceeds maximum limit {max_rows}.")

    parsed_rows: list[dict[str, Any]] = []
    for row_idx, row in enumerate(raw_rows):
        if not isinstance(row, (list, tuple)):
            raise TursoClientError(f"Invalid row format at index {row_idx}: expected list, got {type(row).__name__}.")
        if len(row) != len(cols):
            raise TursoClientError(
                f"Row width mismatch at index {row_idx}: expected {len(cols)} cells, got {len(row)}."
            )
        row_dict = {}
        for col_name, cell in zip(cols, row):
            row_dict[col_name] = deserialize_hrana_value(cell)
        parsed_rows.append(row_dict)

    if strict:
        if "affected_row_count" not in exec_result:
            raise TursoClientError("Missing affected_row_count in Hrana execute result.")
        raw_affected = exec_result["affected_row_count"]
        if type(raw_affected) is not int or raw_affected < 0:
            raise TursoClientError("Invalid affected_row_count in Hrana execute result.")
        affected = raw_affected

        raw_last_id = exec_result.get("last_insert_rowid")
        if raw_last_id is None:
            last_id = None
        elif type(raw_last_id) is int and raw_last_id >= 0:
            last_id = raw_last_id
        elif isinstance(raw_last_id, str) and re.fullmatch(r"\d+", raw_last_id):
            last_id = int(raw_last_id)
        else:
            raise TursoClientError("Invalid last_insert_rowid in Hrana execute result.")
    else:
        affected = exec_result.get("affected_row_count", 0)
        if type(affected) is not int or affected < 0:
            affected = 0
        last_id = exec_result.get("last_insert_rowid")
        if last_id is not None and (type(last_id) is not int or last_id < 0):
            last_id = None

    return TursoQueryResult(cols, parsed_rows, affected, last_id)


class TursoQueryResult:
    """Result of an individual statement execution."""

    def __init__(
        self,
        cols: list[str],
        rows: list[dict[str, Any]],
        affected_row_count: int = 0,
        last_insert_rowid: Optional[int] = None,
    ):
        self.cols = cols
        self.rows = rows
        self.affected_row_count = affected_row_count
        self.last_insert_rowid = last_insert_rowid

    def fetchall(self) -> list[dict[str, Any]]:
        return self.rows

    def fetchone(self) -> Optional[dict[str, Any]]:
        return self.rows[0] if self.rows else None


class TursoHTTPClient:
    """Client for Turso / libSQL over HTTP /v2/pipeline."""

    def __init__(
        self,
        database_url: str,
        auth_token: str = "",
        timeout_seconds: float = 15.0,
        transport: Optional[httpx.BaseTransport] = None,
        read_only: bool = False,
    ):
        self.database_url = database_url
        self.pipeline_url = normalize_turso_url(database_url, allow_localhost_http=True)
        self.masked_url = mask_turso_url(self.pipeline_url)
        self.auth_token = auth_token.strip() if auth_token else ""
        if "\n" in self.auth_token or "\r" in self.auth_token:
            raise ValueError("Turso auth token contains invalid newline characters.")
        self.timeout_seconds = timeout_seconds
        self.transport = transport
        self.read_only = bool(read_only)
        self._client: Optional[httpx.Client] = None
        self._pre_dispatch_guard: Optional[Callable[[httpx.Client, str, bool], None]] = None
        self._synthetic_unknown_halted: bool = False
        self._on_unknown_callback: Optional[Callable[[], None]] = None

    def _trigger_unknown_latch(self) -> None:
        """Mark process-local synthetic session as halted (UNKNOWN) and notify any registered owner."""
        self._synthetic_unknown_halted = True
        if self._on_unknown_callback is not None:
            self._on_unknown_callback()

    def _invoke_pre_dispatch_guard(
        self,
        client: httpx.Client,
        *,
        is_mutating: bool,
        allow_unknown_override: bool = False,
    ) -> None:
        """Enforce UNKNOWN latch and any pinned synthetic transport/endpoint/credential guard before HTTP POST."""
        if is_mutating and self._synthetic_unknown_halted and not allow_unknown_override:
            raise TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): further mutations are prohibited on this session."
            )
        if self._pre_dispatch_guard is not None:
            self._pre_dispatch_guard(client, self.pipeline_url, is_mutating)

    def __repr__(self) -> str:
        ro_flag = ", read_only=True" if self.read_only else ""
        return f"TursoHTTPClient(pipeline_url='{self.masked_url}'{ro_flag})"

    def __enter__(self) -> TursoHTTPClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _get_client(self) -> httpx.Client:
        if self._client is None or self._client.is_closed:
            headers = {
                "Content-Type": "application/json",
            }
            if self.auth_token:
                headers["Authorization"] = f"Bearer {self.auth_token}"
            self._client = httpx.Client(
                headers=headers,
                timeout=self.timeout_seconds,
                transport=self.transport,
            )
        return self._client

    def close(self) -> None:
        if self._client is not None and not self._client.is_closed:
            self._client.close()

    def ping(self) -> bool:
        """Execute non-mutating SELECT 1 to verify remote connectivity."""
        res = self.execute("SELECT 1 AS ping")
        row = res.fetchone()
        return bool(row and row.get("ping") == 1)

    def execute_pipeline(
        self,
        statements: list[tuple[str, list[Any]]],
        max_rows: int = MAX_HRANA_RESULT_ROWS,
    ) -> list[TursoQueryResult]:
        """Execute multiple SQL statements with parameters in a single HTTP pipeline request."""
        if not statements:
            return []

        if self.read_only:
            for sql, _ in statements:
                validate_read_only_sql(sql)

        requests_payload: list[dict[str, Any]] = []
        for sql, args in statements:
            stmt_obj: dict[str, Any] = {"sql": sql.strip()}
            if args:
                stmt_obj["args"] = [serialize_hrana_arg(a) for a in args]
            requests_payload.append({"type": "execute", "stmt": stmt_obj})

        # Add a close operation to signal pipeline completion
        requests_payload.append({"type": "close"})

        is_mutating = False
        for sql, _ in statements:
            try:
                validate_read_only_sql(sql)
            except (PermissionError, ValueError):
                is_mutating = True
                break

        client = self._get_client()
        self._invoke_pre_dispatch_guard(client, is_mutating=is_mutating)
        try:
            resp = client.post(self.pipeline_url, json={"requests": requests_payload})
        except httpx.HTTPError as exc:
            err_type = type(exc).__name__
            if isinstance(exc, httpx.TimeoutException):
                raise TursoClientError(f"HTTP connection to Turso timed out ({err_type}).") from None
            raise TursoClientError(f"HTTP connection to Turso failed ({err_type}).") from None

        if resp.status_code != 200:
            raise TursoClientError(_format_http_status_error(resp.status_code))

        if len(resp.content) > MAX_HRANA_RESPONSE_BYTES:
            raise TursoClientError(
                f"Response payload size {len(resp.content)} bytes exceeds maximum allowed limit {MAX_HRANA_RESPONSE_BYTES}."
            )

        try:
            data = resp.json()
        except Exception as exc:
            err_type = type(exc).__name__
            raise TursoClientError(f"Turso response malformed: invalid JSON payload ({err_type}).") from None

        if not isinstance(data, dict):
            raise TursoClientError("Turso response malformed: response root is not an object.")

        raw_results = data.get("results")
        if not isinstance(raw_results, list):
            raise TursoClientError("Turso response malformed: missing or invalid results list.")

        expected_count = len(statements) + 1
        if len(raw_results) != expected_count:
            raise TursoClientError(
                f"Unexpected pipeline results count: expected {expected_count}, got {len(raw_results)}."
            )

        # Validate close response (last element)
        close_res = raw_results[-1]
        if not isinstance(close_res, dict):
            raise TursoClientError("Malformed pipeline close result: expected dict.")
        if close_res.get("type") == "error":
            err = close_res.get("error", {})
            valid_code, category = _sanitize_hrana_error(err.get("code") if isinstance(err, dict) else None)
            raise TursoClientError(f"Pipeline close error ({valid_code}): {category}")
        if close_res.get("type") != "ok":
            raise TursoClientError("Pipeline close failed with unexpected type. Expected 'ok'.")

        close_resp = close_res.get("response")
        if close_resp is not None:
            if not isinstance(close_resp, dict) or close_resp.get("type") != "close":
                raise TursoClientError("Pipeline close response type mismatch: expected 'close'.")

        strict_parse = self._pre_dispatch_guard is not None
        parsed_results: list[TursoQueryResult] = []
        for res in raw_results[:-1]:
            parsed_results.append(_parse_hrana_exec_result(res, max_rows=max_rows, strict=strict_parse))

        return parsed_results

    def _abort_with_verified_rollback(
        self,
        client: httpx.Client,
        baton: Any,
        original_error: Exception,
        failure_context: str,
        *,
        strict_close: bool = False,
        on_unknown: Optional[Callable[[], None]] = None,
    ) -> None:
        """Send ROLLBACK + close on an active transaction baton and verify strict confirmation.

        Raises:
            TursoAmbiguousTransactionError: If baton is missing, rollback cannot be dispatched safely,
                or ROLLBACK/close cannot be unambiguously verified.
            original_error: Re-raised if and only if ROLLBACK + close are unambiguously confirmed.
        """
        def _fail_unknown(msg: str, cause: Optional[BaseException] = None) -> None:
            self._trigger_unknown_latch()
            if on_unknown is not None:
                on_unknown()
            if cause is not None:
                raise TursoAmbiguousTransactionError(msg) from None
            raise TursoAmbiguousTransactionError(msg)

        if not baton or not isinstance(baton, str) or not baton.strip():
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} but server did not return a valid session baton to verify rollback. "
                "The transaction state is unverified."
            )

        try:
            self._invoke_pre_dispatch_guard(client, is_mutating=False, allow_unknown_override=True)
        except Exception as guard_exc:
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and safe rollback dispatch was blocked ({type(guard_exc).__name__}). "
                "The transaction state is unverified.",
                guard_exc,
            )

        try:
            rb_resp = client.post(
                self.pipeline_url,
                json={"baton": baton, "requests": [{"type": "execute", "stmt": {"sql": "ROLLBACK"}}, {"type": "close"}]},
            )
        except httpx.RequestError as exc:
            err_type = type(exc).__name__
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and rollback network request failed ({err_type}). "
                "The transaction state is unverified.",
                exc,
            )
        except Exception as exc:
            err_type = type(exc).__name__
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and rollback request failed ({err_type}). "
                "The transaction state is unverified.",
                exc,
            )

        if rb_resp.status_code != 200:
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and rollback returned HTTP status {rb_resp.status_code}. "
                "The transaction state is unverified."
            )

        try:
            rb_data = rb_resp.json()
        except Exception as exc:
            err_type = type(exc).__name__
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and rollback response was malformed JSON ({err_type}). "
                "The transaction state is unverified.",
                exc,
            )

        if not isinstance(rb_data, dict):
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and rollback response root is not an object. "
                "The transaction state is unverified."
            )

        rb_results = rb_data.get("results")
        if not isinstance(rb_results, list) or len(rb_results) != 2:
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and rollback result list was missing, truncated, or had extra results. "
                "The transaction state is unverified."
            )

        rb_exec = rb_results[0]
        if not isinstance(rb_exec, dict) or rb_exec.get("type") != "ok":
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and ROLLBACK execution was not confirmed. "
                "The transaction state is unverified."
            )
        try:
            rb_query_result = _parse_hrana_exec_result(rb_exec, strict=strict_close)
        except Exception as exc:
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and ROLLBACK execution response was malformed. "
                "The transaction state is unverified.",
                exc,
            )

        if rb_query_result.cols or rb_query_result.rows:
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and ROLLBACK execution returned unexpected columns or rows. "
                "The transaction state is unverified."
            )

        rb_close = rb_results[1]
        if not isinstance(rb_close, dict) or rb_close.get("type") != "ok":
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and pipeline close was not confirmed. "
                "The transaction state is unverified."
            )
        rb_close_resp = rb_close.get("response")
        if strict_close:
            if not isinstance(rb_close_resp, dict) or rb_close_resp.get("type") != "close":
                _fail_unknown(
                    f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and pipeline close acknowledgment was missing or invalid. "
                    "The transaction state is unverified."
                )
        elif rb_close_resp is not None and (
            not isinstance(rb_close_resp, dict) or rb_close_resp.get("type") != "close"
        ):
            _fail_unknown(
                f"Ambiguous transaction outcome (UNKNOWN): {failure_context} and pipeline close response type was invalid. "
                "The transaction state is unverified."
            )

        if isinstance(original_error, TursoAmbiguousTransactionError):
            self._trigger_unknown_latch()
            if on_unknown is not None:
                on_unknown()
        raise original_error

    def _handle_guarded_begin_error(
        self,
        client: httpx.Client,
        raw_data: dict[str, Any],
        raw_results: list[Any],
        expected_len: int,
    ) -> None:
        """Verify non-contradictory tail and clean close after BEGIN error in guarded/staged transactions."""
        begin_res = raw_results[0]
        err = begin_res.get("error", {})
        valid_code, category = _sanitize_hrana_error(err.get("code") if isinstance(err, dict) else None)

        contradictory_tail = False
        if len(raw_results) > 1:
            if len(raw_results) != expected_len:
                contradictory_tail = True
            else:
                for item in raw_results[1:]:
                    if not isinstance(item, dict) or item.get("type") != "error":
                        contradictory_tail = True
                        break

        baton = raw_data.get("baton")
        if contradictory_tail:
            self._trigger_unknown_latch()
            contradictory_err = TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): contradictory result tail after BEGIN error."
            )
            if isinstance(baton, str) and baton.strip():
                self._abort_with_verified_rollback(
                    client,
                    baton,
                    contradictory_err,
                    "contradictory BEGIN error tail",
                    strict_close=True,
                )
            raise contradictory_err

        if baton is not None:
            if not isinstance(baton, str) or not baton.strip():
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): invalid session baton after BEGIN error."
                )
            try:
                self._invoke_pre_dispatch_guard(client, is_mutating=False, allow_unknown_override=True)
                close_resp = client.post(
                    self.pipeline_url,
                    json={"baton": baton, "requests": [{"type": "close"}]},
                )
                if close_resp.status_code != 200:
                    raise TursoAmbiguousTransactionError(
                        f"HTTP status {close_resp.status_code} closing session after BEGIN error."
                    )
                close_data = close_resp.json()
                if not isinstance(close_data, dict):
                    raise TursoAmbiguousTransactionError("Malformed close payload after BEGIN error.")
                close_results = close_data.get("results")
                if not isinstance(close_results, list) or len(close_results) != 1:
                    raise TursoAmbiguousTransactionError("Invalid close results cardinality after BEGIN error.")
                c0 = close_results[0]
                c0_resp = c0.get("response") if isinstance(c0, dict) else None
                if (
                    not isinstance(c0, dict)
                    or c0.get("type") != "ok"
                    or not isinstance(c0_resp, dict)
                    or c0_resp.get("type") != "close"
                ):
                    raise TursoAmbiguousTransactionError("Pipeline close not confirmed after BEGIN error.")
            except TursoAmbiguousTransactionError:
                self._trigger_unknown_latch()
                raise
            except Exception as exc:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): BEGIN failed and session close could not be verified ({type(exc).__name__})."
                ) from None

        raise TursoClientError(f"Turso transaction BEGIN failed ({valid_code}): {category}")

    def _dispatch_verified_commit_and_close(
        self,
        client: httpx.Client,
        baton: Any,
        *,
        strict_ack: bool,
    ) -> None:
        """Send COMMIT + close on an active transaction baton and verify strict acknowledgment."""
        if not baton or not isinstance(baton, str) or not baton.strip():
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): missing session baton prior to Turso COMMIT."
            )

        try:
            self._invoke_pre_dispatch_guard(client, is_mutating=True)
        except TursoAmbiguousTransactionError:
            self._trigger_unknown_latch()
            raise
        except Exception as guard_exc:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): unsafe Turso COMMIT dispatch blocked ({type(guard_exc).__name__}). "
                "The transaction state is unverified."
            ) from None

        try:
            commit_resp = client.post(
                self.pipeline_url,
                json={"baton": baton, "requests": [{"type": "execute", "stmt": {"sql": "COMMIT"}}, {"type": "close"}]},
            )
        except httpx.RequestError as exc:
            err_type = type(exc).__name__
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): network error during Turso COMMIT ({err_type}). "
                "The transaction may or may not have committed."
            ) from None
        except Exception as exc:
            if strict_ack:
                err_type = type(exc).__name__
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): error during Turso COMMIT ({err_type}). "
                    "The transaction may or may not have committed."
                ) from None
            raise

        if commit_resp.status_code != 200:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): Turso COMMIT returned HTTP status {commit_resp.status_code}. "
                "The transaction may or may not have committed."
            )

        try:
            commit_data = commit_resp.json()
        except Exception as exc:
            err_type = type(exc).__name__
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): malformed JSON in Turso COMMIT response ({err_type}). "
                "The transaction may or may not have committed."
            ) from None

        if not isinstance(commit_data, dict):
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): Turso COMMIT response is not an object. "
                "The transaction may or may not have committed."
            )

        commit_results = commit_data.get("results")
        if not isinstance(commit_results, list) or len(commit_results) == 0 or (strict_ack and len(commit_results) != 2):
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): missing or truncated result list in Turso COMMIT response. "
                "The transaction may or may not have committed."
            )

        commit_first = commit_results[0]
        if not isinstance(commit_first, dict):
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): invalid result format in Turso COMMIT response. "
                "The transaction may or may not have committed."
            )

        commit_type = commit_first.get("type")
        if commit_type == "error":
            err = commit_first.get("error", {})
            valid_code, category = _sanitize_hrana_error(err.get("code") if isinstance(err, dict) else None)
            if strict_ack:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): Turso COMMIT returned remote error ({valid_code}): {category}."
                )
            raise TursoClientError(f"Turso COMMIT failed ({valid_code}): {category}")
        elif commit_type != "ok":
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                "Ambiguous transaction outcome (UNKNOWN): unexpected result type in Turso COMMIT response. "
                "The transaction may or may not have committed."
            )

        if strict_ack:
            try:
                commit_parsed = _parse_hrana_exec_result(commit_first, strict=True)
            except Exception:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): malformed execution result in Turso COMMIT response. "
                    "The transaction may or may not have committed."
                ) from None
            if commit_parsed.cols or commit_parsed.rows:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): Turso COMMIT returned unexpected columns or rows. "
                    "The transaction may or may not have committed."
                )
            commit_close = commit_results[1]
            if not isinstance(commit_close, dict) or commit_close.get("type") != "ok":
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): pipeline close after Turso COMMIT was not confirmed. "
                    "The transaction may or may not have committed."
                )
            close_resp = commit_close.get("response")
            if not isinstance(close_resp, dict) or close_resp.get("type") != "close":
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): missing or invalid close acknowledgment after Turso COMMIT. "
                    "The transaction may or may not have committed."
                )
        else:
            commit_resp_data = commit_first.get("response")
            if (
                not isinstance(commit_resp_data, dict)
                or commit_resp_data.get("type") != "execute"
                or not isinstance(commit_resp_data.get("result"), dict)
            ):
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): missing or malformed execution result in Turso COMMIT response. "
                    "The transaction may or may not have committed."
                )

    def execute_transaction(
        self,
        statements: list[tuple[str, list[Any]]],
        max_rows: int = MAX_HRANA_RESULT_ROWS,
        pre_commit_validator: Optional[Callable[[list[TursoQueryResult]], None]] = None,
    ) -> list[TursoQueryResult]:
        """Execute multiple SQL statements atomically in an explicit transaction over /v2/pipeline."""
        if not statements:
            return []

        if self.read_only:
            raise PermissionError("Transactions are prohibited on a read-only client.")

        requests_payload: list[dict[str, Any]] = [
            {"type": "execute", "stmt": {"sql": "BEGIN"}}
        ]
        for sql, args in statements:
            stmt_obj: dict[str, Any] = {"sql": sql.strip()}
            if args:
                stmt_obj["args"] = [serialize_hrana_arg(a) for a in args]
            requests_payload.append({"type": "execute", "stmt": stmt_obj})

        strict_guarded = (pre_commit_validator is not None) or (self._pre_dispatch_guard is not None)

        client = self._get_client()
        self._invoke_pre_dispatch_guard(client, is_mutating=True)
        try:
            resp = client.post(self.pipeline_url, json={"baton": None, "requests": requests_payload})
        except httpx.HTTPError as exc:
            err_type = type(exc).__name__
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): transport error during guarded transaction ({err_type})."
                ) from None
            if isinstance(exc, httpx.TimeoutException):
                raise TursoClientError(f"HTTP connection to Turso timed out during transaction ({err_type}).") from None
            raise TursoClientError(f"HTTP connection to Turso failed during transaction ({err_type}).") from None
        except Exception as exc:
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): unexpected error during guarded transaction ({type(exc).__name__})."
                ) from None
            raise

        if resp.status_code != 200:
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): {_format_http_status_error(resp.status_code)}"
                )
            raise TursoClientError(_format_http_status_error(resp.status_code))

        try:
            data = resp.json()
        except Exception as exc:
            err_type = type(exc).__name__
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): malformed JSON transaction payload ({err_type})."
                ) from None
            raise TursoClientError(f"Turso transaction response malformed: invalid JSON payload ({err_type}).") from None

        if not isinstance(data, dict):
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError("Ambiguous transaction outcome (UNKNOWN): response root is not an object.")
            raise TursoClientError("Turso transaction response malformed: response root is not an object.")

        baton = data.get("baton")
        raw_results = data.get("results")

        if not isinstance(raw_results, list) or len(raw_results) == 0:
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError("Ambiguous transaction outcome (UNKNOWN): missing result list.")
            raise TursoClientError("Turso transaction response malformed: missing result list.")

        # Validate BEGIN (index 0)
        begin_res = raw_results[0]
        if not isinstance(begin_res, dict):
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError("Ambiguous transaction outcome (UNKNOWN): invalid BEGIN result format.")
            raise TursoClientError("Turso transaction response malformed: invalid BEGIN result format.")
        if begin_res.get("type") == "error":
            if strict_guarded:
                self._handle_guarded_begin_error(client, data, raw_results, len(requests_payload))
            err = begin_res.get("error", {})
            valid_code, category = _sanitize_hrana_error(err.get("code") if isinstance(err, dict) else None)
            if baton:
                try:
                    client.post(
                        self.pipeline_url,
                        json={"baton": baton, "requests": [{"type": "close"}]},
                    )
                except Exception:
                    pass
            raise TursoClientError(f"Turso transaction BEGIN failed ({valid_code}): {category}")
        elif begin_res.get("type") != "ok":
            if strict_guarded:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError("Ambiguous transaction outcome (UNKNOWN): unexpected BEGIN response type.")
            if baton:
                try:
                    client.post(
                        self.pipeline_url,
                        json={"baton": baton, "requests": [{"type": "close"}]},
                    )
                except Exception:
                    pass
            raise TursoClientError("Turso transaction response malformed: unexpected BEGIN response type.")

        if strict_guarded:
            try:
                begin_parsed = _parse_hrana_exec_result(begin_res, strict=True)
            except Exception:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): malformed BEGIN execution result."
                ) from None
            if begin_parsed.cols or begin_parsed.rows:
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): BEGIN returned unexpected columns or rows."
                )
            if not baton or not isinstance(baton, str) or not baton.strip():
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    "Ambiguous transaction outcome (UNKNOWN): missing or invalid session baton after BEGIN."
                )

        # Check if result list length mismatches expected statements
        if len(raw_results) < len(requests_payload) or (strict_guarded and len(raw_results) != len(requests_payload)):
            if strict_guarded:
                self._trigger_unknown_latch()
                self._abort_with_verified_rollback(
                    client,
                    baton,
                    TursoAmbiguousTransactionError(
                        "Ambiguous transaction outcome (UNKNOWN): guarded transaction result count mismatch."
                    ),
                    "result count mismatch",
                    strict_close=True,
                )
            if baton:
                try:
                    client.post(
                        self.pipeline_url,
                        json={"baton": baton, "requests": [{"type": "execute", "stmt": {"sql": "ROLLBACK"}}, {"type": "close"}]},
                    )
                except Exception:
                    pass
            raise TursoClientError("Turso transaction response malformed: truncated result list.")

        # Check for remote statement errors in user statements (index 1 onwards)
        has_statement_error = False
        is_explicit_error_result = False
        error_code = None
        malformed_structure = False

        for res in raw_results[1:]:
            if not isinstance(res, dict):
                has_statement_error = True
                malformed_structure = True
                break
            res_type = res.get("type")
            if res_type == "error":
                has_statement_error = True
                is_explicit_error_result = True
                err = res.get("error", {})
                error_code = err.get("code") if isinstance(err, dict) else None
                break
            elif res_type != "ok":
                has_statement_error = True
                break

        if has_statement_error:
            if is_explicit_error_result:
                valid_code, category = _sanitize_hrana_error(error_code)
                stmt_err: Exception = TursoClientError(
                    f"Turso transaction aborted due to statement error ({valid_code}): {category}"
                )
            elif malformed_structure:
                msg = "Turso transaction response malformed: statement result item is missing or invalid."
                stmt_err = TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {msg}") if strict_guarded else TursoClientError(msg)
            else:
                msg = "Turso transaction aborted due to unexpected statement response type."
                stmt_err = TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {msg}") if strict_guarded else TursoClientError(msg)

            if strict_guarded:
                if not is_explicit_error_result:
                    self._trigger_unknown_latch()
                self._abort_with_verified_rollback(
                    client,
                    baton,
                    stmt_err,
                    "statement execution error" if is_explicit_error_result else "malformed statement result",
                    strict_close=True,
                )
            if baton:
                try:
                    client.post(
                        self.pipeline_url,
                        json={"baton": baton, "requests": [{"type": "execute", "stmt": {"sql": "ROLLBACK"}}, {"type": "close"}]},
                    )
                except Exception as rollback_exc:
                    err_type = type(rollback_exc).__name__
                    logger.warning("Turso transaction rollback failed (%s).", err_type)
            raise stmt_err

        # Validate and parse all user statement results BEFORE issuing COMMIT
        parsed_results: list[TursoQueryResult] = []
        validation_error: Optional[TursoClientError] = None

        for res in raw_results[1:]:
            try:
                parsed_results.append(_parse_hrana_exec_result(res, max_rows=max_rows, strict=strict_guarded))
            except TursoClientError as exc:
                validation_error = exc
                break

        if validation_error is not None:
            abort_exc: Exception = validation_error
            if strict_guarded:
                self._trigger_unknown_latch()
                abort_exc = TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): {validation_error}"
                )
            self._abort_with_verified_rollback(
                client,
                baton,
                abort_exc,
                "statement validation failed",
                strict_close=strict_guarded,
            )

        if pre_commit_validator is not None:
            try:
                pre_commit_validator(parsed_results)
            except Exception as exc:
                self._abort_with_verified_rollback(
                    client,
                    baton,
                    exc,
                    "pre-COMMIT validation failed",
                    strict_close=True,
                )

        # Enforce that session baton exists for multi-statement transaction
        if not baton:
            raise TursoClientError("Turso transaction protocol error: server did not return a session baton for transaction.")

        self._dispatch_verified_commit_and_close(client, baton, strict_ack=strict_guarded)
        return parsed_results

    def execute_staged_transaction(
        self,
        *,
        preflight_statements: list[tuple[str, list[Any]]],
        preflight_validator: Callable[[list[TursoQueryResult]], list[tuple[str, list[Any]]]],
        post_mutation_validator: Optional[Callable[[list[TursoQueryResult]], None]] = None,
        max_rows: int = MAX_HRANA_RESULT_ROWS,
    ) -> list[TursoQueryResult]:
        """Execute a two-stage interactive transaction validating preflight BEFORE any mutation SQL is sent.

        Stage 1 opens BEGIN + read-only preflight queries (zero DDL/DML dispatched).
        Only if preflight_validator returns non-empty mutation_statements is Stage 2 dispatched on the same baton.
        Stage 3 validates strict COMMIT + close acknowledgments, latching UNKNOWN on any ambiguity.
        """
        if self.read_only:
            raise PermissionError("Transactions are prohibited on a read-only client.")
        if not preflight_statements:
            raise ValueError("execute_staged_transaction requires non-empty preflight_statements.")
        for sql, _ in preflight_statements:
            validate_read_only_sql(sql)

        def _build_requests(stmts: list[tuple[str, list[Any]]], *, include_begin: bool) -> list[dict[str, Any]]:
            reqs: list[dict[str, Any]] = []
            if include_begin:
                reqs.append({"type": "execute", "stmt": {"sql": "BEGIN"}})
            for sql, args in stmts:
                stmt_obj: dict[str, Any] = {"sql": sql.strip()}
                if args:
                    stmt_obj["args"] = [serialize_hrana_arg(a) for a in args]
                reqs.append({"type": "execute", "stmt": stmt_obj})
            return reqs

        def _validate_stage_response(
            stage_label: str,
            raw_data: Any,
            expected_user_count: int,
            *,
            expect_begin: bool,
            active_baton: Any = None,
        ) -> tuple[str, list[TursoQueryResult]]:
            if not isinstance(raw_data, dict):
                self._trigger_unknown_latch()
                if active_baton:
                    self._abort_with_verified_rollback(
                        client,
                        active_baton,
                        TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {stage_label} response root is not an object."),
                        f"{stage_label} malformed response",
                        strict_close=True,
                    )
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): {stage_label} response root is not an object."
                )

            raw_results = raw_data.get("results")
            if not isinstance(raw_results, list) or len(raw_results) == 0:
                self._trigger_unknown_latch()
                rb_baton = raw_data.get("baton") if isinstance(raw_data.get("baton"), str) and raw_data["baton"].strip() else active_baton
                if rb_baton:
                    self._abort_with_verified_rollback(
                        client,
                        rb_baton,
                        TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {stage_label} missing result list."),
                        f"{stage_label} missing result list",
                        strict_close=True,
                    )
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): {stage_label} missing result list."
                )

            offset = 0
            if expect_begin:
                begin_res = raw_results[0]
                if not isinstance(begin_res, dict):
                    self._trigger_unknown_latch()
                    raise TursoAmbiguousTransactionError(
                        "Ambiguous transaction outcome (UNKNOWN): invalid BEGIN result format."
                    )
                if begin_res.get("type") == "error":
                    self._handle_guarded_begin_error(
                        client,
                        raw_data,
                        raw_results,
                        expected_user_count + 1,
                    )
                if begin_res.get("type") != "ok":
                    self._trigger_unknown_latch()
                    raise TursoAmbiguousTransactionError(
                        "Ambiguous transaction outcome (UNKNOWN): unexpected BEGIN response type."
                    )
                try:
                    begin_parsed = _parse_hrana_exec_result(begin_res, strict=True)
                except Exception:
                    self._trigger_unknown_latch()
                    raise TursoAmbiguousTransactionError(
                        "Ambiguous transaction outcome (UNKNOWN): malformed BEGIN execution result."
                    ) from None
                if begin_parsed.cols or begin_parsed.rows:
                    self._trigger_unknown_latch()
                    raise TursoAmbiguousTransactionError(
                        "Ambiguous transaction outcome (UNKNOWN): BEGIN returned unexpected columns or rows."
                    )
                out_baton = raw_data.get("baton")
                offset = 1
            else:
                # Stage 2 must explicitly echo a valid baton rather than silently reusing Stage 1's baton
                out_baton = raw_data.get("baton")

            if not out_baton or not isinstance(out_baton, str) or not out_baton.strip():
                self._trigger_unknown_latch()
                raise TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): {stage_label} did not return a valid session baton."
                )

            expected_len = expected_user_count + offset
            if len(raw_results) != expected_len:
                self._trigger_unknown_latch()
                self._abort_with_verified_rollback(
                    client,
                    out_baton,
                    TursoAmbiguousTransactionError(
                        f"Ambiguous transaction outcome (UNKNOWN): {stage_label} expected {expected_len} results, got {len(raw_results)}."
                    ),
                    f"{stage_label} result count mismatch",
                    strict_close=True,
                )

            user_raw = raw_results[offset:]
            for res in user_raw:
                if not isinstance(res, dict):
                    self._trigger_unknown_latch()
                    self._abort_with_verified_rollback(
                        client,
                        out_baton,
                        TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {stage_label} non-dict result item."),
                        f"{stage_label} malformed result",
                        strict_close=True,
                    )
                res_type = res.get("type")
                if res_type == "error":
                    err = res.get("error", {})
                    valid_code, category = _sanitize_hrana_error(err.get("code") if isinstance(err, dict) else None)
                    self._abort_with_verified_rollback(
                        client,
                        out_baton,
                        TursoClientError(
                            f"Turso {stage_label} aborted due to statement error ({valid_code}): {category}"
                        ),
                        f"{stage_label} statement error",
                        strict_close=True,
                    )
                elif res_type != "ok":
                    self._trigger_unknown_latch()
                    self._abort_with_verified_rollback(
                        client,
                        out_baton,
                        TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {stage_label} unexpected statement response type."),
                        f"{stage_label} unexpected result type",
                        strict_close=True,
                    )

            parsed: list[TursoQueryResult] = []
            for res in user_raw:
                try:
                    parsed.append(_parse_hrana_exec_result(res, max_rows=max_rows, strict=True))
                except TursoClientError as parse_exc:
                    self._trigger_unknown_latch()
                    self._abort_with_verified_rollback(
                        client,
                        out_baton,
                        TursoAmbiguousTransactionError(f"Ambiguous transaction outcome (UNKNOWN): {parse_exc}"),
                        f"{stage_label} statement parsing failed",
                        strict_close=True,
                    )

            return out_baton, parsed

        # Stage 1: Open transaction with read-only preflight queries BEFORE any DDL/DML dispatch
        client = self._get_client()
        self._invoke_pre_dispatch_guard(client, is_mutating=True)
        try:
            stage1_resp = client.post(
                self.pipeline_url,
                json={"baton": None, "requests": _build_requests(preflight_statements, include_begin=True)},
            )
        except Exception as exc:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): error opening staged transaction ({type(exc).__name__})."
            ) from None

        if stage1_resp.status_code != 200:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): {_format_http_status_error(stage1_resp.status_code)}"
            )

        try:
            stage1_data = stage1_resp.json()
        except Exception as exc:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): malformed Stage 1 JSON ({type(exc).__name__})."
            ) from None

        baton, stage1_parsed = _validate_stage_response(
            "Stage 1 preflight",
            stage1_data,
            len(preflight_statements),
            expect_begin=True,
        )

        # Evaluate starting profile inside active transaction BEFORE any DDL/DML leaves the client
        try:
            mutation_statements = preflight_validator(stage1_parsed)
        except Exception as preflight_exc:
            self._abort_with_verified_rollback(
                client,
                baton,
                preflight_exc,
                "in-transaction starting-profile validation failed",
                strict_close=True,
            )

        if not mutation_statements:
            # Clean verified abort returning no-op (e.g., idempotent ALREADY_V7)
            class _StagedNoopSignal(Exception):
                pass

            try:
                self._abort_with_verified_rollback(
                    client,
                    baton,
                    _StagedNoopSignal(),
                    "staged transaction completed as read-only no-op",
                    strict_close=True,
                )
            except _StagedNoopSignal:
                return []

        # Stage 2: Execute mutations + post-mutation inspection on the SAME verified baton
        try:
            self._invoke_pre_dispatch_guard(client, is_mutating=True)
        except Exception as guard_exc:
            self._abort_with_verified_rollback(
                client,
                baton,
                guard_exc,
                "Stage 2 pre-dispatch guard rejected execution",
                strict_close=True,
            )

        try:
            stage2_resp = client.post(
                self.pipeline_url,
                json={"baton": baton, "requests": _build_requests(mutation_statements, include_begin=False)},
            )
        except Exception as exc:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): Stage 2 mutation request failed ({type(exc).__name__})."
            ) from None

        if stage2_resp.status_code != 200:
            self._trigger_unknown_latch()
            self._abort_with_verified_rollback(
                client,
                baton,
                TursoAmbiguousTransactionError(
                    f"Ambiguous transaction outcome (UNKNOWN): {_format_http_status_error(stage2_resp.status_code)}"
                ),
                "Stage 2 returned non-200 HTTP status",
                strict_close=True,
            )

        try:
            stage2_data = stage2_resp.json()
        except Exception as exc:
            self._trigger_unknown_latch()
            raise TursoAmbiguousTransactionError(
                f"Ambiguous transaction outcome (UNKNOWN): malformed Stage 2 JSON ({type(exc).__name__})."
            ) from None

        baton, stage2_parsed = _validate_stage_response(
            "Stage 2 mutation",
            stage2_data,
            len(mutation_statements),
            expect_begin=False,
            active_baton=baton,
        )

        if post_mutation_validator is not None:
            try:
                post_mutation_validator(stage2_parsed)
            except Exception as post_exc:
                self._abort_with_verified_rollback(
                    client,
                    baton,
                    post_exc,
                    "post-mutation validation failed before COMMIT",
                    strict_close=True,
                )

        # Stage 3: Explicit COMMIT + close with strict ACK verification
        self._dispatch_verified_commit_and_close(client, baton, strict_ack=True)
        return stage2_parsed

    def execute(
        self,
        sql: str,
        args: Optional[list[Any]] = None,
        max_rows: int = MAX_HRANA_RESULT_ROWS,
    ) -> TursoQueryResult:
        """Execute a single SQL statement."""
        if self.read_only:
            validate_read_only_sql(sql)
        results = self.execute_pipeline([(sql, args or [])], max_rows=max_rows)
        return results[0]

    def executescript(self, script: str) -> None:
        """Execute a multi-statement DDL script."""
        if self.read_only:
            raise PermissionError("Multi-statement script execution is prohibited on a read-only client.")
        statements = [s.strip() for s in script.split(";") if s.strip()]
        if not statements:
            return
        pipeline_items = [(s, []) for s in statements]
        self.execute_pipeline(pipeline_items)
