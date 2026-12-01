"""Persistence layer for Efso Radar."""
from efso_radar.repositories.base import StateRepository
from efso_radar.repositories.schema import (
    APPLICATION_SCHEMA_V7_VERSION,
    CURRENT_SCHEMA_VERSION,
    HISTORICAL_SCHEMA_V6_VERSION,
    SchemaMigrationError,
    SchemaPayloadValidationError,
    SchemaProfileError,
    SchemaProfileState,
)
from efso_radar.repositories.sqlite import SqliteStateRepository, SyntheticFixtureOwnership
from efso_radar.repositories.turso import TursoReadOnlyStateRepository, TursoStateRepository
from efso_radar.repositories.turso_client import (
    TursoAmbiguousTransactionError,
    TursoClientError,
    TursoHTTPClient,
    mask_turso_url,
    normalize_turso_url,
    validate_read_only_sql,
)

__all__ = [
    "StateRepository",
    "SqliteStateRepository",
    "SyntheticFixtureOwnership",
    "TursoStateRepository",
    "TursoReadOnlyStateRepository",
    "TursoHTTPClient",
    "TursoClientError",
    "TursoAmbiguousTransactionError",
    "normalize_turso_url",
    "mask_turso_url",
    "validate_read_only_sql",
    "CURRENT_SCHEMA_VERSION",
    "HISTORICAL_SCHEMA_V6_VERSION",
    "APPLICATION_SCHEMA_V7_VERSION",
    "SchemaProfileError",
    "SchemaMigrationError",
    "SchemaPayloadValidationError",
    "SchemaProfileState",
]
