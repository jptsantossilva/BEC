"""Ordered migration registry.

PR 2 introduces only the framework baseline. Exchange-aware schema migrations
are intentionally added by PR 3.
"""

from __future__ import annotations

import sqlite3

from bec.db.backtesting_schema import (
    apply_exchange_backtesting_schema,
    apply_kraken_backtesting_defaults,
    validate_exchange_backtesting_schema,
    validate_kraken_backtesting_defaults,
)
from bec.db.backtesting_context_schema import (
    apply_backtesting_context_schema,
    validate_backtesting_context_schema,
)
from bec.db.bitcoin_cycle_schema import create_bitcoin_cycle_history, create_bitcoin_macro_history
from bec.db.exchange_schema import (
    apply_exchange_aware_schema,
    register_kraken_public_exchange,
    validate_exchange_aware_schema,
)
from bec.db.migrations.core import Migration, MigrationKind
from bec.db.live_execution_schema import (
    apply_live_execution_schema,
    validate_live_execution_schema,
)
from bec.db.order_fills_schema import (
    apply_durable_order_fills_schema,
    validate_durable_order_fills_schema,
)
from bec.db.okx_configuration_schema import (
    apply_okx_display_name,
    apply_okx_configuration_schema,
    validate_okx_display_name,
    validate_okx_configuration_schema,
)
from bec.db.okx_demo_execution_schema import (
    apply_okx_demo_execution_schema,
    validate_okx_demo_execution_schema,
)
from bec.db.okx_production_schema import (
    apply_retire_okx_demo,
    validate_retire_okx_demo,
)


def _framework_baseline(connection: sqlite3.Connection) -> None:
    # The tracking table and its index are bootstrapped by the framework before
    # migrations are evaluated. This marker establishes the first code version.
    del connection


def _exchange_aware_schema(connection: sqlite3.Connection) -> None:
    apply_exchange_aware_schema(connection, upgraded_install=True)


def _kraken_public_exchange(connection: sqlite3.Connection) -> None:
    register_kraken_public_exchange(connection)


def _validate_kraken_public_exchange(connection: sqlite3.Connection) -> None:
    row = connection.execute(
        "SELECT Name, Trading_Mode FROM Exchanges WHERE Code='kraken'"
    ).fetchone()
    if row != ("Kraken", "spot"):
        raise ValueError("Kraken public exchange metadata is missing or unsafe")


def _exchange_specific_backtesting(connection: sqlite3.Connection) -> None:
    apply_exchange_backtesting_schema(connection)


def _kraken_backtesting_defaults(connection: sqlite3.Connection) -> None:
    apply_kraken_backtesting_defaults(connection)


def _gated_kraken_live_execution(connection: sqlite3.Connection) -> None:
    apply_live_execution_schema(connection)


def _durable_order_fills(connection: sqlite3.Connection) -> None:
    apply_durable_order_fills_schema(connection)


def _okx_configuration(connection: sqlite3.Connection) -> None:
    apply_okx_configuration_schema(connection)


def _backtesting_context(connection: sqlite3.Connection) -> None:
    apply_backtesting_context_schema(connection)


def _okx_demo_execution(connection: sqlite3.Connection) -> None:
    apply_okx_demo_execution_schema(connection)


def _repair_backtesting_exchange_context(connection: sqlite3.Connection) -> None:
    apply_backtesting_context_schema(connection)


def _okx_display_name(connection: sqlite3.Connection) -> None:
    apply_okx_display_name(connection)


def _retire_okx_demo(connection: sqlite3.Connection) -> None:
    apply_retire_okx_demo(connection)


MIGRATIONS = (
    Migration(
        version=1,
        name="migration_framework_baseline",
        kind=MigrationKind.ADDITIVE,
        apply=_framework_baseline,
        signature="bec-migrations-v1",
    ),
    Migration(
        version=2,
        name="exchange_aware_schema",
        kind=MigrationKind.REBUILD,
        apply=_exchange_aware_schema,
        validate=validate_exchange_aware_schema,
        signature="bec-exchange-aware-schema-v1",
    ),
    Migration(
        version=3,
        name="kraken_public_exchange",
        kind=MigrationKind.ADDITIVE,
        apply=_kraken_public_exchange,
        validate=_validate_kraken_public_exchange,
        signature="bec-kraken-public-exchange-v1",
    ),
    Migration(
        version=4,
        name="exchange_specific_backtesting",
        kind=MigrationKind.ADDITIVE,
        apply=_exchange_specific_backtesting,
        validate=validate_exchange_backtesting_schema,
        signature="bec-exchange-specific-backtesting-v1",
    ),
    Migration(
        version=5,
        name="kraken_backtesting_defaults",
        kind=MigrationKind.ADDITIVE,
        apply=_kraken_backtesting_defaults,
        validate=validate_kraken_backtesting_defaults,
        signature="bec-kraken-backtesting-defaults-v1",
    ),
    Migration(
        version=6,
        name="gated_kraken_live_execution",
        kind=MigrationKind.ADDITIVE,
        apply=_gated_kraken_live_execution,
        validate=validate_live_execution_schema,
        signature="bec-gated-kraken-live-execution-v1",
    ),
    Migration(
        version=7,
        name="durable_order_fills",
        kind=MigrationKind.ADDITIVE,
        apply=_durable_order_fills,
        validate=validate_durable_order_fills_schema,
        signature="bec-durable-order-fills-v1",
    ),
    Migration(
        version=8,
        name="okx_configuration",
        kind=MigrationKind.ADDITIVE,
        apply=_okx_configuration,
        validate=validate_okx_configuration_schema,
        signature="bec-okx-configuration-v1",
        validate_new_database=False,
    ),
    Migration(
        version=9,
        name="backtesting_exchange_context",
        kind=MigrationKind.ADDITIVE,
        apply=_backtesting_context,
        validate=validate_backtesting_context_schema,
        signature="bec-backtesting-exchange-context-v1",
    ),
    Migration(
        version=10,
        name="okx_demo_execution",
        kind=MigrationKind.ADDITIVE,
        apply=_okx_demo_execution,
        validate=validate_okx_demo_execution_schema,
        signature="bec-okx-demo-execution-v1",
        validate_new_database=False,
    ),
    Migration(
        version=11,
        name="repair_backtesting_exchange_context",
        kind=MigrationKind.ADDITIVE,
        apply=_repair_backtesting_exchange_context,
        validate=validate_backtesting_context_schema,
        signature="bec-repair-backtesting-exchange-context-v1",
    ),
    Migration(
        version=12,
        name="okx_display_name",
        kind=MigrationKind.ADDITIVE,
        apply=_okx_display_name,
        validate=validate_okx_display_name,
        signature="bec-okx-display-name-v1",
    ),
    Migration(
        version=13,
        name="retire_okx_demo",
        kind=MigrationKind.ADDITIVE,
        apply=_retire_okx_demo,
        validate=validate_retire_okx_demo,
        signature="bec-retire-okx-demo-v1",
    ),
    Migration(
        version=14,
        name="bitcoin_cycle_history",
        kind=MigrationKind.ADDITIVE,
        apply=create_bitcoin_cycle_history,
        signature="bec-bitcoin-cycle-history-v1",
    ),
    Migration(
        version=15,
        name="bitcoin_macro_history",
        kind=MigrationKind.ADDITIVE,
        apply=create_bitcoin_macro_history,
        signature="bec-bitcoin-macro-history-v1",
    ),
)
