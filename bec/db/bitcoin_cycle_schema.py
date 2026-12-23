"""SQLite schema for the local Bitcoin cycle observation history."""

import sqlite3


def create_bitcoin_cycle_history(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS Onchain_Btc_Cycle_History (
            date TEXT PRIMARY KEY NOT NULL,
            price REAL,
            mvrv REAL,
            puell_multiple REAL,
            lth_sopr_24h REAL,
            sth_mvrv REAL,
            retrieved_at TEXT NOT NULL
        )
        """
    )


def create_bitcoin_macro_history(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS Onchain_Btc_Macro_History (
            date TEXT PRIMARY KEY NOT NULL,
            mvrv_z REAL,
            rhodl_ratio REAL,
            terminal_price REAL,
            market_cap REAL,
            thermo_cap REAL,
            retrieved_at TEXT NOT NULL
        )
        """
    )
