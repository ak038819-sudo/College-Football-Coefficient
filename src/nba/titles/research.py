"""Initialize a separate SQLite research ledger without any certification tables."""

import json
import sqlite3
from pathlib import Path

from .definitions import VERSION


def open_ledger(path):
    db = sqlite3.connect(path)
    db.execute("PRAGMA foreign_keys = ON")
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if tables - {"backtest_runs", "norm_evaluations"}:
        db.close()
        raise ValueError("Use a dedicated research database")
    db.executescript(Path(__file__).with_suffix(".sql").read_text(encoding="utf-8"))
    return db


def record_run(db, run_id, source, records):
    with db:
        db.execute(
            "INSERT OR IGNORE INTO backtest_runs (backtest_run_id, rule_version, source_reference) VALUES (?, ?, ?)",
            (run_id, VERSION, json.dumps(source, sort_keys=True)),
        )
        db.executemany(
            "INSERT OR IGNORE INTO norm_evaluations (person_key, norm_code, pathway_code, rule_version, "
            "model_version, evaluation_status, calculated_value, required_value, qualifying_season, "
            "coverage_status, evidence_reference, backtest_run_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            records,
        )
