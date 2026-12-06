CREATE TABLE IF NOT EXISTS backtest_runs (
    backtest_run_id TEXT PRIMARY KEY,
    rule_version TEXT NOT NULL,
    source_reference TEXT NOT NULL,
    evaluated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS norm_evaluations (
    evaluation_id INTEGER PRIMARY KEY,
    person_key TEXT NOT NULL,
    norm_code TEXT NOT NULL,
    pathway_code TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    model_version TEXT NOT NULL,
    evaluation_status TEXT NOT NULL CHECK (
        evaluation_status IN ('QUALIFIED', 'NOT_QUALIFIED', 'INSUFFICIENT_DATA')),
    calculated_value TEXT,
    required_value TEXT NOT NULL,
    qualifying_season INTEGER,
    coverage_status TEXT NOT NULL,
    evidence_reference TEXT NOT NULL,
    evaluated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    backtest_run_id TEXT NOT NULL REFERENCES backtest_runs,
    UNIQUE (backtest_run_id, person_key, norm_code, pathway_code)
);
