CREATE TABLE IF NOT EXISTS title_definitions (
    title_id INTEGER PRIMARY KEY,
    title_code TEXT NOT NULL,
    title_name TEXT NOT NULL,
    description TEXT NOT NULL,
    required_norm_count INTEGER NOT NULL CHECK (required_norm_count > 0),
    rule_version TEXT NOT NULL,
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (title_code, rule_version)
);
CREATE TABLE IF NOT EXISTS norm_definitions (
    norm_id INTEGER PRIMARY KEY,
    norm_code TEXT NOT NULL UNIQUE,
    norm_name TEXT NOT NULL,
    description TEXT NOT NULL,
    qualification_rules TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    certification_enabled INTEGER NOT NULL DEFAULT 0 CHECK (certification_enabled IN (0, 1)),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS title_norm_definitions (
    title_id INTEGER NOT NULL REFERENCES title_definitions,
    norm_id INTEGER NOT NULL REFERENCES norm_definitions,
    PRIMARY KEY (title_id, norm_id)
);
CREATE TABLE IF NOT EXISTS norm_pathways (
    norm_id INTEGER NOT NULL REFERENCES norm_definitions,
    pathway_code TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    criteria TEXT NOT NULL,
    approved_model_version TEXT,
    approval_reference TEXT,
    CHECK ((approved_model_version IS NULL) = (approval_reference IS NULL)),
    PRIMARY KEY (norm_id, pathway_code, rule_version)
);
CREATE TABLE IF NOT EXISTS player_norms (
    player_norm_id INTEGER PRIMARY KEY,
    person_key TEXT NOT NULL REFERENCES person,
    norm_id INTEGER NOT NULL REFERENCES norm_definitions,
    qualifying_pathway TEXT NOT NULL,
    earned_season INTEGER NOT NULL CHECK (earned_season >= 1947),
    earned_date TEXT,
    date_precision TEXT NOT NULL CHECK (date_precision IN ('season', 'day')),
    certified_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    rule_version TEXT NOT NULL,
    evidence_reference TEXT NOT NULL,
    certification_status TEXT NOT NULL DEFAULT 'CERTIFIED'
        CHECK (certification_status IN ('CERTIFIED', 'REVOKED')),
    CHECK ((earned_date IS NULL) = (date_precision = 'season')),
    UNIQUE (person_key, norm_id),
    FOREIGN KEY (norm_id, qualifying_pathway, rule_version) REFERENCES norm_pathways
);
CREATE TABLE IF NOT EXISTS player_titles (
    player_title_id INTEGER PRIMARY KEY,
    person_key TEXT NOT NULL REFERENCES person,
    title_id INTEGER NOT NULL REFERENCES title_definitions,
    earned_season INTEGER NOT NULL,
    earned_date TEXT,
    date_precision TEXT NOT NULL CHECK (date_precision IN ('season', 'day')),
    certified_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    rule_version TEXT NOT NULL,
    certification_status TEXT NOT NULL DEFAULT 'CERTIFIED'
        CHECK (certification_status IN ('CERTIFIED', 'REVOKED')),
    CHECK ((earned_date IS NULL) = (date_precision = 'season')),
    UNIQUE (person_key, title_id)
);
CREATE TABLE IF NOT EXISTS norm_evidence (
    evidence_id INTEGER PRIMARY KEY,
    player_norm_id INTEGER NOT NULL REFERENCES player_norms,
    evidence_type TEXT NOT NULL,
    season INTEGER NOT NULL,
    source_name TEXT NOT NULL,
    source_record_id TEXT NOT NULL,
    source_version TEXT NOT NULL,
    evidence_payload TEXT NOT NULL,
    evidence_hash TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS title_norm_evidence (
    player_title_id INTEGER NOT NULL REFERENCES player_titles,
    player_norm_id INTEGER NOT NULL REFERENCES player_norms,
    PRIMARY KEY (player_title_id, player_norm_id)
);
CREATE TABLE IF NOT EXISTS certification_audit (
    event_id INTEGER PRIMARY KEY,
    event_type TEXT NOT NULL,
    previous_values TEXT,
    revised_values TEXT,
    reason TEXT NOT NULL,
    responsible_actor TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
