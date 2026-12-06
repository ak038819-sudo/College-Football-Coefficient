"""Transactional certification. The research runner never imports a write API."""

import hashlib
import json
from datetime import date
from pathlib import Path

from .definitions import NORMS, REQUIRED_NORMS, VERSION


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def migrate_titles(db):
    db.executescript(Path(__file__).with_suffix(".sql").read_text(encoding="utf-8"))
    with db:
        db.execute(
            "INSERT OR IGNORE INTO title_definitions "
            "(title_code, title_name, description, required_norm_count, rule_version, active) "
            "VALUES ('GM', 'Grand Master', 'Accumulated individual NBA excellence', ?, ?, 1)",
            (REQUIRED_NORMS, VERSION),
        )
        for code, (name, description, pathways) in NORMS.items():
            db.execute(
                "INSERT OR IGNORE INTO norm_definitions "
                "(norm_code, norm_name, description, qualification_rules, rule_version) "
                "VALUES (?, ?, ?, ?, ?)", (code, name, description, canonical_json(pathways), VERSION),
            )
            norm_id = db.execute(
                "SELECT norm_id FROM norm_definitions WHERE norm_code = ?", (code,)
            ).fetchone()[0]
            db.executemany(
                "INSERT OR IGNORE INTO norm_pathways "
                "(norm_id, pathway_code, rule_version, criteria) VALUES (?, ?, ?, ?)",
                [(norm_id, path, VERSION, criteria) for path, criteria in pathways.items()],
            )
            db.execute(
                "INSERT OR IGNORE INTO title_norm_definitions "
                "SELECT title_id, ? FROM title_definitions WHERE title_code = 'GM' AND rule_version = ?",
                (norm_id, VERSION),
            )


def audit(db, event, actor, reason, previous, revised):
    db.execute(
        "INSERT INTO certification_audit "
        "(event_type, previous_values, revised_values, reason, responsible_actor) VALUES (?, ?, ?, ?, ?)",
        (event, canonical_json(previous), canonical_json(revised), reason, actor),
    )


def approve_pathway(db, norm_code, pathway_code, rule_version, model_version, *,
                    enabled=False, actor="", approval_reference=""):
    """Record explicit owner approval of one rule and model combination."""
    if not enabled or not all(value.strip() for value in (actor, approval_reference, model_version)):
        raise PermissionError("Pathway approval requires an actor, model and approval reference")
    db.execute("BEGIN IMMEDIATE")
    with db:
        row = db.execute(
            "SELECT p.* FROM norm_pathways p JOIN norm_definitions n USING (norm_id) "
            "WHERE n.norm_code = ? AND p.pathway_code = ? AND p.rule_version = ?",
            (norm_code, pathway_code, rule_version),
        ).fetchone()
        if row is None:
            raise ValueError("Unknown norm pathway or rule version")
        previous = dict(row)
        revised = dict(previous, approved_model_version=model_version,
                       approval_reference=approval_reference)
        if previous == revised:
            return
        db.execute(
            "UPDATE norm_pathways SET approved_model_version = ?, approval_reference = ? "
            "WHERE norm_id = ? AND pathway_code = ? AND rule_version = ?",
            (model_version, approval_reference, row["norm_id"], pathway_code, rule_version),
        )
        db.execute("UPDATE norm_definitions SET certification_enabled = 1 WHERE norm_id = ?",
                   (row["norm_id"],))
        audit(db, "APPROVE_PATHWAY", actor, approval_reference, previous, revised)


def certify(db, candidates, *, enabled=False, actor="", review_reference=""):
    """Accept a reviewed batch. A bad candidate rolls back the complete batch."""
    if not enabled or not actor.strip() or not review_reference.strip():
        raise PermissionError("Certification requires explicit authorization and a review reference")
    # A write reservation serializes independent certification workers.
    db.execute("BEGIN IMMEDIATE")
    with db:
        players = set()
        ordered = sorted(candidates, key=lambda row: (
            row["earned_season"], row.get("earned_date") or "", row["pathway_code"]
        ))
        for candidate in ordered:
            _certify_norm(db, candidate, actor, review_reference)
            players.add(candidate["person_key"])
        for person in sorted(players):
            _certify_titles(db, person, actor, review_reference)


def _certify_norm(db, row, actor, review):
    norm = db.execute(
        "SELECT n.norm_id FROM norm_definitions n JOIN norm_pathways p USING (norm_id) "
        "WHERE n.norm_code = ? AND n.certification_enabled = 1 AND p.pathway_code = ? "
        "AND p.rule_version = ? AND p.approved_model_version = ? "
        "AND length(trim(p.approval_reference)) > 0",
        (row["norm_code"], row["pathway_code"], row["rule_version"], row["model_version"]),
    ).fetchone()
    if norm is None or row["evaluation_status"] != "QUALIFIED":
        raise PermissionError("Candidate needs a qualified evaluation and an approved pathway and model")
    evidence = row["evidence"]
    if not evidence or not row["evidence_reference"]:
        raise ValueError("Certification requires reproducible evidence")
    season = row["earned_season"]
    earned_date = row.get("earned_date")
    if earned_date:
        parsed = date.fromisoformat(earned_date)
        if parsed.isoformat() != earned_date or parsed.year not in (season - 1, season):
            raise ValueError("Exact earned date is outside the earned season")
    result = db.execute(
        "INSERT INTO player_norms (person_key, norm_id, qualifying_pathway, earned_season, "
        "earned_date, date_precision, rule_version, evidence_reference) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT (person_key, norm_id) DO NOTHING",
        (row["person_key"], norm["norm_id"], row["pathway_code"], season, earned_date,
         "day" if earned_date else "season", row["rule_version"], row["evidence_reference"]),
    )
    if result.rowcount != 1:
        return
    evidence_hashes = []
    for item in evidence:
        payload = canonical_json(item)
        digest = hashlib.sha256(payload.encode()).hexdigest()
        evidence_hashes.append(digest)
        db.execute(
            "INSERT INTO norm_evidence (player_norm_id, evidence_type, season, source_name, "
            "source_record_id, source_version, evidence_payload, evidence_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (result.lastrowid, item["type"], item["season"], item["source"], item["record_id"],
             item["source_version"], payload, digest),
        )
    audit(db, "CERTIFY_NORM", actor, review, None, {
        "player_norm_id": result.lastrowid, "candidate": row["evidence_reference"],
        "evidence_hashes": evidence_hashes, "rule_version": row["rule_version"],
    })


def _certify_titles(db, person, actor, review):
    for title in db.execute("SELECT * FROM title_definitions WHERE active = 1"):
        norms = db.execute(
            "SELECT pn.* FROM player_norms pn JOIN title_norm_definitions d USING (norm_id) "
            "WHERE d.title_id = ? AND pn.person_key = ? AND pn.certification_status = 'CERTIFIED' "
            "AND pn.rule_version = ? ORDER BY pn.earned_season, pn.earned_date, pn.norm_id LIMIT ?",
            (title["title_id"], person, title["rule_version"], title["required_norm_count"]),
        ).fetchall()
        if len(norms) < title["required_norm_count"]:
            continue
        season = norms[-1]["earned_season"]
        unknown = db.execute(
            "SELECT 1 FROM player_norms pn JOIN title_norm_definitions d USING (norm_id) "
            "WHERE d.title_id = ? AND pn.person_key = ? AND pn.rule_version = ? "
            "AND pn.certification_status = 'CERTIFIED' AND pn.earned_season = ? AND pn.earned_date IS NULL",
            (title["title_id"], person, title["rule_version"], season),
        ).fetchone()
        earned_date = None if unknown else norms[-1]["earned_date"]
        result = db.execute(
            "INSERT INTO player_titles (person_key, title_id, earned_season, earned_date, "
            "date_precision, rule_version) VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (person_key, title_id) DO NOTHING",
            (person, title["title_id"], season, earned_date,
             "day" if earned_date else "season", title["rule_version"]),
        )
        if result.rowcount != 1:
            continue
        ids = [row["player_norm_id"] for row in norms]
        db.executemany("INSERT INTO title_norm_evidence VALUES (?, ?)",
                       [(result.lastrowid, norm_id) for norm_id in ids])
        audit(db, "CERTIFY_TITLE", actor, review, None, {
            "player_title_id": result.lastrowid, "player_norm_ids": ids,
            "earned_season": season, "earned_date": earned_date,
        })


def revoke_norm(db, player_norm_id, *, enabled=False, actor="", reason=""):
    """Explicit correction. Preserve the original evidence and title links."""
    if not enabled or not actor.strip() or not reason.strip():
        raise PermissionError("Administrative correction requires authorization and a reason")
    db.execute("BEGIN IMMEDIATE")
    with db:
        affected = db.execute(
            "SELECT pt.* FROM player_titles pt JOIN title_norm_evidence e USING (player_title_id) "
            "WHERE e.player_norm_id = ? AND pt.certification_status = 'CERTIFIED'",
            (player_norm_id,),
        ).fetchall()
        for table, key, rows in (
            ("player_norms", "player_norm_id", db.execute(
                "SELECT * FROM player_norms WHERE player_norm_id = ? AND certification_status = 'CERTIFIED'",
                (player_norm_id,),
            ).fetchall()),
            ("player_titles", "player_title_id", affected),
        ):
            for row in rows:
                db.execute(f"UPDATE {table} SET certification_status = 'REVOKED' WHERE {key} = ?", (row[key],))
                old = dict(row)
                audit(db, "REVOKE_" + ("NORM" if table == "player_norms" else "TITLE"),
                      actor, reason, old, dict(old, certification_status="REVOKED"))
