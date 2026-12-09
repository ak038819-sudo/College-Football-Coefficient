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
            _adjudicate(db, person, actor, review_reference)


def _check_candidate(db, row):
    """Everything a candidate must satisfy to be written, fresh or as a
    replacement. Returns the norm it qualifies under."""
    norm = db.execute(
        "SELECT n.norm_id FROM norm_definitions n JOIN norm_pathways p USING (norm_id) "
        "WHERE n.norm_code = ? AND n.certification_enabled = 1 AND p.pathway_code = ? "
        "AND p.rule_version = ? AND p.approved_model_version = ? "
        "AND length(trim(p.approval_reference)) > 0",
        (row["norm_code"], row["pathway_code"], row["rule_version"], row["model_version"]),
    ).fetchone()
    if norm is None or row["evaluation_status"] != "QUALIFIED":
        raise PermissionError("Candidate needs a qualified evaluation and an approved pathway and model")
    if not row["evidence"] or not row["evidence_reference"]:
        raise ValueError("Certification requires reproducible evidence")
    earned_date = row.get("earned_date")
    if earned_date:
        parsed = date.fromisoformat(earned_date)
        if parsed.isoformat() != earned_date or parsed.year not in (row["earned_season"] - 1,
                                                                   row["earned_season"]):
            raise ValueError("Exact earned date is outside the earned season")
    return norm["norm_id"]


def _record_evidence(db, player_norm_id, evidence):
    hashes = []
    for item in evidence:
        payload = canonical_json(item)
        digest = hashlib.sha256(payload.encode()).hexdigest()
        hashes.append(digest)
        db.execute(
            "INSERT INTO norm_evidence (player_norm_id, evidence_type, season, source_name, "
            "source_record_id, source_version, evidence_payload, evidence_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (player_norm_id, item["type"], item["season"], item["source"], item["record_id"],
             item["source_version"], payload, digest),
        )
    return hashes


def _certify_norm(db, row, actor, review):
    norm_id = _check_candidate(db, row)
    earned_date = row.get("earned_date")
    result = db.execute(
        "INSERT INTO player_norms (person_key, norm_id, qualifying_pathway, earned_season, "
        "earned_date, date_precision, rule_version, evidence_reference) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT (person_key, norm_id) DO NOTHING",
        (row["person_key"], norm_id, row["pathway_code"], row["earned_season"], earned_date,
         "day" if earned_date else "season", row["rule_version"], row["evidence_reference"]),
    )
    if result.rowcount != 1:
        return
    evidence_hashes = _record_evidence(db, result.lastrowid, row["evidence"])
    audit(db, "CERTIFY_NORM", actor, review, None, {
        "player_norm_id": result.lastrowid, "candidate": row["evidence_reference"],
        "evidence_hashes": evidence_hashes, "rule_version": row["rule_version"],
    })


def _supporting_norms(db, title, person):
    """The earliest certified norms that carry this title, and when it was earned.

    The earned season is the LAST of the earliest `required_norm_count`
    norms, which is the season the title was completed. An exact date is
    only claimed where every norm earned in that season carries one: one
    season-precision norm in the completing season makes the day unknown.
    Returns `None` where the person is short of the count.
    """
    norms = db.execute(
        "SELECT pn.* FROM player_norms pn JOIN title_norm_definitions d USING (norm_id) "
        "WHERE d.title_id = ? AND pn.person_key = ? AND pn.certification_status = 'CERTIFIED' "
        "AND pn.rule_version = ? ORDER BY pn.earned_season, pn.earned_date, pn.norm_id LIMIT ?",
        (title["title_id"], person, title["rule_version"], title["required_norm_count"]),
    ).fetchall()
    if len(norms) < title["required_norm_count"]:
        return None
    season = norms[-1]["earned_season"]
    unknown = db.execute(
        "SELECT 1 FROM player_norms pn JOIN title_norm_definitions d USING (norm_id) "
        "WHERE d.title_id = ? AND pn.person_key = ? AND pn.rule_version = ? "
        "AND pn.certification_status = 'CERTIFIED' AND pn.earned_season = ? AND pn.earned_date IS NULL",
        (title["title_id"], person, title["rule_version"], season),
    ).fetchone()
    return norms, season, None if unknown else norms[-1]["earned_date"]


def _link(db, player_title_id, norm_ids):
    db.execute("DELETE FROM title_norm_evidence WHERE player_title_id = ?", (player_title_id,))
    db.executemany("INSERT INTO title_norm_evidence VALUES (?, ?)",
                   [(player_title_id, norm_id) for norm_id in norm_ids])


def _adjudicate(db, person, actor, reason, *, correcting=False):
    """Bring every active title for one person into line with their norms.

    Called after a certification, a revocation or a replacement, inside
    that operation's own transaction. It is the ONLY place a title's state
    is decided, so a title can never disagree with the norms beneath it.

    **A CERTIFIED TITLE MOVES ONLY UNDER A CORRECTION.** Certifying a
    further norm never re-dates a title the person already holds, even
    where the new norm was earned earlier than the three it was awarded
    on: the title was adjudicated on the record as it stood, and a later
    addition is not a finding that the adjudication was wrong. A
    revocation or a replacement IS such a finding, so it re-adjudicates —
    and then the whole certified record is the basis, which can move the
    earned season either way. That is why a correction needs an actor and
    a reason and a plain certification does not.

    The outcome that a bare revocation gets wrong, and the reason this
    exists: a person who loses one norm but still holds the required count
    KEEPS the title, on the norms that remain. Withdrawing it from someone
    who still qualifies is not a correction.
    """
    for title in db.execute("SELECT * FROM title_definitions WHERE active = 1").fetchall():
        state = _supporting_norms(db, title, person)
        row = db.execute(
            "SELECT * FROM player_titles WHERE person_key = ? AND title_id = ?",
            (person, title["title_id"]),
        ).fetchone()
        if state is None:
            # Short of the count. A certified title is withdrawn; an
            # already revoked one is left as it is. This needs no
            # `correcting` guard: a certification can only ever add norms,
            # so it can never take a title below its count.
            if row is not None and row["certification_status"] == "CERTIFIED":
                previous = dict(row)
                db.execute("UPDATE player_titles SET certification_status = 'REVOKED' "
                           "WHERE player_title_id = ?", (row["player_title_id"],))
                audit(db, "REVOKE_TITLE", actor, reason, previous,
                      dict(previous, certification_status="REVOKED"))
            continue
        norms, season, earned_date = state
        ids = [norm["player_norm_id"] for norm in norms]
        if row is None:
            result = db.execute(
                "INSERT INTO player_titles (person_key, title_id, earned_season, earned_date, "
                "date_precision, rule_version) VALUES (?, ?, ?, ?, ?, ?)",
                (person, title["title_id"], season, earned_date,
                 "day" if earned_date else "season", title["rule_version"]),
            )
            _link(db, result.lastrowid, ids)
            audit(db, "CERTIFY_TITLE", actor, reason, None, {
                "player_title_id": result.lastrowid, "player_norm_ids": ids,
                "earned_season": season, "earned_date": earned_date,
            })
            continue
        previous = dict(row)
        if previous["certification_status"] == "CERTIFIED" and not correcting:
            continue
        held = [item["player_norm_id"] for item in db.execute(
            "SELECT player_norm_id FROM title_norm_evidence WHERE player_title_id = ? "
            "ORDER BY player_norm_id", (row["player_title_id"],))]
        unchanged = (previous["certification_status"] == "CERTIFIED"
                     and previous["earned_season"] == season
                     and previous["earned_date"] == earned_date
                     and held == sorted(ids))
        if unchanged:
            continue
        db.execute(
            "UPDATE player_titles SET earned_season = ?, earned_date = ?, date_precision = ?, "
            "certification_status = 'CERTIFIED', certified_at = CURRENT_TIMESTAMP "
            "WHERE player_title_id = ?",
            (season, earned_date, "day" if earned_date else "season", row["player_title_id"]),
        )
        _link(db, row["player_title_id"], ids)
        audit(db, "READJUDICATE_TITLE", actor, reason,
              dict(previous, player_norm_ids=held),
              dict(previous, earned_season=season, earned_date=earned_date,
                   date_precision="day" if earned_date else "season",
                   certification_status="CERTIFIED", player_norm_ids=sorted(ids)))


def _authorize(enabled, actor, reason):
    if not enabled or not actor.strip() or not reason.strip():
        raise PermissionError("Administrative correction requires authorization and a reason")


def _certified_norm(db, player_norm_id):
    row = db.execute(
        "SELECT pn.*, n.norm_code FROM player_norms pn JOIN norm_definitions n USING (norm_id) "
        "WHERE pn.player_norm_id = ? AND pn.certification_status = 'CERTIFIED'",
        (player_norm_id,),
    ).fetchone()
    if row is None:
        raise ValueError("No certified norm with that identifier")
    return row


def revoke_norm(db, player_norm_id, *, enabled=False, actor="", reason=""):
    """Withdraw one norm, then re-adjudicate the person's titles.

    The original evidence rows are preserved: a revoked norm keeps its
    `norm_evidence`, because the reason it was withdrawn may itself be
    disputed. What the titles above it do is decided by `_adjudicate`,
    which withdraws a title only where the person is now short of the
    required count. A person who loses one norm of four KEEPS the title,
    on the three that remain and usually in a later season.
    """
    _authorize(enabled, actor, reason)
    db.execute("BEGIN IMMEDIATE")
    with db:
        row = _certified_norm(db, player_norm_id)
        previous = dict(row)
        db.execute("UPDATE player_norms SET certification_status = 'REVOKED' "
                   "WHERE player_norm_id = ?", (player_norm_id,))
        audit(db, "REVOKE_NORM", actor, reason, previous,
              dict(previous, certification_status="REVOKED"))
        _adjudicate(db, row["person_key"], actor, reason, correcting=True)


def replace_norm(db, player_norm_id, candidate, *, enabled=False, actor="", reason=""):
    """Re-adjudicate one norm in place: a correction, not a second award.

    `player_norms` holds at most one row a person a norm, so a corrected
    pathway, season, date or evidence REPLACES the row rather than joining
    it. Nothing is lost: the audit event carries the whole previous row and
    the hashes of the evidence it stood on, so the superseded certification
    is reconstructible from `certification_audit`, which is where this
    layer keeps its history.

    The replacement is checked exactly as a fresh candidate is — an
    approved pathway and model, a QUALIFIED evaluation, reproducible
    evidence, a date inside the season it claims — and it must name the
    same norm, because replacing SOV with CNS is a revocation and a
    certification, not one correction.
    """
    _authorize(enabled, actor, reason)
    db.execute("BEGIN IMMEDIATE")
    with db:
        row = _certified_norm(db, player_norm_id)
        if candidate["norm_code"] != row["norm_code"]:
            raise ValueError("A replacement must name the same norm")
        if candidate["person_key"] != row["person_key"]:
            raise ValueError("A replacement must name the same person")
        _check_candidate(db, candidate)
        previous = dict(row)
        hashes = [item["evidence_hash"] for item in db.execute(
            "SELECT evidence_hash FROM norm_evidence WHERE player_norm_id = ? "
            "ORDER BY evidence_id", (player_norm_id,))]
        earned_date = candidate.get("earned_date")
        db.execute(
            "UPDATE player_norms SET qualifying_pathway = ?, earned_season = ?, earned_date = ?, "
            "date_precision = ?, rule_version = ?, evidence_reference = ?, "
            "certification_status = 'CERTIFIED', certified_at = CURRENT_TIMESTAMP "
            "WHERE player_norm_id = ?",
            (candidate["pathway_code"], candidate["earned_season"], earned_date,
             "day" if earned_date else "season", candidate["rule_version"],
             candidate["evidence_reference"], player_norm_id),
        )
        db.execute("DELETE FROM norm_evidence WHERE player_norm_id = ?", (player_norm_id,))
        replacement = _record_evidence(db, player_norm_id, candidate["evidence"])
        audit(db, "REPLACE_NORM", actor, reason,
              dict(previous, evidence_hashes=hashes),
              dict(previous, qualifying_pathway=candidate["pathway_code"],
                   earned_season=candidate["earned_season"], earned_date=earned_date,
                   date_precision="day" if earned_date else "season",
                   rule_version=candidate["rule_version"],
                   evidence_reference=candidate["evidence_reference"],
                   certification_status="CERTIFIED", evidence_hashes=replacement))
        _adjudicate(db, row["person_key"], actor, reason, correcting=True)
