import csv
import json
from pathlib import Path
import sqlite3
import pytest
from src.nba import historical_audit as audit
from src.nba.historical_source import sha256


@pytest.mark.parametrize('value,expected', [('21946',1947),('41999',2000),('1999-00',2000),('1946-1947',1947),('2025-26',2026),('2025',None),('2025-29',None),(None,None),('bad',None)])
def test_season_convention(value, expected):
    assert audit.season_end(value) == expected


def test_team_game_not_individual_coverage(tmp_path):
    raw = tmp_path/'raw'
    raw.mkdir()
    path = raw/'nba.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript('''CREATE TABLE game(game_id TEXT, season_id TEXT,
            team_id_home TEXT, team_id_away TEXT, pts_home INTEGER, pts_away INTEGER, stl_home INTEGER);
            INSERT INTO game VALUES('001','21946','a','b',80,70,NULL);
            INSERT INTO game VALUES('001','21946','a','b',80,70,NULL);
            INSERT INTO game VALUES('002','41946','b','a',65,70,NULL);''')
    before = sha256(path)
    result = audit.audit(raw, tmp_path/'out')
    assert sha256(path) == before
    table = result['tables'][0]
    assert table['duplicate_record_count'] == 1
    assert table['unique_counts'] == {'players':None,'teams':2,'games':2}
    assert table['null_rates']['stl_home'] == 1
    rows = table['coverage']
    assert all(r['player_games'] is None for r in rows)
    assert rows[0]['team_games'] == 2
    assert rows[1]['playoff_games'] == 1
    assert rows[0]['steals_coverage'] == 0
    assert rows[0]['blocks_coverage'] is None
    assert result['production_writes'] is False
    assert result['licensing']['publication_allowed'] is False


def test_player_game_and_traded_season_rows_are_separate(tmp_path):
    raw = tmp_path/'raw'
    raw.mkdir()
    (raw/'box.csv').write_text('player_id,game_id,team_id,season,season_type,pts,min,ast\n1,001,a,1999-00,Playoffs,10,20,\n1,002,b,1999-00,Playoffs,0,0,0\n')
    (raw/'season.csv').write_text('player_id,team_id,season,pts\n1,TOT,1999-00,30\n1,a,1999-00,10\n1,b,1999-00,20\n')
    result = audit.audit(raw, tmp_path/'out')
    box, season = result['tables']
    assert box['grain_candidate'] == 'player_game'
    row = box['coverage'][0]
    assert row['player_games'] == row['player_playoff_games'] == 2
    assert row['assists_coverage'] == .5
    assert row['points_coverage'] == 1  # real zero is present
    assert season['coverage'][0]['player_season_records'] == 3
    assert season['coverage'][0]['player_games'] is None
    assert season['coverage'][0]['league'] == 'unknown'


def test_events_do_not_imply_boxes():
    cols = {c:c for c in ('player_id','game_id','pts','season_id')}
    assert audit.classify('play_by_play',cols)[0] == 'event'


def test_schema_changes_are_visible_and_unknown_years_stay_unknown(tmp_path):
    raw = tmp_path/'raw'
    raw.mkdir()
    path = raw/'season.csv'
    path.write_text('player_id,season,pts\n1,2020,12\n')
    first = audit.audit(raw,tmp_path/'one')['tables'][0]
    path.write_text('renamed_player,season,pts\n1,2020,12\n')
    second = audit.audit(raw,tmp_path/'two')['tables'][0]
    assert first['schema_signature'] != second['schema_signature']
    assert second['grain_candidate'] == 'unclassified'
    assert first['coverage'][0]['season'] is None


def test_repeatable_read_only_audit_and_quoted_identifiers(tmp_path):
    raw = tmp_path/'raw'
    raw.mkdir()
    with sqlite3.connect(raw/'source.db') as db:
        db.execute('CREATE TABLE "odd""table" ("column""one" TEXT)')
        db.execute('INSERT INTO "odd""table" VALUES (NULL)')
    before = sha256(raw/'source.db')
    one = audit.audit(raw,tmp_path/'out')
    two = audit.audit(raw,tmp_path/'out')
    assert one['tables'] == two['tables']
    assert sha256(raw/'source.db') == before
    assert not (tmp_path/'db/nba.db').exists()


def test_unknown_formats_and_nested_json_are_not_silently_counted(tmp_path):
    raw = tmp_path/'raw'
    raw.mkdir()
    (raw/'unknown.bin').write_bytes(b'abc')
    (raw/'nested.json').write_text('{"rows": []}')
    result = audit.audit(raw,tmp_path/'out')
    assert result['status'] == 'partial'
    assert len(result['issues']) == 2
    assert not result['tables']


def test_source_tampering_detected(tmp_path):
    raw = tmp_path/'raw'
    raw.mkdir()
    path = raw/'player.csv'
    path.write_text('id\n1\n')
    audit.audit(raw,tmp_path/'out')
    path.write_text('id\n2\n')
    with pytest.raises(ValueError, match='hashes changed'):
        audit.audit(raw,tmp_path/'out')


def test_output_cannot_pollute_source(tmp_path):
    with pytest.raises(ValueError):
        audit.audit(tmp_path, tmp_path/'out')


def test_manual_workflow_is_isolated():
    workflow = Path('.github/workflows/nba-historical-audit.yml').read_text()
    assert 'workflow_dispatch:' in workflow
    assert 'contents: read' in workflow
    assert 'KAGGLE_API_TOKEN: ${{ secrets.KAGGLE }}' in workflow
    assert 'persist-credentials: false' in workflow
    for dangerous in ('contents: write','git push','schedule:','pull_request_target:', 'src.nba.ingest', 'src.nba.publish'):
        assert dangerous not in workflow
