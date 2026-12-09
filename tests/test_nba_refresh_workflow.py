"""The NBA refresh workflow, read as data rather than trusted as prose.

Each assertion here is a rule this repository learned by breaking it:
a refresh that shares the deploy's concurrency group gets cancelled, a
`cmd | tee` without pipefail passes a failed step, a push chained behind a
merge sends a conflicted tree, and a refresh that commits more than its own
output eventually carries a code change with it.
"""

from pathlib import Path

import pytest

yaml = pytest.importorskip('yaml')

WORKFLOW = Path(__file__).parent.parent / '.github/workflows/nba-refresh.yml'


@pytest.fixture(scope='module')
def workflow():
    return yaml.safe_load(WORKFLOW.read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def text():
    return WORKFLOW.read_text(encoding='utf-8')


@pytest.fixture(scope='module')
def steps(workflow):
    return workflow['jobs']['refresh']['steps']


def test_it_does_not_share_the_deploy_concurrency_group(workflow):
    group = workflow['concurrency']['group']
    assert group == 'nba-refresh'
    assert 'deploy' not in group


def test_a_queued_run_is_not_cancelled_by_the_next_one(workflow):
    assert workflow['concurrency']['cancel-in-progress'] is False


def test_every_piped_step_sets_pipefail(steps):
    for step in steps:
        script = step.get('run') or ''
        if '| tee' in script:
            assert 'set -o pipefail' in script, step.get('name')


def test_the_model_is_never_refitted_on_a_schedule(steps):
    # The comments may name fit_elo -- they explain why it is absent. No step
    # may run it.
    for step in steps:
        assert 'fit_elo' not in (step.get('run') or ''), step.get('name')


def test_the_export_is_built_somewhere_temporary_first(steps):
    build = next(step for step in steps
                 if 'src.nba.export' in (step.get('run') or ''))
    assert 'RUNNER_TEMP' in build['run']


def test_the_publish_step_can_fail_the_run(steps):
    publish = next(step for step in steps if step.get('id') == 'publish')
    assert 'sys.exit(0 if' in publish['run']


def test_the_commit_step_names_only_the_export(steps):
    commit = next(step for step in steps
                  if (step.get('name') or '').startswith('Commit'))
    assert 'PATHS="ui/data/nba"' in commit['run']
    assert 'git add $PATHS' in commit['run']


def test_the_push_is_never_chained_behind_a_merge(steps):
    commit = next(step for step in steps
                  if (step.get('name') or '').startswith('Commit'))
    script = commit['run']
    assert 'git rebase FETCH_HEAD' in script
    assert '&& git push' not in script


def test_a_fetch_failure_is_checked_explicitly(steps):
    # `set -e` does not stop a loop in a GitHub Actions shell. Every fetch and
    # push in the retry loop is therefore checked with an explicit `if !`.
    commit = next(step for step in steps
                  if (step.get('name') or '').startswith('Commit'))
    assert 'if ! git fetch' in commit['run']


def test_the_health_light_is_scoped_to_this_workflow(workflow):
    for job in ('alert-failure', 'alert-recovery'):
        script = workflow['jobs'][job]['steps'][-1]['run']
        assert '--scope nba-refresh' in script


def test_it_needs_no_provider_secret(text):
    # The whole point of the nflverse source: no key, no allowance, nothing
    # to leak. A secret appearing here means the source changed.
    assert 'secrets.' not in text.replace('secrets.GITHUB_TOKEN', '')


def test_the_tests_run_before_anything_is_published(steps):
    names = [step.get('name') or '' for step in steps]
    validate = next(index for index, name in enumerate(names)
                    if name.startswith('Validate'))
    publish = next(index for index, name in enumerate(names)
                   if name.startswith('Decide whether'))
    assert validate < publish


def test_the_parquet_reader_is_installed_explicitly(steps):
    # The source publishes Parquet and nothing else, so pyarrow is what makes
    # the ingest possible at all. Installed here by name rather than through
    # requirements-dev.txt, so an edit to that file cannot take the NBA
    # refresh offline without this test noticing.
    install = next(step for step in steps
                   if (step.get('name') or '').startswith('Install'))
    assert 'pyarrow' in install['run']


def test_a_partial_ingest_may_not_replace_the_whole_archive(steps):
    # `seasons` builds a two-season archive from scratch, which the gate
    # would pass: it checks the seasons that are there. This is the only
    # thing standing between rehearsing an ingest and publishing one.
    publish = next(step for step in steps if step.get('id') == 'publish')
    allowed = publish['env']['ALLOWED']
    assert 'inputs.seasons' in allowed


def test_the_team_box_scores_are_loaded_before_the_export(steps):
    names = [step.get('run') or '' for step in steps]
    loaded = next(i for i, run in enumerate(names)
                  if 'src.nba.team_box' in run)
    exported = next(i for i, run in enumerate(names)
                    if 'src.nba.export' in run)
    ingested = next(i for i, run in enumerate(names)
                    if 'src.nba.ingest' in run)
    # AFTER the schedule, because a box score for a game the schedule does
    # not carry is dropped; BEFORE the export, which decides from the table
    # whether there are statistics to publish at all.
    assert ingested < loaded < exported


def test_a_partial_team_box_load_may_not_publish(steps):
    # The team statistics have no `files` key, so publish.py's layer check
    # cannot see a one-season load replacing twenty-six. This is what stops
    # it.
    decision = next(step for step in steps
                    if (step.get('id') or '') == 'publish')
    allowed = decision['env']['ALLOWED']
    assert 'team_box_seasons' in allowed


def test_it_runs_at_midnight_in_the_time_zone_it_was_asked_for(workflow):
    """Midnight America/Chicago, which GitHub's UTC cron cannot say directly.

    Austin asked for a nightly run at midnight his time. There is no time
    zone in a GitHub cron, so midnight local is two entries -- 06:00 UTC on
    CST and 05:00 UTC on CDT -- and the months are split between them. A
    single entry would be an hour wrong for half the year.
    """
    crons = [entry['cron'] for entry in workflow[True]['schedule']]
    cst = next(c for c in crons if c.startswith('0 6 '))
    cdt = next(c for c in crons if c.startswith('0 5 '))
    cst_months = set(cst.split()[3].split(','))
    cdt_months = set(cdt.split()[3].split(','))
    assert cst_months == {'11', '12', '1', '2', '3'}
    assert cdt_months == {'4', '5', '6', '10'}
    # Never both: listing a month twice is two runs a night, not one.
    assert not cst_months & cdt_months
    # The whole October-to-June season is covered by one or the other.
    assert cst_months | cdt_months == {'10', '11', '12', '1', '2', '3',
                                       '4', '5', '6'}


def test_a_run_lands_after_the_source_publishes(workflow):
    """The midnight run cannot carry games the source has not published yet.

    Measured on 2026-12-04: every 2026-27 release asset carried
    `Last-Modified: 13:02 GMT` and the release's own `timestamp.json` said
    `08:03:09 EST`. Midnight in Chicago is 06:00 UTC -- seven hours before
    that build -- so without an entry after it, last night's games reach the
    site a day late however punctual the nightly run is. The old 11:20 UTC
    cron was ahead of the source for the same reason.
    """
    crons = [entry['cron'] for entry in workflow[True]['schedule']]
    hours = []
    for cron in crons:
        minute, hour, _dom, _month, _dow = cron.split()
        hours.append(int(hour) + int(minute) / 60.0)
    assert any(hour > 13.05 for hour in hours), \
        'no scheduled run lands after the source publishes at about 13:00 UTC'
    assert not any(11.0 <= hour <= 13.0 for hour in hours), \
        'a run in the hours before the source publishes rebuilds yesterday'


def test_the_freshness_report_can_never_fail_the_run(steps):
    """A stalled source is not a failure of this pipeline.

    Failing here would light the NBA health light red over a working
    pipeline for something no commit can mend, and a red light nobody can
    clear is a light people stop reading.
    """
    step = next(s for s in steps if 'src.nba.freshness' in (s.get('run') or ''))
    # The COMMANDS, not the comments: the comment above them says the option
    # is deliberately absent, and reading the whole script would let a
    # mention of it pass for a use of it.
    commands = '\n'.join(line for line in step['run'].splitlines()
                         if not line.strip().startswith('#'))
    assert '--fail-when-stale' not in commands
    assert 'if ! python -m src.nba.freshness' in commands, \
        'its own failure must be swallowed, not end a run that has the data'


def test_the_freshness_report_runs_after_the_ingest_and_before_the_reduction(
        steps):
    # After the ingest so it can say what the archive now holds; before the
    # ninety-minute reduction so the warning is in the log even if a later
    # step fails.
    runs = [step.get('run') or '' for step in steps]
    ingested = next(i for i, run in enumerate(runs) if 'src.nba.ingest' in run)
    reported = next(i for i, run in enumerate(runs)
                    if 'src.nba.freshness' in run)
    reduced = next(i for i, run in enumerate(runs) if 'src.nba.plays' in run)
    assert ingested < reported < reduced


def test_the_freshness_tests_run_before_anything_is_published(steps):
    validate = next(step for step in steps
                    if (step.get('name') or '').startswith('Validate'))
    assert 'tests/test_nba_freshness.py' in validate['run']


def test_the_season_level_grades_land_between_the_import_and_the_replay(
        steps):
    # The ORDER is the correctness claim, and nothing in the modules
    # enforces it. The minutes-to-possessions rate a 1986 season is weighed
    # by is measured on the MEASURED grades, so the net-points import has
    # to have run; a career that crosses 2001-02 is joined onto a player of
    # ours by name, so the people loader has to have run; and the replay
    # walks a season-level grade as one step, so it has to come after both.
    runs = [step.get('run') or '' for step in steps]
    def position(fragment):
        return next(i for i, run in enumerate(runs) if fragment in run)
    people = position('src.nba.people')
    imported = position('src.nba.net_points')
    graded = position('src.nba.season_impact')
    replayed = position('src.nba.player_elo')
    assert people < graded
    assert imported < graded < replayed


def test_the_season_level_grades_are_not_gated_on_an_input(steps):
    # Unlike the FIT above it, which writes nothing and runs only when it
    # is asked for. This step writes the layer the replay reads, so a run
    # that skipped it would publish a rating with fifty years missing.
    step = next(step for step in steps
                if 'src.nba.season_impact' in (step.get('run') or ''))
    assert 'if' not in step


def test_the_grand_master_trials_are_gated_and_write_nothing(steps):
    # RESEARCH ONLY, like the fit above it. It must be asked for, it must
    # not be part of a scheduled run, and it must not touch the published
    # archive: the measurement feeds a calibration decision that is
    # Austin's, and nothing in src/nba/titles/ may certify on its own.
    step = next(step for step in steps
                if 'backtest_nba_gm_impact' in (step.get('run') or ''))
    assert step['if'] == '${{ inputs.gm_impact }}'
    run = step['run']
    assert '--output "${RUNNER_TEMP}/gm-impact"' in run
    assert 'ui/data' not in run and 'git ' not in run


def test_the_trials_read_the_database_and_no_uncommitted_file(steps):
    # THE WHOLE POINT of the database path: the crosswalk CSV the Parquet
    # runs needed is not in this repository, which is why the committed
    # impact results cannot be reproduced from a checkout. A run that
    # named --source or --crosswalk here would reintroduce that.
    step = next(step for step in steps
                if 'backtest_nba_gm_impact' in (step.get('run') or ''))
    lines = [line for line in step['run'].splitlines()
             if not line.strip().startswith('#')]
    body = '\n'.join(lines)
    assert '--db db/nba.db' in body
    assert '--source' not in body
    assert '--crosswalk' not in body
    # The baseline it compares against IS committed.
    assert '--baseline reports/nba_titles/norm_recipients.csv' in body


def test_the_trials_run_after_the_replay_they_quote(steps):
    runs = [step.get('run') or '' for step in steps]
    def position(fragment):
        return next(i for i, run in enumerate(runs) if fragment in run)
    assert position('src.nba.player_elo') < position('backtest_nba_gm_impact')


def test_the_postseason_measurement_is_gated_and_writes_nothing(steps):
    # MEASURE IT FIRST, CHANGE NOTHING -- Austin's ruling on 2026-12-06.
    # The step must be asked for, must not join a scheduled run, and must
    # not reach the published archive or the repository.
    step = next(step for step in steps
                if 'measure_nba_postseason_impact' in (step.get('run') or ''))
    assert step['if'] == '${{ inputs.postseason_measure }}'
    run = step['run']
    assert '--output "${RUNNER_TEMP}/postseason"' in run
    assert 'ui/data' not in run and 'git ' not in run
    body = '\n'.join(line for line in run.splitlines()
                     if not line.strip().startswith('#'))
    assert '--db db/nba.db' in body


def test_the_postseason_measurement_runs_after_the_rating_it_measures(steps):
    runs = [step.get('run') or '' for step in steps]

    def position(fragment):
        return next(i for i, run in enumerate(runs) if fragment in run)

    assert position('src.nba.player_elo') < position(
        'measure_nba_postseason_impact')
    # And before the export, so a reader of one run's summary sees both.
    assert position('measure_nba_postseason_impact') < position(
        'src.nba.export')


def test_the_postseason_measurement_is_off_unless_asked(workflow):
    # YAML 1.1 reads a bare `on` as the boolean True, so the key is True
    # and not the string 'on'.
    inputs = workflow[True]['workflow_dispatch']['inputs']
    assert inputs['postseason_measure']['type'] == 'boolean'
    assert inputs['postseason_measure']['default'] is False
