"""The basketball refresh, as configuration rather than as prose.

The plan's rule is that a basketball provider failure must not stop the
football refresh or replace valid data with empty files. Most of that is
enforced by the workflow's own wiring, so these tests read the parsed
workflow: which concurrency group it takes, which health light it lights, and
whether it could ever refit the model on a schedule.
"""

from pathlib import Path
import sys
import textwrap

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

ROOT = Path(__file__).resolve().parents[1]
REFRESH = ROOT / '.github/workflows/cbb-refresh.yml'
DEPLOY = ROOT / '.github/workflows/ci-and-deploy.yml'


def workflow(path=REFRESH):
    return yaml.safe_load(path.read_text(encoding='utf-8'))


def steps():
    return workflow()['jobs']['refresh']['steps']


def script():
    return '\n'.join(step.get('run', '') for step in steps())


def test_the_refresh_does_not_share_the_deploys_concurrency_group():
    """A refresh that shared it would queue behind a deploy and then be
    cancelled by the next one. That is what happened to live-scores.yml."""
    deploy = workflow(DEPLOY)['jobs']['rebuild-and-deploy']
    assert workflow()['concurrency']['group'] != deploy['concurrency']['group']
    assert workflow()['concurrency']['cancel-in-progress'] is False


def test_the_refresh_touches_no_football_job():
    text = REFRESH.read_text(encoding='utf-8')
    for football in ('ci-and-deploy', 'run_pipeline', 'build_dashboard',
                     'CFBD_API_KEY', 'rebuild-and-deploy-main'):
        assert football not in text, f'{football} must not appear'


def test_the_model_is_never_refitted_on_a_schedule():
    """fit_elo chooses the parameters and a person commits them. A refresh
    that refitted would change what the ratings mean on a schedule nobody is
    watching."""
    assert 'fit_elo' not in script()
    assert 'build_ratings' in script()


def test_the_export_is_built_somewhere_other_than_the_published_directory():
    """Building straight into ui/data/ncaambb would destroy the live export
    before knowing whether the new one is fit to publish."""
    # Matched on the invocation, not on the module name: `src.ncaambb.export`
    # is a prefix of `src.ncaambb.export_people`, which the seasons step
    # imports, and a substring match picked that step instead and passed
    # vacuously.
    build = next(step for step in steps()
                 if '-m src.ncaambb.export ' in step.get('run', ''))
    assert '--out' in build['run']
    assert 'ui/data/ncaambb' not in build['run']


def test_the_publish_decision_runs_the_real_module():
    decide = next(step for step in steps() if step.get('id') == 'publish')
    assert 'from src.ncaambb import publish' in decide['run']
    assert 'publish.plan(' in decide['run'] and 'publish.apply(' in decide['run']


def test_a_refused_export_fails_the_run_rather_than_passing_quietly():
    decide = next(step for step in steps() if step.get('id') == 'publish')
    assert "sys.exit(0 if decision['publish'] else 1)" in decide['run']


def test_the_commit_step_runs_even_when_the_run_failed():
    """The raw cache is quota already spent. A run cut off by the provider's
    rate limit must bank the seasons it did get, or the next run spends the
    same quota on the same seasons and gets no further -- which is exactly how
    the first rehearsal of this workflow lost five seasons."""
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    assert commit['if'].startswith('always()')


def test_the_export_is_committed_only_when_the_gate_passed():
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    assert "steps.publish.outputs.published }}\" = \"true\"" in commit['run']


def test_the_commit_adds_the_raw_cache_and_the_export_and_nothing_else():
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    assert 'data/ncaambb/raw' in commit['run']
    assert 'ui/data/ncaambb' in commit['run']
    assert 'git add $PATHS' in commit['run']
    assert 'git add -A' not in commit['run']
    assert 'git add .' not in commit['run']


def test_publishing_off_still_banks_the_raw_cache():
    """"Do not replace what is published" and "throw away the quota this run
    already spent" are different decisions. Conflating them made `publish:
    false` useless for warming the cache, which is the one thing it is good
    for out of season."""
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    body = commit['run']
    # The cache path is set unconditionally; only the export is guarded.
    # The club marks are set with it, and for the same reason: they are
    # fetched whatever the publish input says, so leaving them uncommitted
    # would mean refetching them every run.
    unguarded = 'PATHS="data/ncaambb/raw ui/assets/ncaambb"'
    assert unguarded in body
    guard = body.split(unguarded)[0]
    assert 'exit 0' not in guard, 'the cache commit is short-circuited'
    assert '$ALLOWED' in body.split(unguarded)[1]


def test_the_export_is_published_only_when_allowed_and_the_gate_passed():
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    export_guard = commit['run'].split('PATHS="$PATHS ui/data/ncaambb"')[0]
    assert 'steps.publish.outputs.published' in export_guard
    assert '"$ALLOWED" = "true"' in export_guard


def test_the_ingestion_reuses_the_committed_cache():
    """--refetch would ask the provider for twelve settled seasons every
    morning, which is what the rate limit refused."""
    ingest = next(step for step in steps()
                  if step.get('name', '').startswith('Ingest'))
    # The comments in that step mention the flag; the commands must not.
    commands = '\n'.join(line for line in ingest['run'].splitlines()
                         if not line.lstrip().startswith('#'))
    assert 'src.ncaambb.ingest' in commands
    assert '--refetch' not in commands


def test_the_raw_cache_is_not_gitignored():
    # Committing it is the whole mechanism; an ignore rule would silently
    # turn every run back into a full refetch.
    import subprocess
    probe = 'data/ncaambb/raw/2025/games.json.gz'
    result = subprocess.run(['git', 'check-ignore', probe], cwd=ROOT,
                            capture_output=True, text=True)
    assert result.returncode != 0, f'{probe} is ignored'


def test_the_refresh_pushes_back_to_the_branch_it_ran_on():
    """A refresh that always pushed to main could not be rehearsed on a
    branch, and rehearsing it is how it was proved before release."""
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    assert 'GITHUB_REF_NAME' in commit['run']
    assert 'HEAD:main' not in commit['run']


def test_the_push_is_never_chained_behind_a_rebase():
    """`git rebase && git push` sends a conflicted tree, because the push
    still runs after the rebase fails. This repository has shipped that."""
    commit = next(step for step in steps()
                  if step.get('name', '').startswith('Commit'))
    assert 'rebase' in commit['run'] and '&& git push' not in commit['run']
    assert 'git rebase --abort' in commit['run']


def test_every_pipeline_step_turns_on_pipefail():
    """`cmd | tee` reports tee's status. A crash in the ingestion passed its
    step exactly once because of this."""
    piped = [step for step in steps() if '| tee' in step.get('run', '')]
    assert piped, 'the summary steps are the ones this protects'
    for step in piped:
        assert 'set -o pipefail' in step['run'], step.get('name')


def test_the_api_key_comes_only_from_the_repository_secret():
    text = REFRESH.read_text(encoding='utf-8')
    assert 'secrets.CBBD_API_KEY' in text
    # No echo, no printing, no writing it anywhere.
    assert 'echo $CBBD' not in text and 'echo "$CBBD' not in text


# --- the health light -------------------------------------------------------

def test_the_basketball_alert_is_scoped_to_itself():
    """A basketball failure that closed football's alert would hide a site
    that is not publishing."""
    for job in ('alert-failure', 'alert-recovery'):
        run = '\n'.join(step.get('run', '')
                        for step in workflow()['jobs'][job]['steps'])
        assert '--scope cbb-refresh' in run
        assert 'alert_pipeline_state.py' in run


def test_the_failure_alert_fires_only_on_failure_and_the_recovery_on_success():
    jobs = workflow()['jobs']
    assert "needs.refresh.result == 'failure'" in jobs['alert-failure']['if']
    assert "needs.refresh.result == 'success'" in jobs['alert-recovery']['if']
    # always(), or a failed refresh would skip the job meant to report it.
    for job in ('alert-failure', 'alert-recovery'):
        assert 'always()' in jobs[job]['if']


def test_the_failure_alert_says_football_is_unaffected():
    run = '\n'.join(step.get('run', '')
                    for step in workflow()['jobs']['alert-failure']['steps'])
    assert 'Football is unaffected' in run


def test_the_workflow_may_write_issues_and_contents():
    permissions = workflow()['permissions']
    assert permissions['issues'] == 'write'
    assert permissions['contents'] == 'write'


# --- the season it refreshes ------------------------------------------------

@pytest.mark.parametrize('month,year,expected', [
    (11, 2026, 2027), (12, 2026, 2027), (7, 2026, 2027),
    (1, 2027, 2027), (4, 2027, 2027), (6, 2027, 2027),
])
def test_the_latest_season_is_the_ending_year(month, year, expected):
    """A season tipping off in November 2026 is 2027 everywhere: the label,
    the route and the database. Nothing infers it from the calendar year."""
    from datetime import datetime, timezone
    from src.ncaambb.identity import current_season, seasons_through
    now = datetime(year, month, 15, tzinfo=timezone.utc)
    assert current_season(now) == expected
    assert seasons_through(now)[-1] == expected
    assert seasons_through(now)[0] == 2015


def test_the_refresh_reads_the_season_rule_from_the_shared_helper():
    """A copy of the rule written into the workflow is a copy no test can
    reach, and this project has been bitten by a season rule that drifted."""
    step = next(s for s in steps() if s.get('id') == 'seasons')
    assert 'seasons_through' in step['run']
    assert 'now.month' not in step['run']


# --- the season being played is refreshed, the settled archive is reused ---

def ingest_step():
    return next(step for step in steps()
                if 'src.ncaambb.ingest' in step.get('run', ''))


def people_step():
    """The SECOND ingestion. Matched on the absence of --schedule-only rather
    than on its position, so reordering the file cannot silently point these
    assertions at the schedule step."""
    return next(step for step in steps()
                if 'src.ncaambb.ingest' in step.get('run', '')
                and '--schedule-only' not in step['run'])


def uncommented(text):
    return '\n'.join(line for line in text.splitlines()
                      if not line.strip().startswith('#'))


def test_the_ingestion_reuses_the_committed_cache():
    """A blanket refetch is ~130 requests, which is what the provider refused.
    Comment lines are stripped first: my own comment about --refetch once
    satisfied this assertion while the command did the opposite."""
    assert '--refetch ' not in uncommented(ingest_step()['run'])
    assert '--refetch\n' not in uncommented(ingest_step()['run'])


def test_the_ingestion_asks_again_about_the_season_being_played():
    """A cached season is never asked about again, so without this the first
    run to cache the active season would freeze it: every later export would
    carry a fresh generated_at over games that had stopped moving."""
    step = ingest_step()
    assert '--refetch-seasons' in uncommented(step['run'])
    assert step['env'].get('ACTIVE') == '${{ steps.seasons.outputs.active }}'


def test_the_refresh_ingests_people_as_well_as_schedules():
    """Rosters, identities and box scores, or the People tab has no files and
    every published export says the league carries no player data."""
    step = people_step()
    run = uncommented(step['run'])
    assert '--seasons "$PEOPLE"' in run
    assert step['env'].get('PEOPLE') == '${{ steps.seasons.outputs.people }}'
    assert step['env'].get('CBBD_API_KEY') == '${{ secrets.CBBD_API_KEY }}'
    assert 'set -o pipefail' in run, 'tee reports its own status'
    # A run that asks for no people season must not invoke the ingestion with
    # an empty --seasons, which it refuses.
    assert 'if [ -z "$PEOPLE" ]' in run


def test_the_people_ingestion_does_not_refetch_by_default():
    """The step before it has just refreshed the active season's schedule
    into the cache, and every settled season is banked. Refetching here by
    default would pay for all of that a second time, every day.

    It CAN be asked to, for one season at a time, because a season cached by
    a partly refused run can only be repaired that way -- but the flag has to
    come from an input that is blank on a schedule, never from the command
    itself."""
    run = uncommented(people_step()['run'])
    assert '--refetch ' not in run, 'a blanket refetch is never right here'
    # The flag appears only inside the guard, and the guard is on an input.
    assert 'if [ -n "$REFETCH_PEOPLE" ]' in run
    assert run.index('if [ -n "$REFETCH_PEOPLE" ]') \
        < run.index('--refetch-seasons'), 'guarded, not unconditional'


def test_a_people_refetch_is_asked_for_and_never_assumed():
    step = people_step()
    inputs = workflow()[True]['workflow_dispatch']['inputs']
    assert inputs['refetch_people']['default'] == '', (
        'a scheduled run must reuse every cached season')
    assert step['env']['REFETCH_PEOPLE'] == '${{ inputs.refetch_people }}'
    # `inputs.x` is empty on a schedule, which is what makes the guard above
    # the whole safety of this. NOT compared against null: GitHub coerces
    # both sides of == to a number, so `== null` also matches '' and false.
    # See test_publish_false_actually_means_false.
    assert 'inputs.refetch_people == null' not in REFRESH.read_text()


def test_the_people_seasons_come_from_the_exporter():
    """A season is ~127,500 player-game lines and the export publishes only
    the most recent few, so fetching people for a season the export will not
    carry spends quota on data no page can read. The number must come from
    the exporter, not from a copy of it written into a workflow where no test
    can reach it."""
    step = next(s for s in steps() if s.get('id') == 'seasons')
    assert 'from src.ncaambb.export_people import recent' in step['run']
    assert 'people=' in step['run']


@pytest.mark.parametrize('path', [
    '.github/workflows/cbb-refresh.yml',
    '.github/workflows/nfl-refresh.yml',
    # The NBA refresh was NOT in this list, and so it kept the broken form
    # long after the other two were fixed. Dispatched with publish: false on
    # run 47617613501 it committed an export to the branch it ran on. A
    # workflow that decides whether it may publish belongs here.
    '.github/workflows/nba-refresh.yml',
])
def test_publish_false_actually_means_false(path):
    """MEASURED on cbb run 41671313813 and again on nba run 47617613501,
    both dispatched with publish: false, which published anyway.

    `inputs.publish == null && 'true' || inputs.publish` reads as "default to
    true when no input was given", and it is not: GitHub's `==` coerces both
    sides to a number, so `false == null` is `0 == 0`, which is TRUE. An
    explicit false was therefore indistinguishable from no input at all, and
    the one thing the input exists to prevent was the one thing it could not
    prevent. The event name is the real question, because only a dispatch
    carries inputs."""
    # Read from the PARSED workflow, not the file's text: the comment above
    # the expression names the broken form, and a text search would find it
    # there and call the fix the bug.
    parsed = yaml.safe_load((ROOT / path).read_text(encoding='utf-8'))
    allowed = [step['env']['ALLOWED']
               for job in parsed['jobs'].values()
               for step in job.get('steps', [])
               if 'ALLOWED' in (step.get('env') or {})]
    assert allowed, 'no step decides whether it may publish'
    for expression in allowed:
        assert 'inputs.publish == null' not in expression
        assert "github.event_name != 'workflow_dispatch'" in expression


def test_the_active_seasons_people_cache_is_not_committed():
    """Its box scores change every night, so banking them writes a
    multi-megabyte blob into the repository every day for a file the next run
    refetches anyway. The season's SCHEDULE cache is still committed."""
    commit = next(step for step in steps() if 'git commit' in step.get('run', ''))
    run = uncommented(commit['run'])
    assert 'git reset -q -- "data/ncaambb/raw/$ACTIVE/rosters.json.gz"' in run
    assert '"data/ncaambb/raw/$ACTIVE/box_scores.json.gz"' in run
    assert 'games.json.gz' not in run, 'the schedule cache is still banked'
    assert commit['env'].get('ACTIVE') == '${{ steps.seasons.outputs.active }}'


def test_the_active_season_comes_from_the_shared_helper_too():
    step = next(s for s in steps() if s.get('id') == 'seasons')
    assert 'current_season' in step['run']
    assert 'active=' in step['run']


def test_the_active_season_is_named_only_when_the_run_fetches_it():
    """A hand-dispatched run for 2015 alone must not claim to refresh the
    season being played, and must not ask for a season it never ingests --
    the ingestion refuses that outright."""
    step = next(s for s in steps() if s.get('id') == 'seasons')
    # The heredoc body, dedented: the step is `python - <<'PY' >> $FILE`, so
    # the first line after the marker is the redirection, not Python.
    body = step['run'].split("<<'PY'")[1].rsplit('PY', 1)[0]
    code = textwrap.dedent(body.split('\n', 1)[1])
    import os
    from datetime import datetime, timezone
    from src.ncaambb.identity import current_season
    now = datetime.now(timezone.utc)

    def run(requested):
        os.environ['REQUESTED'] = requested
        import io, contextlib
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            exec(compile(code, 'seasons-step', 'exec'), {'__name__': 'step'})
        return dict(line.split('=', 1) for line in
                    buffer.getvalue().strip().splitlines())

    try:
        every = run('')
        assert every['active'] == str(current_season(now))
        one = run('2015')
        assert one['list'] == '2015'
        assert one['active'] == '', 'no active season is claimed'
        pair = run(f'2015,{current_season(now)}')
        assert pair['active'] == str(current_season(now))
        # And the people list is the exporter's own window over what was
        # asked for, not everything and not the first few.
        from src.ncaambb.export_people import recent
        assert every['people'] == ','.join(
            str(year) for year in recent(
                [int(part) for part in every['list'].split(',')]))
        assert every['people'] != every['list'], (
            'people cover fewer seasons than ratings')
        assert pair['people'] == f'2015,{current_season(now)}', (
            'a two-season run is inside the window, so both get people')
    finally:
        os.environ.pop('REQUESTED', None)


def test_the_replay_needs_no_fit_report_on_a_fresh_runner():
    """The replay step passes no --report, which is correct: there is no fit
    on a refresh. It only works because the held-out claim is committed beside
    the parameters -- without that the stored model carried no holdout and the
    export gate refused every single refresh."""
    step = next(s for s in steps()
                if 'src.ncaambb.build_ratings' in s.get('run', ''))
    assert '--report' not in step['run']
    from src.ncaambb.build_ratings import load_config, report_from_config
    report = report_from_config(load_config())
    assert report['holdout_seasons'] and report['holdout']['games'] > 0


# --- a busy roster feed must not stop the ratings ---------------------------

def test_a_failed_people_ingestion_does_not_stop_the_refresh():
    """MEASURED on run 41675786786: the provider refused 2026-27's
    /games/players with 429, the people step failed, and the replay, the
    export and the publish were all skipped -- so the scoreboard and the
    ratings stopped refreshing because a roster feed was busy. Before the
    people step existed no provider failure could do that, so making it fatal
    was a regression in what the refresh guarantees."""
    step = people_step()
    assert step.get('continue-on-error') is True
    assert step.get('id') == 'people', 'the report below is keyed on this id'
    names = [s.get('name', '') for s in steps()]
    assert names.index(step['name']) < names.index(
        'Replay the archive with the committed model'), (
        'the replay has to run after it, not instead of it')


def test_a_failed_people_ingestion_is_reported_rather_than_swallowed():
    """continue-on-error turns a red step green in the run's summary, so
    without a step of its own a run that fetched no people at all looks
    exactly like one that fetched them."""
    reports = [s for s in steps()
               if "steps.people.outcome != 'success'" in str(s.get('if', ''))]
    assert len(reports) == 1, 'exactly one step reports it'
    run = reports[0]['run']
    assert '::warning::' in run, 'the run log has to carry it'
    assert 'GITHUB_STEP_SUMMARY' in run, 'and so does the summary a person reads'


def test_the_health_light_is_lit_only_for_the_branch_the_site_publishes():
    """A dispatch on a feature branch is a rehearsal. Lighting the production
    health light for one leaves a red light over a working pipeline, and a
    green run closes only one issue, so the leftover has to be closed by
    hand."""
    jobs = workflow()['jobs']
    for job in ('alert-failure', 'alert-recovery'):
        condition = ' '.join(jobs[job]['if'].split())
        assert "github.ref == 'refs/heads/main'" in condition, job
