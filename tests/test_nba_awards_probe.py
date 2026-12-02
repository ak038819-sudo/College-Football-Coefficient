"""The Kaggle awards probe, driven rather than read.

Every test here calls the real functions. The lesson this repository keeps
relearning is that a test asserting on source text passes while the code is
broken, so nothing below greps the script.
"""

import io
import zipfile
from urllib.error import HTTPError

import pytest

from scripts import probe_kaggle_awards as probe


def zip_of(files):
    """An in-memory zip holding `{name: text}`."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        for name, text in files.items():
            archive.writestr(name, text)
    return buffer.getvalue()


class Response:
    def __init__(self, body):
        self._body = body

    def read(self, size=None):
        return self._body if size is None else self._body[:size]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class TestTheKeyIsNeverGuessedAt:
    def test_a_missing_key_names_what_is_missing(self):
        with pytest.raises(probe.ProbeError) as caught:
            probe.credentials({'KAGGLE_USERNAME': 'someone'})
        assert 'KAGGLE_KEY' in str(caught.value)
        assert 'KAGGLE_USERNAME' not in str(caught.value)

    def test_both_missing_names_both(self):
        with pytest.raises(probe.ProbeError) as caught:
            probe.credentials({})
        assert 'KAGGLE_USERNAME' in str(caught.value)
        assert 'KAGGLE_KEY' in str(caught.value)

    def test_whitespace_is_not_a_credential(self):
        # A secret set to an empty string in the workflow arrives as '', and
        # a copied token can arrive with a newline. Both are absent.
        with pytest.raises(probe.ProbeError):
            probe.credentials({'KAGGLE_USERNAME': '  ', 'KAGGLE_KEY': 'k'})

    def test_a_key_that_is_there_is_returned_trimmed(self):
        assert probe.credentials(
            {'KAGGLE_USERNAME': ' me\n', 'KAGGLE_KEY': 'abc '}) == ('me',
                                                                    'abc')


class TestWhatTheFetchRefuses:
    def env(self):
        return {'KAGGLE_USERNAME': 'me', 'KAGGLE_KEY': 'abc'}

    def test_the_token_is_sent_as_basic_auth(self):
        seen = {}

        def opener(request, timeout=None):
            seen['auth'] = request.get_header('Authorization')
            seen['agent'] = request.get_header('User-agent')
            return Response(zip_of({'a.csv': 'x\n1\n'}))

        probe.fetch(env=self.env(), opener=opener)
        # base64('me:abc'). Asserted as the literal a server would receive,
        # never by recomputing the expression under test.
        assert seen['auth'] == 'Basic bWU6YWJj'
        assert 'elocast-nba' in seen['agent']

    def test_an_html_error_page_is_refused_rather_than_unzipped(self):
        def opener(request, timeout=None):
            return Response(b'<!doctype html><title>Sign in</title>')

        with pytest.raises(probe.ProbeError) as caught:
            probe.fetch(env=self.env(), opener=opener)
        assert 'not a zip file' in str(caught.value)

    def test_an_empty_body_is_refused(self):
        with pytest.raises(probe.ProbeError) as caught:
            probe.fetch(env=self.env(),
                        opener=lambda request, timeout=None: Response(b''))
        assert 'empty' in str(caught.value)

    def test_401_and_403_are_told_apart(self):
        def refusing(code):
            def opener(request, timeout=None):
                raise HTTPError(probe.DOWNLOAD, code, 'no', {}, None)
            return opener

        with pytest.raises(probe.ProbeError) as unauthorised:
            probe.fetch(env=self.env(), opener=refusing(401))
        with pytest.raises(probe.ProbeError) as forbidden:
            probe.fetch(env=self.env(), opener=refusing(403))
        # The two failures need different actions from whoever reads the
        # log: a new token, or accepting the dataset's terms once.
        assert 'fresh token' in str(unauthorised.value)
        assert 'accept its terms' in str(forbidden.value)

    def test_an_oversized_body_is_refused_before_it_is_read(self):
        big = b'PK' + (b'x' * probe.MAX_BYTES)

        def opener(request, timeout=None):
            return Response(big)

        with pytest.raises(probe.ProbeError) as caught:
            probe.fetch(env=self.env(), opener=opener)
        assert 'larger than expected' in str(caught.value)


class TestTheReport:
    def archive(self):
        return zip_of({
            'Player Award Shares.csv':
                'season,award,player,share\n'
                '2025,nba mvp,Shai Gilgeous-Alexander,0.913\n'
                '2024,nba roy,Victor Wembanyama,1.0\n',
            'End of Season Teams.csv':
                'season,type,number_tm,player\n'
                '2025,All-NBA,1st,Nikola Jokic\n',
            'All-Star Selections.csv':
                'player,team,season\nLeBron James,LAL,2025\n',
            'Player Career Info.csv':
                'player_id,player,birth_year,first_seas\n'
                'jamesle01,LeBron James,1984,2004\n',
            'Team Totals.csv': 'season,tm\n2025,LAL\n',
        })

    def test_every_file_in_the_zip_is_listed(self):
        text = probe.report(self.archive())
        # Including the ones the parser will not read: a file that has been
        # renamed upstream is found by reading this list, not by guessing.
        assert 'Team Totals.csv' in text
        assert 'The archive holds 5 files.' in text

    def test_each_wanted_file_gets_its_columns_and_season_range(self):
        text = probe.report(self.archive())
        assert 'columns: season, award, player, share' in text
        assert 'season: 2024 to 2025' in text

    def test_the_award_names_are_counted_so_they_can_be_mapped(self):
        text = probe.report(self.archive())
        assert 'award: 2 distinct' in text
        assert 'nba mvp' in text
        assert 'nba roy' in text

    def test_a_renamed_file_is_reported_and_does_not_raise(self):
        # The one failure that must not look like an empty dataset: the
        # upstream file is still there under another name.
        archive = zip_of({'Awards.csv': 'season\n2025\n'})
        text = probe.report(archive)
        assert 'NOT IN THE ARCHIVE' in text
        assert 'Awards.csv' in text

    def test_a_sample_row_is_printed_for_each_file(self):
        text = probe.report(self.archive())
        assert 'Shai Gilgeous-Alexander' in text
        # The career file is what the join will be built on, so its shape
        # has to be in the report too.
        assert 'jamesle01' in text
