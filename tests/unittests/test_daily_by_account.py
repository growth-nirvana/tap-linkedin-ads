"""
v1.8.0: the daily analytics streams read account-wide, creatives are listed per account, and
the config's end_date bounds every analytics window.

Each test runs the same sync twice against a synthetic LinkedIn (no network, no tokens): the
v1.7.0 way (one call per campaign; one creatives call per campaign) and the v1.8.0 way, and
checks that the records written are the same.
"""
import datetime
import json
import random
import threading
import unittest
import zlib
from unittest import mock

from singer import metadata

from tap_linkedin_ads import streams
from tap_linkedin_ads.discover import discover

DAILY = ['ad_analytics_by_campaign', 'ad_analytics_by_creative']
# account id -> {campaign id: [creative ids]}
ACCOUNTS = {1001: {11: [111, 112], 12: [121], 13: []}, 1002: {21: [211, 212, 213]}}


def selected_catalog(stream_names):
    catalog = discover()
    for name in stream_names:
        entry = catalog.get_stream(name)
        mdata = metadata.to_map(entry.metadata)
        for breadcrumb in mdata:
            mdata[breadcrumb]['selected'] = True
        entry.metadata = metadata.to_list(mdata)
    return catalog


def parse_query(url):
    path, _, query = url.partition('?')
    params = {}
    for part in query.split('&'):
        if part:
            key, _, value = part.partition('=')
            params[key] = value
    return path, params


def value(*parts):
    return zlib.crc32('|'.join(str(p) for p in parts).encode()) % 50


class FakeLinkedIn:
    """adCampaigns, creatives and DAILY adAnalytics (by campaigns[0] or accounts[0]) from
    synthetic data; answers hold at most `row_cap` rows, cut silently as LinkedIn does."""

    def __init__(self, row_cap=15000):
        self.row_cap = row_cap
        self.lock = threading.Lock()
        self.urls = []

    def get(self, url, endpoint=None, headers=None):
        with self.lock:
            self.urls.append(url)
        return self.answer(url)

    @staticmethod
    def creative_rows(account_id, campaign_ids):
        return [{'id': 'urn:li:sponsoredCreative:{}'.format(cr), 'campaign': 'urn:li:sponsoredCampaign:{}'.format(c),
                 'account': 'urn:li:sponsoredAccount:{}'.format(account_id), 'intendedStatus': 'ACTIVE',
                 'lastModifiedAt': 1700000000000 + cr}
                for c in campaign_ids for cr in ACCOUNTS[account_id][c]]

    def answer(self, url):
        path, params = parse_query(url)
        if path.endswith('/adCampaigns'):
            account_id = int(path.split('/adAccounts/')[1].split('/')[0])
            return {'elements': [{'id': c, 'account': 'urn:li:sponsoredAccount:{}'.format(account_id),
                                  'name': 'campaign {}'.format(c)} for c in ACCOUNTS[account_id]],
                    'metadata': {}}
        if path.endswith('/creatives'):
            account_id = int(path.split('/adAccounts/')[1].split('/')[0])
            if 'campaigns' in params:
                campaign_id = int(params['campaigns'].rstrip(')').split('%3A')[-1])
                rows = self.creative_rows(account_id, [campaign_id])
            else:
                rows = self.creative_rows(account_id, list(ACCOUNTS[account_id]))
            # cursor pages of 2
            start = int(params.get('pageToken', 0))
            page = rows[start:start + 2]
            meta = {'nextPageToken': str(start + 2)} if start + 2 < len(rows) else {}
            return {'elements': page, 'metadata': meta}
        assert path.endswith('/adAnalytics'), path
        assert params['q'] == 'analytics'
        if params['timeGranularity'] == 'ALL':  # active_campaign_ids
            return {'elements': [], 'paging': {'links': []}}
        assert params['timeGranularity'] == 'DAILY'
        pivot = params['pivot']
        if 'campaigns[0]' in params:
            campaign_ids = [int(params['campaigns[0]'].split(':')[-1])]
        else:
            account_id = int(params['accounts[0]'].split(':')[-1])
            campaign_ids = list(ACCOUNTS[account_id])
        fields = params['fields'].split(',')
        assert len(fields) <= 20
        start = datetime.date(int(params['dateRange.start.year']), int(params['dateRange.start.month']),
                              int(params['dateRange.start.day']))
        end = datetime.date(int(params['dateRange.end.year']), int(params['dateRange.end.month']),
                            int(params['dateRange.end.day']))
        elements = []
        day = start
        while day <= end:
            for campaign_id in campaign_ids:
                account_id = next(a for a, c in ACCOUNTS.items() if campaign_id in c)
                pivots = ([campaign_id] if pivot == 'CAMPAIGN' else ACCOUNTS[account_id][campaign_id])
                for pivot_id in pivots:
                    if value(pivot_id, day) % 4 == 0:
                        continue  # no data that day
                    urn = ('urn:li:sponsoredCampaign:{}' if pivot == 'CAMPAIGN' else 'urn:li:sponsoredCreative:{}').format(pivot_id)
                    row = {}
                    for field in fields:
                        if field == 'dateRange':
                            d = {'year': day.year, 'month': day.month, 'day': day.day}
                            row['dateRange'] = {'start': d, 'end': d}
                        elif field == 'pivotValues':
                            row['pivotValues'] = [urn]
                        elif field in ('costInLocalCurrency', 'costInUsd', 'conversionValueInLocalCurrency'):
                            row[field] = str(value(pivot_id, day, field))
                        else:
                            row[field] = value(pivot_id, day, field)
                    elements.append(row)
            day += datetime.timedelta(days=1)
        random.Random(url).shuffle(elements)
        return {'elements': elements[:self.row_cap], 'paging': {'count': 10000, 'start': 0, 'links': []}}


class Capture:
    def __init__(self):
        self.records = {}
        self.states = []

    def write_record(self, stream_name, record, time_extracted=None):
        self.records.setdefault(stream_name, []).append(json.dumps(record, sort_keys=True))

    def write_state(self, state):
        self.states.append(json.loads(json.dumps(state)))


def run_sync(client, catalog, selected, start_date, by_account, max_concurrency=4):
    capture = Capture()
    with mock.patch('singer.write_record', side_effect=capture.write_record), \
            mock.patch('singer.write_schema'), \
            mock.patch('singer.write_state', side_effect=capture.write_state):
        streams.Campaigns().sync_endpoint(
            client=client, catalog=catalog, state={}, page_size=100, start_date=start_date,
            selected_streams=list(selected), date_window_size=30,
            account_list=[str(a) for a in ACCOUNTS], skip_inactive_campaigns=False,
            max_concurrency=max_concurrency, daily_analytics_by_account=by_account,
            creatives_by_account=by_account)
    # the order differs (account-wide rows come per window, not per campaign): compare as sets
    return {name: sorted(rows) for name, rows in capture.records.items()}, capture.states


class DailyByAccountTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = selected_catalog(DAILY + ['creatives'])

    def setUp(self):
        self._params = {name: dict(streams.STREAMS[name].params) for name in DAILY + ['creatives']}
        streams.set_end_date(None)

    def tearDown(self):
        for name, params in self._params.items():
            streams.STREAMS[name].params = params
        streams.set_end_date(None)

    def start(self, days_ago):
        return (datetime.date.today() - datetime.timedelta(days=days_ago)).strftime('%Y-%m-%dT00:00:00Z')

    def test_same_records_and_bookmarks_as_per_campaign(self):
        for days_ago in (3, 75):
            old_records, old_states = run_sync(FakeLinkedIn(), self.catalog, DAILY + ['creatives'], self.start(days_ago), False)
            new_records, new_states = run_sync(FakeLinkedIn(), self.catalog, DAILY + ['creatives'], self.start(days_ago), True)
            self.assertEqual(set(old_records), set(DAILY + ['creatives']))
            for name in old_records:
                self.assertEqual(new_records[name], old_records[name], (days_ago, name))
            self.assertEqual(new_states[-1], old_states[-1])

    def test_far_fewer_calls(self):
        old, new = FakeLinkedIn(), FakeLinkedIn()
        run_sync(old, self.catalog, DAILY + ['creatives'], self.start(75), False)
        run_sync(new, self.catalog, DAILY + ['creatives'], self.start(75), True)
        per_campaign = [u for u in old.urls if 'campaigns[0]' in u]
        account_wide = [u for u in new.urls if 'accounts[0]' in u and 'DAILY' in u]
        self.assertFalse([u for u in new.urls if 'campaigns[0]' in u])
        # The fake's accounts have 1 to 3 campaigns; a real one has hundreds (the calls per
        # account do not grow with them).
        self.assertLessEqual(len(account_wide), len(per_campaign))
        self.assertEqual(len([u for u in new.urls if '/creatives' in u]), 4)  # 2 cursor pages per account

    def test_cut_answers_are_split_by_day_then_campaign(self):
        expected, _ = run_sync(FakeLinkedIn(), self.catalog, DAILY, self.start(40), False)
        for cap in (40, 7, 2):
            fake = FakeLinkedIn(row_cap=cap)
            with mock.patch.object(streams, 'ANALYTICS_ROW_CAP', cap):
                got, _ = run_sync(fake, self.catalog, DAILY, self.start(40), True)
            if cap >= 7:
                self.assertEqual(got, expected, cap)
            # at 2 rows a campaign-day can still be cut (as the per-campaign call was): fewer
            # rows, never other ones
            def keys(rows):
                return {(json.loads(r).get('pivot_value'), json.loads(r)['start_at']) for r in rows}
            for name in got:
                self.assertTrue(keys(got[name]) <= keys(expected[name]), cap)
            self.assertTrue([u for u in fake.urls if 'accounts[0]' in u])
        self.assertTrue([u for u in fake.urls if 'campaigns[0]' in u])  # the per-campaign last resort

    def test_end_date_bounds_every_window(self):
        end = datetime.date.today() - datetime.timedelta(days=50)
        streams.set_end_date(end.strftime('%Y-%m-%dT00:00:00Z'))
        for by_account in (False, True):
            fake = FakeLinkedIn()
            records, _ = run_sync(fake, self.catalog, DAILY, self.start(80), by_account)
            for url in fake.urls:
                _, params = parse_query(url)
                if 'dateRange.end.year' in params:
                    last = datetime.date(int(params['dateRange.end.year']), int(params['dateRange.end.month']),
                                         int(params['dateRange.end.day']))
                    self.assertLessEqual(last, end, url)
            for rows in records.values():
                for row in rows:
                    self.assertLessEqual(json.loads(row)['start_at'][:10], end.isoformat())

    def test_every_account_checks_active_campaigns_from_the_same_day(self):
        """v1.8.1: the second account's inactive-campaign check started at the day the first
        account's analytics reached, skipping campaigns active only before it."""
        fake = FakeLinkedIn()
        capture = Capture()
        with mock.patch('singer.write_record', side_effect=capture.write_record), \
                mock.patch('singer.write_schema'), mock.patch('singer.write_state'):
            streams.Campaigns().sync_endpoint(
                client=fake, catalog=self.catalog, state={}, page_size=100, start_date=self.start(40),
                selected_streams=list(DAILY), date_window_size=30, account_list=[str(a) for a in ACCOUNTS],
                skip_inactive_campaigns=True, max_concurrency=2)
        starts = set()
        for url in fake.urls:
            _, params = parse_query(url)
            if params.get('timeGranularity') == 'ALL':
                starts.add((params['dateRange.start.year'], params['dateRange.start.month'], params['dateRange.start.day']))
        self.assertEqual(len(starts), 1, starts)

    def test_last_day(self):
        today = datetime.date.today()
        self.assertEqual(streams.set_end_date(''), None)
        self.assertEqual(streams.last_day(), today)
        streams.set_end_date('2026-02-03T00:00:00Z')
        self.assertEqual(streams.last_day(), min(today, datetime.date(2026, 2, 3)))
        streams.set_end_date((today + datetime.timedelta(days=9)).isoformat())
        self.assertEqual(streams.last_day(), today)


if __name__ == '__main__':
    unittest.main()
