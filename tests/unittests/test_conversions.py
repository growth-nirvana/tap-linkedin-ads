"""
conversions and ad_analytics_by_creative_with_conversion_breakdown: requests, records, windows,
the row-cap split and the bookmark. A fake LinkedIn answers; no network, no tokens.
"""
import datetime
import json
import unittest
from unittest import mock

from singer import metadata

from tap_linkedin_ads import conversions, streams
from tap_linkedin_ads.discover import discover
from tap_linkedin_ads.schema import get_abs_path

NOW = datetime.datetime(2026, 11, 20, 12, 0, tzinfo=datetime.timezone.utc)
TODAY = datetime.date(2026, 11, 20)
BREAKDOWN = 'ad_analytics_by_creative_with_conversion_breakdown'


def selected_catalog(stream_names):
    catalog = discover()
    for name in stream_names:
        entry = catalog.get_stream(name)
        mdata = metadata.to_map(entry.metadata)
        for breadcrumb in mdata:
            mdata[breadcrumb]['selected'] = True
        entry.metadata = metadata.to_list(mdata)
    return catalog


def parse(url):
    path, _, query = url.partition('?')
    params = dict(part.partition('=')[::2] for part in query.split('&') if part)
    return path.rsplit('/', 1)[-1], params


def day_of(params, end):
    side = 'end' if end else 'start'
    return datetime.date(int(params['dateRange.{}.year'.format(side)]), int(params['dateRange.{}.month'.format(side)]),
                         int(params['dateRange.{}.day'.format(side)]))


def row(day, campaign, creative, conversion, total=1, post_click=1, value='0'):
    return {
        'dateRange': {'start': {'year': day.year, 'month': day.month, 'day': day.day},
                      'end': {'year': day.year, 'month': day.month, 'day': day.day}},
        'pivotValues': ['urn:li:sponsoredCampaign:{}'.format(campaign), 'urn:li:sponsoredCreative:{}'.format(creative),
                        'urn:lla:llaPartnerConversion:{}'.format(conversion)],
        'externalWebsiteConversions': total,
        'externalWebsitePostClickConversions': post_click,
        'externalWebsitePostViewConversions': total - post_click,
        'conversionValueInLocalCurrency': value,
        'viralExternalWebsiteConversions': 0,
        'viralExternalWebsitePostClickConversions': 0,
        'viralExternalWebsitePostViewConversions': 0,
    }


def conversion(conversion_id, account_id):
    return {
        'id': conversion_id,
        'account': 'urn:li:sponsoredAccount:{}'.format(account_id),
        'name': 'Conversion {}'.format(conversion_id),
        'type': 'LEAD',
        'enabled': True,
        'conversionMethod': 'INSIGHT_TAG',
        'attributionType': 'LAST_TOUCH_BY_CAMPAIGN',
        'postClickAttributionWindowSize': 30,
        'viewThroughAttributionWindowSize': 7,
        'valueType': 'FIXED',
        'value': {'amount': '12.5', 'currencyCode': 'USD'},
        'created': 1700000000000,
        'lastModified': 1700000500000,
        'lastCallbackAt': 1763000000000,
        'campaigns': ['urn:li:sponsoredCampaign:11'],
        'associatedCampaigns': [{'campaign': 'urn:li:sponsoredCampaign:11', 'associatedAt': 1700000100000,
                                 'conversion': 'urn:lla:llaPartnerConversion:{}'.format(conversion_id)}],
        'urlMatchRuleExpression': [[{'matchType': 'CONTAINS', 'matchValue': '/thanks'}]],
    }


class FakeLinkedIn:
    """adAnalytics statistics (CAMPAIGN, CREATIVE, CONVERSION) by account and date range, and
    the conversions account finder with start/count pages."""

    def __init__(self, rows=None, rules=None, cap=None):
        self.rows = rows or {}      # account id -> rows
        self.rules = rules or {}    # account id -> conversions
        self.cap = cap
        self.calls = []

    def get(self, url=None, path=None, endpoint=None, headers=None, **kwargs):
        resource, params = parse(url)
        self.calls.append((resource, params))
        if resource == 'conversions':
            assert headers.get('X-Restli-Protocol-Version') == '2.0.0'
            assert params['q'] == 'account'
            account = params['account'].rsplit('%3A', 1)[-1]
            rules = self.rules.get(account, [])
            start, count = int(params['start']), int(params['count'])
            return {'elements': rules[start:start + count],
                    'paging': {'start': start, 'count': count, 'total': len(rules), 'links': []}}
        assert resource == 'adAnalytics'
        assert params['q'] == 'statistics'
        assert [params['pivots[{}]'.format(i)] for i in range(3)] == ['CAMPAIGN', 'CREATIVE', 'CONVERSION']
        assert params['timeGranularity'] == 'DAILY'
        fields = params['fields'].split(',')
        assert len(fields) <= 20 and 'pivotValues' in fields and 'dateRange' in fields
        account = params['accounts[0]'].rsplit(':', 1)[-1]
        start, end = day_of(params, False), day_of(params, True)
        found = [r for r in self.rows.get(account, [])
                 if start <= datetime.date(**r['dateRange']['start']) <= end]
        if self.cap is not None and len(found) > self.cap:
            found = found[:self.cap]
        return {'elements': found, 'paging': {'start': 0, 'count': 10, 'links': []}}


class ConversionsTestCase(unittest.TestCase):

    def setUp(self):
        streams.set_lookback_days(None)
        self.addCleanup(streams.set_lookback_days, None)
        self.written = []
        patcher = mock.patch.object(
            streams.LinkedInAds, 'write_record',
            lambda stream, record, time_extracted: self.written.append((stream.tap_stream_id, record)))
        patcher.start()
        self.addCleanup(patcher.stop)
        now = mock.patch.object(streams.utils, 'now', return_value=NOW)
        now.start()
        self.addCleanup(now.stop)
        today = mock.patch.object(streams.datetime, 'date', wraps=datetime.date)
        fake_date = today.start()
        fake_date.today.return_value = TODAY
        self.addCleanup(today.stop)

    def records(self, stream_name):
        return [record for name, record in self.written if name == stream_name]

    def sync_breakdown(self, client, state=None, accounts=('1',), start_date='2026-11-01T00:00:00Z'):
        catalog = selected_catalog([BREAKDOWN])
        return streams.AdAnalyticsByCreativeWithConversionBreakdown().sync_endpoint(
            client=client, catalog=catalog, state=state or {}, page_size=100, start_date=start_date,
            selected_streams=[BREAKDOWN], date_window_size=30, account_list=list(accounts), max_concurrency=2)


class TestSchemas(unittest.TestCase):

    def test_conversion_record_matches_its_schema(self):
        record = conversions.conversion_record(conversion(5, 1), '1')
        with open(get_abs_path('schemas/conversions.json'), encoding='utf-8') as handle:
            schema = json.load(handle)
        self.assertEqual(set(record), set(schema['properties']))

    def test_discovery_lists_both_streams(self):
        catalog = discover()
        self.assertEqual(catalog.get_stream(BREAKDOWN).key_properties, ['creative_id', 'conversion_id', 'start_at'])
        self.assertEqual(catalog.get_stream('conversions').key_properties, ['id'])


class TestBreakdown(ConversionsTestCase):

    def test_rows_carry_ids_days_and_metrics(self):
        client = FakeLinkedIn(rows={'1': [row(datetime.date(2026, 11, 5), 11, 21, 31, total=3, post_click=2, value='4.50')]})
        total, bookmark = self.sync_breakdown(client)
        self.assertEqual(total, 1)
        record = self.records(BREAKDOWN)[0]
        self.assertEqual((record['account_id'], record['campaign_id'], record['creative_id'], record['conversion_id']),
                         (1, 11, 21, 31))
        self.assertEqual(record['conversion'], 'urn:lla:llaPartnerConversion:31')
        self.assertTrue(record['start_at'].startswith('2026-11-05T00:00:00'))
        self.assertEqual((record['external_website_conversions'], record['external_website_post_click_conversions'],
                          record['external_website_post_view_conversions']), (3, 2, 1))
        self.assertEqual(str(record['conversion_value_in_local_currency']), '4.5')
        # Read through today, so the next run starts its lookback from today.
        self.assertTrue(bookmark.startswith('2026-11-20T00:00:00'))

    def test_bookmark_moves_with_no_conversions(self):
        total, bookmark = self.sync_breakdown(FakeLinkedIn(), start_date='2025-01-01T00:00:00Z')
        self.assertEqual(total, 0)
        self.assertTrue(bookmark.startswith('2026-11-20T00:00:00'))

    def test_windows_from_the_30_day_lookback_per_account(self):
        client = FakeLinkedIn()
        self.sync_breakdown(client, state={'bookmarks': {BREAKDOWN: '2026-11-18T00:00:00Z'}}, accounts=('1', '2'))
        asked = [(p['accounts[0]'], day_of(p, False), day_of(p, True)) for _, p in client.calls]
        first, second = (datetime.date(2026, 10, 19), datetime.date(2026, 11, 18)), (datetime.date(2026, 11, 19), TODAY)
        self.assertEqual(asked, [('urn:li:sponsoredAccount:{}'.format(a),) + w for a in (1, 2) for w in (first, second)])

    def test_the_lookback_is_configurable(self):
        client = FakeLinkedIn()
        streams.set_lookback_days({BREAKDOWN: 7})
        self.sync_breakdown(client, state={'bookmarks': {BREAKDOWN: '2026-11-18T00:00:00Z'}})
        self.assertEqual([day_of(p, False) for _, p in client.calls], [datetime.date(2026, 11, 11)])

    def test_a_full_window_is_asked_again_by_day(self):
        days = [datetime.date(2026, 11, d) for d in (12, 13, 14)]
        rows = [row(day, 11, 21, c) for day in days for c in (31, 32)]
        client = FakeLinkedIn(rows={'1': rows}, cap=4)
        streams.set_lookback_days({BREAKDOWN: 8})
        with mock.patch.object(streams, 'ANALYTICS_ROW_LIMIT', 4):
            self.sync_breakdown(client, state={'bookmarks': {BREAKDOWN: '2026-11-19T00:00:00Z'}})
        self.assertEqual(len(self.records(BREAKDOWN)), 6)
        self.assertEqual(len(client.calls), 1 + 10)  # the window, then each day from the 11th to today

    def test_rows_before_the_lookback_are_not_written(self):
        client = FakeLinkedIn(rows={'1': [row(datetime.date(2026, 10, 18), 11, 21, 31)]})
        self.sync_breakdown(client, state={'bookmarks': {BREAKDOWN: '2026-11-18T00:00:00Z'}})
        self.assertEqual(self.records(BREAKDOWN), [])


class TestConversions(ConversionsTestCase):

    def test_every_page_of_every_account(self):
        client = FakeLinkedIn(rules={'1': [conversion(i, 1) for i in range(1, 4)], '2': [conversion(9, 2)]})
        catalog = selected_catalog(['conversions'])
        total, _ = streams.Conversions().sync_endpoint(
            client=client, catalog=catalog, state={}, page_size=2, start_date='2026-11-01T00:00:00Z',
            selected_streams=['conversions'], date_window_size=30, account_list=['1', '2'])
        self.assertEqual(total, 4)
        records = self.records('conversions')
        self.assertEqual([(r['id'], r['account_id']) for r in records], [(1, 1), (2, 1), (3, 1), (9, 2)])
        first = records[0]
        self.assertEqual((first['value_amount'], first['value_currency_code'], first['value_type']), (12.5, 'USD', 'FIXED'))
        self.assertEqual(first['associated_campaigns'][0]['campaign_id'], 11)
        self.assertTrue(first['created'].startswith('2023-11-14T22:13:20'))
        self.assertEqual(json.loads(first['url_match_rule_expression'])[0][0]['matchValue'], '/thanks')
        self.assertEqual(sum(1 for resource, _ in client.calls if resource == 'conversions'), 3)


class TestLookbackDays(unittest.TestCase):

    def tearDown(self):
        streams.set_lookback_days(None)

    def test_defaults_30_for_the_conversion_breakdown_and_7_for_the_rest(self):
        self.assertEqual(streams.set_lookback_days(None), {BREAKDOWN: 30})
        self.assertEqual(streams.lookback_days(BREAKDOWN), 30)
        for name in ('ad_analytics_by_campaign', 'ad_analytics_by_creative', 'ad_analytics_by_member_industry'):
            self.assertEqual(streams.lookback_days(name), 7)

    def test_daily_streams_take_their_own_days_and_monthly_ones_keep_7(self):
        days = streams.set_lookback_days(json.dumps({'ad_analytics_by_creative': 14, 'ad_analytics_by_member_industry': 30}))
        self.assertEqual(days, {BREAKDOWN: 30, 'ad_analytics_by_creative': 14})
        self.assertEqual(streams.lookback_days('ad_analytics_by_member_industry'), 7)

    def test_bad_days_are_refused(self):
        for bad in (0, 366, 'x'):
            with self.assertRaises(Exception):
                streams.set_lookback_days({BREAKDOWN: bad})

    def test_creative_windows_follow_their_lookback(self):
        streams.set_lookback_days({'ad_analytics_by_creative': 14})
        windows = streams.analytics_windows('2026-11-18T00:00:00Z', 30, TODAY, streams.lookback_days('ad_analytics_by_creative'))
        self.assertEqual(windows[0][0], datetime.date(2026, 11, 4))


if __name__ == '__main__':
    unittest.main()
