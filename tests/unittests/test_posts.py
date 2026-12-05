"""
creatives' name and the posts stream: the posts behind the creatives, read with batch gets, as
Fivetran's POST_HISTORY and CONTENT columns. A fake LinkedIn answers; no network, no tokens.
"""
import json
import unittest
from unittest import mock
from urllib.parse import unquote

from tap_linkedin_ads import posts, streams
from tap_linkedin_ads.sync import sync

from test_daily_by_account import ACCOUNTS, Capture, FakeLinkedIn, selected_catalog

# Real answers of GET /rest/posts?ids=List(...) (version 202601, Blackbird, 2026-12-05), trimmed.
ARTICLE = {
    "id": "urn:li:share:7531211871752912897", "author": "urn:li:organization:7602597",
    "content": {"article": {"title": "Meet with Deepgram at AWS re:Invent", "source": "https://deepgram.com/events/aws-reinvent",
                            "thumbnail": "urn:li:image:D5610AQFT9iYWV4qOPQ"}},
    "adContext": {"isDsc": True, "dscName": "Scott Stephenson - V1", "dscAdType": "STANDARD", "dscStatus": "ACTIVE",
                  "dscAdAccount": "urn:li:sponsoredAccount:508356766"},
    "createdAt": 1795580833517, "commentary": "Heading to AWS re:Invent?", "visibility": "PUBLIC",
    "publishedAt": 1795580833517, "distribution": {"feedDistribution": "NONE", "thirdPartyDistributionChannels": []},
    "lastModifiedAt": 1795800153988, "lifecycleState": "PUBLISHED", "contentLandingPage": "https://deepgram.com/events/aws-reinvent",
    "lifecycleStateInfo": {"isEditedByAuthor": True}, "contentCallToActionLabel": "SIGN_UP", "isReshareDisabledByAuthor": False,
}
VIDEO = {
    "id": "urn:li:ugcPost:7531197570790965248", "author": "urn:li:organization:7602597",
    "content": {"media": {"id": "urn:li:video:D5610AQFktcgHa_xzkw", "title": "Context is everything."}},
    "adContext": {"isDsc": True, "dscName": "Context is Everything - Video 15s - Duck", "dscAdType": "VIDEO",
                  "dscStatus": "ACTIVE", "dscAdAccount": "urn:li:sponsoredAccount:508356766"},
    "createdAt": 1795577423959, "lastModifiedAt": 1795577426118, "lifecycleState": "PUBLISHED",
}
CAROUSEL = {
    "id": "urn:li:ugcPost:7526841442116390913",
    "content": {"carousel": {"cards": [{"media": {"id": "urn:li:image:D5610AQF1O1AVAwQ6gg", "title": "Ship AI faster."}},
                                       {"media": {"id": "urn:li:image:D5610AQGCNEG2V-WnaA", "title": "Ship AI faster."}}]}},
    "adContext": {"isDsc": True, "dscName": "brnd-x-amer-carousel", "dscAdType": "CAROUSEL"},
    "lastModifiedAt": 1794538844072,
}


def post_urn(creative_id):
    """The fake's creatives point at a share (even ids), an ugcPost (odd) or, every 5th, an InMail."""
    if creative_id % 5 == 0:
        return 'urn:li:adInMailContent:{}'.format(creative_id)
    return ('urn:li:share:{}' if creative_id % 2 == 0 else 'urn:li:ugcPost:{}').format(9000 + creative_id)


class FakeWithPosts(FakeLinkedIn):
    def __init__(self, gone=()):
        super().__init__()
        self.gone = set(gone)

    @staticmethod
    def creative_rows(account_id, campaign_ids):
        rows = FakeLinkedIn.creative_rows(account_id, campaign_ids)
        for row in rows:
            creative_id = int(row['id'].rsplit(':', 1)[1])
            row['name'] = 'creative {}'.format(creative_id)
            row['content'] = {'reference': post_urn(creative_id)}
        return rows

    def answer(self, url):
        path, _, query = url.partition('?')
        if not path.endswith('/posts'):
            return super().answer(url)
        assert query.startswith('ids=List(') and query.endswith(')'), query
        urns = [unquote(u) for u in query[len('ids=List('):-1].split(',')]
        assert len(urns) <= posts.BATCH_SIZE
        results, errors = {}, {}
        for urn in urns:
            if urn in self.gone:
                errors[urn] = {'status': 404, 'message': ''}
                continue
            results[urn] = {'id': urn, 'adContext': {'isDsc': True, 'dscName': 'ad ' + urn.rsplit(':', 1)[1]},
                            'content': {'media': {'id': 'urn:li:video:x', 'title': 'title ' + urn.rsplit(':', 1)[1]}},
                            'createdAt': 1700000000000, 'lastModifiedAt': 1700000000000 + int(urn.rsplit(':', 1)[1])}
        return {'results': results, 'errors': errors, 'statuses': {}}


def run(fake, selected, config=None):
    capture = Capture()
    catalog = selected_catalog(selected)
    config = {'start_date': '2026-11-01T00:00:00Z', 'accounts': ','.join(str(a) for a in ACCOUNTS), **(config or {})}
    with mock.patch('singer.write_record', side_effect=capture.write_record), \
            mock.patch('singer.write_schema') as write_schema, \
            mock.patch('singer.write_state', side_effect=capture.write_state):
        sync(fake, config, catalog, {})
    records = {name: [json.loads(r) for r in rows] for name, rows in capture.records.items()}
    return records, {c.args[0] for c in write_schema.call_args_list}


def every_creative():
    return [cr for campaigns in ACCOUNTS.values() for creatives in campaigns.values() for cr in creatives]


class PostRecordTestCase(unittest.TestCase):
    def test_article(self):
        record = posts.post_record(ARTICLE, 508356766)
        self.assertEqual(record['id'], 'urn:li:share:7531211871752912897')
        self.assertEqual(record['type'], 'SHARE')
        self.assertEqual(record['account_id'], 508356766)
        self.assertEqual(record['ad_context_dsc_name'], 'Scott Stephenson - V1')
        self.assertEqual(record['ad_context_dsc_ad_type'], 'STANDARD')
        self.assertIs(record['ad_context_is_dsc'], True)
        self.assertEqual(record['content_type_of_content'], 'article')
        self.assertEqual(record['content_article_title'], 'Meet with Deepgram at AWS re:Invent')
        self.assertIsNone(record['content_media_title'])
        self.assertEqual(record['content_call_to_action_label'], 'SIGN_UP')
        self.assertEqual(record['distribution_external_distribution_channels'], [])
        self.assertEqual(record['last_modified_time'], '2026-11-27T17:22:33.988000Z')
        self.assertEqual(record['first_published_at'], record['created_time'])

    def test_video_and_carousel(self):
        video = posts.post_record(VIDEO, 1)
        self.assertEqual((video['type'], video['content_type_of_content'], video['content_media_id'], video['content_media_title']),
                         ('UGC_POST', 'media', 'urn:li:video:D5610AQFktcgHa_xzkw', 'Context is everything.'))
        carousel = posts.post_record(CAROUSEL, 1)
        self.assertEqual(carousel['content_type_of_content'], 'carousel')
        self.assertEqual(carousel['content_carousel_card_count'], 2)
        self.assertEqual(carousel['content_media_title'], 'Ship AI faster.')

    def test_every_column_is_in_the_schema(self):
        schema = json.load(open(streams.__file__.replace('streams.py', 'schemas/posts.json')))
        for element in (ARTICLE, VIDEO, CAROUSEL, {}):
            self.assertEqual(set(posts.post_record(element, 1)) - set(schema['properties']), set())


class ReferencesTestCase(unittest.TestCase):
    def test_only_posts_once_each(self):
        refs = posts.References()
        refs.add({'account_id': 1, 'content': {'reference': 'urn:li:share:1'}})
        refs.add({'account_id': 2, 'content': {'reference': 'urn:li:share:1'}})
        refs.add({'account_id': 1, 'content': {'reference': 'urn:li:adInMailContent:5'}})
        refs.add({'account_id': 1, 'content': {'text_ad': {'headline': 'x'}}})
        refs.add({'account_id': 1})
        self.assertEqual(refs.accounts, {'urn:li:share:1': 1})

    def test_since_keeps_creatives_changed_or_created_from_that_day(self):
        refs = posts.References(since='2026-11-20')
        day = 1795132800000  # 2026-11-20T00:00:00Z
        refs.add({'account_id': 1, 'content': {'reference': 'urn:li:share:1'}, 'last_modified_at': day - 1})
        refs.add({'account_id': 1, 'content': {'reference': 'urn:li:share:2'}, 'last_modified_at': day})
        refs.add({'account_id': 1, 'content': {'reference': 'urn:li:share:3'}, 'created_at': day + 5,
                  'last_modified_at': day - 9})
        refs.add({'account_id': 1, 'content': {'reference': 'urn:li:share:4'}})  # no dates: read
        self.assertEqual(list(refs.accounts), ['urn:li:share:2', 'urn:li:share:3', 'urn:li:share:4'])
        self.assertEqual(refs.skipped_unchanged, 1)

    def test_batches(self):
        refs = posts.References()
        for i in range(posts.BATCH_SIZE * 2 + 1):
            refs.add({'account_id': 1, 'content': {'reference': 'urn:li:share:{}'.format(i)}})
        self.assertEqual([len(b) for b in refs.batches()], [posts.BATCH_SIZE, posts.BATCH_SIZE, 1])
        url = posts.batch_url('https://api.linkedin.com/rest', ['urn:li:share:1', 'urn:li:ugcPost:2'])
        self.assertEqual(url, 'https://api.linkedin.com/rest/posts?ids=List(urn%3Ali%3Ashare%3A1,urn%3Ali%3AugcPost%3A2)')


class PostsSyncTestCase(unittest.TestCase):
    def setUp(self):
        self._params = {name: dict(streams.STREAMS[name].params) for name in ('creatives', 'campaigns')}

    def tearDown(self):
        for name, params in self._params.items():
            streams.STREAMS[name].params = params
        streams.POST_REFERENCES = None
        streams.LIST_ONLY_STREAMS.clear()

    def expected_posts(self):
        return sorted({post_urn(cr) for cr in every_creative() if posts.is_post(post_urn(cr))})

    def test_creatives_carry_their_name(self):
        records, _ = run(FakeWithPosts(), ['creatives'])
        names = {r['id']: r['name'] for r in records['creatives']}
        self.assertEqual(names, {'urn:li:sponsoredCreative:{}'.format(cr): 'creative {}'.format(cr) for cr in every_creative()})
        self.assertNotIn('posts', records)

    def test_posts_alone_lists_creatives_without_writing_them(self):
        fake = FakeWithPosts()
        records, schemas = run(fake, ['posts'])
        self.assertEqual(set(records), {'posts'})
        self.assertNotIn('creatives', schemas)
        got = {r['id']: r for r in records['posts']}
        self.assertEqual(sorted(got), self.expected_posts())
        for urn, record in got.items():
            number = urn.rsplit(':', 1)[1]
            self.assertEqual(record['ad_context_dsc_name'], 'ad ' + number)
            self.assertEqual(record['content_media_title'], 'title ' + number)
            creative = int(number) - 9000
            account = next(a for a, c in ACCOUNTS.items() if any(creative in crs for crs in c.values()))
            self.assertEqual(record['account_id'], account)
        self.assertEqual(len([u for u in fake.urls if '/posts?' in u]), 1)  # 6 posts: one batch

    def test_posts_with_creatives_and_posts_gone(self):
        gone = self.expected_posts()[0]
        records, _ = run(FakeWithPosts(gone=[gone]), ['creatives', 'posts'])
        self.assertEqual(len(records['creatives']), len(every_creative()))
        self.assertEqual(sorted(r['id'] for r in records['posts']), self.expected_posts()[1:])

    def test_posts_in_batches(self):
        fake = FakeWithPosts()
        with mock.patch.object(posts, 'BATCH_SIZE', 2):
            records, _ = run(fake, ['posts'], {'max_concurrency': 3})
        self.assertEqual(sorted(r['id'] for r in records['posts']), self.expected_posts())
        self.assertEqual(len([u for u in fake.urls if '/posts?' in u]), 3)

    def test_stream_since_reads_only_changed_creatives_posts(self):
        # the fake's creatives were last modified in Nov 2023
        records, _ = run(FakeWithPosts(), ['posts'], {'stream_since': {'posts': '2026-12-01'}})
        self.assertNotIn('posts', records)
        records, _ = run(FakeWithPosts(), ['posts'], {'stream_since': {'posts': '2023-11-01'}})
        self.assertEqual(sorted(r['id'] for r in records['posts']), self.expected_posts())


if __name__ == '__main__':
    unittest.main()
