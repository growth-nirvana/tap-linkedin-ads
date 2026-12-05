"""
posts: the LinkedIn posts behind the ad accounts' creatives (Fivetran's POST_HISTORY and CONTENT,
one row per post).

A sponsored content creative points at its post in `content.reference` (urn:li:share:<id> or
urn:li:ugcPost:<id>). The posts are read with the Posts API's batch get,
`GET /rest/posts?ids=List(<urn>,...)` (Rest.li 2.0), BATCH_SIZE posts a call. Other references
(urn:li:adInMailContent:..., text ads with no reference) have no post and are not asked for.
https://learn.microsoft.com/en-us/linkedin/marketing/community-management/shares/posts-api#batch-get-posts

Columns follow Fivetran's POST_HISTORY (id, ad_context_dsc_name, commentary, ...) and its CONTENT
table prefixed `content_` (content_media_title, content_article_title, ...), plus account_id: the
ad account whose creative runs the post.

This module only collects references, builds requests and reshapes records; the stream is in
streams.py.
"""
import datetime
from urllib.parse import quote

POST_URN_PREFIXES = ('urn:li:share:', 'urn:li:ugcPost:')
# Posts per batch get. Tunneled as a POST body (client.request), so the URL's length is no limit.
BATCH_SIZE = 50
HEADERS = {'X-Restli-Protocol-Version': '2.0.0', 'X-RestLi-Method': 'BATCH_GET'}


def is_post(reference):
    return isinstance(reference, str) and reference.startswith(POST_URN_PREFIXES)


def post_type(urn):
    """Fivetran's `type`: SHARE or UGC_POST."""
    if urn.startswith('urn:li:share:'):
        return 'SHARE'
    if urn.startswith('urn:li:ugcPost:'):
        return 'UGC_POST'
    return None


def _day(value):
    """A YYYY-MM-DD (or ISO date-time) as a UTC datetime, else None."""
    if not value:
        return None
    try:
        day = datetime.date.fromisoformat(str(value)[:10])
    except ValueError:
        return None
    return datetime.datetime.combine(day, datetime.time(), tzinfo=datetime.timezone.utc)


def _when(value):
    """A creative's created/last-modified time (epoch ms from the API, or an ISO string)."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.datetime.fromtimestamp(value / 1000, tz=datetime.timezone.utc)
    try:
        return datetime.datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except ValueError:
        return None


class References:
    """The posts the run's creatives point at: urn -> the ad account of the first creative seen.

    since (a day): only the posts of creatives created or changed on or after it are kept (the
    connector's stream_since for posts, between its weekly full reads). None: every post.
    """

    def __init__(self, since=None):
        self.since = _day(since)
        self.accounts = {}
        self.creatives = 0
        self.skipped_unchanged = 0

    def add(self, creative):
        """Note one creative record (as the creatives stream reads it, before the Singer
        transform: account_id, content.reference, last_modified_at / created_at)."""
        reference = (creative.get('content') or {}).get('reference')
        if not is_post(reference):
            return
        self.creatives += 1
        if self.since is not None:
            changed = [t for t in (_when(creative.get('last_modified_at')), _when(creative.get('created_at'))) if t]
            if changed and max(changed) < self.since:
                self.skipped_unchanged += 1
                return
        account_id = creative.get('account_id')
        self.accounts.setdefault(reference, account_id)

    def batches(self, size=None):
        """The post URNs in lists of `size` (BATCH_SIZE), in the order they were first seen."""
        size = size or BATCH_SIZE
        urns = list(self.accounts)
        return [urns[i:i + size] for i in range(0, len(urns), size)]


def batch_url(base_url, urns):
    return '{}/posts?ids=List({})'.format(base_url, ','.join(quote(urn, safe='') for urn in urns))


def _ms(value):
    if value is None:
        return None
    return datetime.datetime.fromtimestamp(value / 1000, tz=datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


def content_columns(content):
    """Fivetran's CONTENT columns of one post (type_of_content: article, media, multi_image,
    carousel, poll, reference...), prefixed content_."""
    content = content or {}
    out = {'content_type_of_content': None}
    for kind in content:
        out['content_type_of_content'] = {'multiImage': 'multi_image'}.get(kind, kind)
        break
    media = content.get('media') or {}
    article = content.get('article') or {}
    poll = content.get('poll') or {}
    settings = poll.get('settings') or {}
    multi = content.get('multiImage') or {}
    carousel = content.get('carousel') or {}
    cards = carousel.get('cards') or []
    first_card_media = (cards[0].get('media') or {}) if cards else {}
    out.update({
        'content_media_id': media.get('id') or first_card_media.get('id'),
        'content_media_title': media.get('title') or first_card_media.get('title'),
        'content_media_alt_text': media.get('altText') or first_card_media.get('altText'),
        'content_article_title': article.get('title'),
        'content_article_description': article.get('description'),
        'content_article_source': article.get('source'),
        'content_article_thumbnail': article.get('thumbnail'),
        'content_article_thumbnail_alt_text': article.get('thumbnailAltText'),
        'content_multi_image_alt_text': multi.get('altText'),
        'content_multi_image_ids': [i.get('id') for i in multi.get('images') or [] if i.get('id')] or None,
        'content_carousel_card_count': len(cards) if cards else None,
        'content_poll_question': poll.get('question'),
        'content_poll_settings_duration': settings.get('duration'),
        'content_poll_settings_vote_selection_type': settings.get('voteSelectionType'),
        'content_poll_settings_is_voter_visible_to_author': settings.get('isVoterVisibleToAuthor'),
        'content_poll_unique_voters_count': poll.get('uniqueVotersCount'),
        'content_reference_id': (content.get('reference') or {}).get('id'),
    })
    return out


def post_record(element, account_id):
    """One post as Fivetran's POST_HISTORY columns, its CONTENT ones (content_*) and account_id."""
    ad_context = element.get('adContext') or {}
    distribution = element.get('distribution') or {}
    lifecycle = element.get('lifecycleStateInfo') or {}
    response = element.get('responseContext') or {}
    urn = element.get('id')
    record = {
        'id': urn,
        'type': post_type(urn) if urn else None,
        'account_id': account_id,
        'author': element.get('author'),
        'commentary': element.get('commentary'),
        'container_entity': element.get('container'),
        'visibility': element.get('visibility'),
        'lifecycle_state': element.get('lifecycleState'),
        'lifecycle_state_info_content_status': lifecycle.get('contentStatus'),
        'lifecycle_state_info_is_edited_by_author': lifecycle.get('isEditedByAuthor'),
        'lifecycle_state_info_review_status': lifecycle.get('reviewStatus'),
        'is_reshare_disabled_by_author': element.get('isReshareDisabledByAuthor'),
        'content_call_to_action_label': element.get('contentCallToActionLabel'),
        'content_landing_page': element.get('contentLandingPage'),
        'distribution_feed_distribution': distribution.get('feedDistribution'),
        'distribution_external_distribution_channels': distribution.get('thirdPartyDistributionChannels'),
        'ad_context_is_dsc': ad_context.get('isDsc'),
        'ad_context_dsc_name': ad_context.get('dscName'),
        'ad_context_dsc_ad_type': ad_context.get('dscAdType'),
        'ad_context_dsc_status': ad_context.get('dscStatus'),
        'ad_context_dsc_ad_account': ad_context.get('dscAdAccount'),
        'response_context_parent': response.get('parent'),
        'response_context_root': response.get('root'),
        'created_time': _ms(element.get('createdAt')),
        'last_modified_time': _ms(element.get('lastModifiedAt')),
        'first_published_at': _ms(element.get('publishedAt')),
    }
    record.update(content_columns(element.get('content')))
    return record
