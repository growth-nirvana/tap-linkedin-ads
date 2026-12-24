import urllib.parse
import re
import collections
import copy
import datetime
import threading
import time
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
import singer
from singer import metrics, metadata, utils
from singer import Transformer, should_sync_field, UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer.utils import strptime_to_utc, strftime
from tap_linkedin_ads.transform import transform_json, snake_case_to_camel_case
from tap_linkedin_ads.urn_resolver import resolve_urns
from tap_linkedin_ads.client import (LinkedInBadRequestError, LinkedInForbiddenError, LinkedInNotFoundError,
                                     LinkedInUnauthorizedError)
from tap_linkedin_ads import leads
from tap_linkedin_ads import conversions
from tap_linkedin_ads import posts
import json

LOGGER = singer.get_logger()

def batch_resolve_urns(client, urns, endpoint, name_path, locale=None):
    """
    Generic function to resolve URNs in batch.
    Args:
        client: API client
        urns: Set of URNs to resolve
        endpoint: API endpoint to use ('geo', 'functions', or 'titles')
        name_path: Path to extract name from response (e.g. ['defaultLocalizedName', 'value'] or ['name', 'localized', 'en_US'])
        locale: Optional locale parameter for the API
    """
    return resolve_urns(client, urns, endpoint, locale)

# Below fields are a list of foreign keys(primary key of a parent) and replication keys that API can not accept in the parameters.
# We will skip these fields while passing selected fields in the API parameters.
FIELDS_UNAVAILABLE_FOR_AD_ANALYTICS = {
    'campaign',
    'campaignId',
    'startAt',
    'endAt',
    'creative',
    'creativeId',
    # `pivot` and `pivotValue` is not supported anymore, adding values within the code
    'pivot',
    'pivotValue',
    'pivotValueName'  # This field is not available in the API schema
}

ANALYTICS_STREAMS = [
    "ad_analytics_by_campaign",
    "ad_analytics_by_creative",
    "ad_analytics_by_member_company_size",
    "ad_analytics_by_member_industry",
    "ad_analytics_by_member_seniority",
    "ad_analytics_by_member_job_title",
    "ad_analytics_by_member_job_function",
    "ad_analytics_by_member_country_v2",
    "ad_analytics_by_member_region_v2",
    "ad_analytics_by_member_company",
    "ad_analytics_by_placement_name"
]

# Demographic and firmographic streams. `member_pivots_by_account` would pull these with
# one adAnalytics `statistics` call per account, pivoted by CAMPAIGN and the MEMBER_*
# value, but only for a stream whose pivot LinkedIn's statistics finder accepts (see
# STATISTICS_PIVOTS). None of the MEMBER_* pivots is accepted, so every one of these
# streams takes one `analytics` call per campaign.
MEMBER_PIVOT_STREAMS = [
    "ad_analytics_by_member_company_size",
    "ad_analytics_by_member_industry",
    "ad_analytics_by_member_seniority",
    "ad_analytics_by_member_job_title",
    "ad_analytics_by_member_job_function",
    "ad_analytics_by_member_country_v2",
    "ad_analytics_by_member_region_v2",
    "ad_analytics_by_member_company",
]

# The pivots LinkedIn's statistics finder (q=statistics, the only finder taking more than
# one pivot) accepts, from "Statistics Finder Query Parameters" in
# https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting-schema
# (versions 202511 to 202610). The MEMBER_* demographic pivots are listed only for the
# analytics finder (one pivot per call); asking statistics for one gets HTTP 400
# '"MEMBER_COMPANY_SIZE" is not an enum symbol'. So a demographic row can only be tied to
# its campaign by asking one campaign at a time.
STATISTICS_PIVOTS = frozenset([
    'COMPANY', 'ACCOUNT', 'SHARE', 'CAMPAIGN', 'CREATIVE', 'CAMPAIGN_GROUP', 'CONVERSION',
    'CONVERSATION_NODE', 'CONVERSATION_NODE_OPTION_INDEX', 'SERVING_LOCATION', 'OBJECTIVE_TYPE',
    'CARD_INDEX', 'PLACEMENT_NAME', 'IMPRESSION_DEVICE_TYPE', 'EVENT_STAGE',
])

# How many days before its bookmark each analytics stream starts reading again (late data:
# LinkedIn revises recent days; conversions keep arriving for as long as a conversion's
# attribution window). 7 for every stream unless listed here; a run's config can change the
# daily streams' (`lookback_days_by_stream`, set_lookback_days). The monthly streams stay at 7:
# Aria's connector moves their bookmarks so 7 days back lands on the first of a month.
DEFAULT_LOOKBACK_DAYS = 7
STREAM_DEFAULT_LOOKBACK_DAYS = {
    "ad_analytics_by_creative_with_conversion_breakdown": 30,
}
CONFIGURABLE_LOOKBACK_STREAMS = (
    "ad_analytics_by_campaign",
    "ad_analytics_by_creative",
    "ad_analytics_by_creative_with_conversion_breakdown",
)
MAX_LOOKBACK_DAYS = 365
_lookback_days_by_stream = dict(STREAM_DEFAULT_LOOKBACK_DAYS)


def set_lookback_days(overrides):
    """This run's lookback per stream: the defaults, then `overrides` ({stream: days}) for the
    streams in CONFIGURABLE_LOOKBACK_STREAMS. Returns the map in use."""
    global _lookback_days_by_stream  # pylint: disable=global-statement
    days = dict(STREAM_DEFAULT_LOOKBACK_DAYS)
    if isinstance(overrides, str):
        overrides = json.loads(overrides) if overrides.strip() else {}
    _lookback_days_by_stream = days  # defaults first, so the warning below names them
    for stream_name, value in (overrides or {}).items():
        if stream_name not in CONFIGURABLE_LOOKBACK_STREAMS:
            LOGGER.warning('lookback_days_by_stream: %s keeps %s days (only %s can change)',
                           stream_name, lookback_days(stream_name), ', '.join(CONFIGURABLE_LOOKBACK_STREAMS))
            continue
        try:
            value = int(value)
        except (TypeError, ValueError):
            raise Exception('lookback_days_by_stream.{} must be a whole number of days'.format(stream_name)) from None
        if not 1 <= value <= MAX_LOOKBACK_DAYS:
            raise Exception('lookback_days_by_stream.{} must be 1 to {} days'.format(stream_name, MAX_LOOKBACK_DAYS))
        days[stream_name] = value
    _lookback_days_by_stream = days
    return dict(days)


def lookback_days(stream_name):
    """Days before its bookmark that stream_name starts reading again."""
    return _lookback_days_by_stream.get(stream_name, DEFAULT_LOOKBACK_DAYS)


# The config's end_date: the last day any analytics window reads (set_end_date). None: today.
# Until v1.8.0 the analytics streams ignored it and read to today, so a history chunk
# (start_date 2026-01-01, end_date 2026-02-03, run on 2026-12-01) read eleven months per campaign.
_end_date = None


def set_end_date(value):
    """This run's last analytics day from the config's end_date (a date or datetime string);
    None or '' for today. Returns the date in use, or None."""
    global _end_date  # pylint: disable=global-statement
    if value in (None, ''):
        _end_date = None
    else:
        _end_date = strptime_to_utc(str(value)).date()
    return _end_date


def last_day():
    """The last day the analytics windows read: end_date, or today when that is earlier."""
    today = datetime.date.today()
    return min(today, _end_date) if _end_date else today


# API errors that are about one stream's request (a bad parameter, no access to that
# report). One of these ends that stream only; the others keep syncing and the tap exits
# non-zero at the end (StreamSyncErrors). Sign-in, rate limit and server errors still stop
# the run, as every stream would hit them.
STREAM_ERRORS = (LinkedInBadRequestError, LinkedInForbiddenError, LinkedInNotFoundError)


class StreamSyncErrors(Exception):
    """Raised once every other stream is done when one or more streams failed.

    The first line names the failed streams (`Streams failed: a, b`); one line per stream
    follows with its error.
    """

    def __init__(self, failed_streams):
        self.failed_streams = dict(failed_streams)
        lines = ['Streams failed: {}'.format(', '.join(sorted(self.failed_streams)))]
        lines += ['{}: {}'.format(name, self.failed_streams[name]) for name in sorted(self.failed_streams)]
        super().__init__('\n'.join(lines))


def record_stream_failure(failed_streams, stream_name, error):
    """Note that stream_name failed (the first error is kept) and log it."""
    if failed_streams is None or stream_name in failed_streams:
        return
    failed_streams[stream_name] = str(error) or error.__class__.__name__
    LOGGER.error('%s failed; skipping the rest of this stream and syncing the others: %s',
                 stream_name, failed_streams[stream_name])


def pivots_by_account(stream_name):
    """True when stream_name can be pulled with one account-wide statistics call."""
    return (stream_name in MEMBER_PIVOT_STREAMS
            and STREAMS[stream_name].params.get('pivot') in STATISTICS_PIVOTS)


# adAnalytics answers are not paged and LinkedIn caps them (15,000 rows); the tap also
# asks for count=10000. A page that comes back this full may be cut short, so the
# account-wide call for that window is redone one campaign at a time (the old path).
ANALYTICS_ROW_LIMIT = 10000

DEFAULT_MAX_CONCURRENCY = 4
MAX_CONCURRENCY_LIMIT = 8

# LinkedIn has a max of 20 fields per request. We cap the chunks at 18
# to make sure there's always room for us to append `dateRange`, and `pivotValues`
MAX_CHUNK_LENGTH = 18

CAMPAIGN_URN_PREFIX = 'urn:li:sponsoredCampaign:'

CURSOR_BASED_PAGINATION_STREAMS = ["accounts", "campaign_groups", "campaigns", "creatives"]
CURSOR_PAGE_SIZE = 1000
# creatives stay at 100: pages of 1,000 got HTTP 500 after 20 s for 17 of 30 pages on aria_93's
# daily sync (2026-12-01, each retried by the backoff); listed per account (creatives_by_account)
# that is still a page per 100 creatives, not a call per campaign.
CURSOR_PAGE_SIZES = {"creatives": 100}
NEW_PATH_STREAMS = ["campaign_groups", "campaigns", "creatives"]
BASE_URL = 'https://api.linkedin.com/rest'

# The posts stream reads the posts the run's creatives point at (posts.References): while it is
# selected, the creatives stream notes them here as it lists them. Set by sync.sync.
POST_REFERENCES = None
# Streams listed only for another stream (creatives for posts, when creatives isn't selected):
# read but not written.
LIST_ONLY_STREAMS = set()

def write_bookmark(state, value, stream_name):
    """
    Write the bookmark in the state corresponding to the stream.
    """
    if 'bookmarks' not in state:
        state['bookmarks'] = {}
    state['bookmarks'][stream_name] = value
    LOGGER.info('Write state for stream: %s, value: %s', stream_name, value)
    singer.write_state(state)

def selected_fields(catalog_for_stream):
    """
    Get all selected fields of given streams
    """
    mdata = metadata.to_map(catalog_for_stream.metadata)
    fields = catalog_for_stream.schema.properties.keys()

    selected_fields_list = []
    # Loop through all fields of the given stream
    for field in fields:
        field_metadata = mdata.get(('properties', field))
        if should_sync_field(field_metadata.get('inclusion'), field_metadata.get('selected')):
            selected_fields_list.append(field)

    return selected_fields_list

def split_into_chunks(fields, chunk_length):
    """
    Return list of chunk_length fields for total fields.
    Example:

    Args: fields = [1, 2, 3, 4, 5], chunk_length = 2
    Return: [[1, 2], [3, 4], [5]]
    """
    return (fields[x:x+chunk_length] for x in range(0, len(fields), chunk_length))

def sync_analytics_endpoint(client, stream_name, path, query_string):
    """
    Call API for analytics endpoint and return all pages of records.
    """
    page = 1
    next_url = 'https://api.linkedin.com/rest/{}?{}'.format(path, query_string)

    # Loop until the last page
    while next_url:
        LOGGER.info('URL for %s: %s', stream_name, next_url)

        data = client.get(url=next_url, endpoint=stream_name)
        yield data
        # Fetch next page
        next_url = get_next_url(stream_name, next_url, data)

        LOGGER.info('%s: Synced page %s', stream_name, page)
        page = page + 1

def active_campaign_ids(client, account_id, window_start, today):
    """
    Ids of the account's campaigns with any analytics rows from window_start to today.

    One account-level adAnalytics call (pivot CAMPAIGN, granularity ALL). LinkedIn only
    returns rows for campaigns that have data, so a campaign missing here has nothing
    for any analytics stream in the window and its per-campaign calls can be skipped.
    Returns None when the call fails; the caller then syncs every campaign, as it
    also does when the answer is empty.
    """
    params = {
        'q': 'analytics',
        'pivot': 'CAMPAIGN',
        'timeGranularity': 'ALL',
        'accounts[0]': 'urn:li:sponsoredAccount:{}'.format(account_id),
        'dateRange.start.day': window_start.day,
        'dateRange.start.month': window_start.month,
        'dateRange.start.year': window_start.year,
        'dateRange.end.day': today.day,
        'dateRange.end.month': today.month,
        'dateRange.end.year': today.year,
        'fields': 'pivotValues,impressions,clicks,costInLocalCurrency',
        'count': 10000,
    }
    query_string = '&'.join(['%s=%s' % (key, value) for (key, value) in params.items()])
    try:
        active = set()
        for page in sync_analytics_endpoint(client, 'active_campaigns', 'adAnalytics', query_string):
            for element in page.get('elements') or []:
                for urn in element.get('pivotValues') or []:
                    campaign_id = urn.split(':')[-1]
                    if campaign_id.isdigit():
                        active.add(int(campaign_id))
        return active
    except Exception as err:  # pylint: disable=broad-except
        LOGGER.warning('Could not list active campaigns for account %s (%s); syncing every campaign', account_id, err)
        return None


def analytics_window_start(child_bookmarks, start_date):
    """The earliest day any analytics child will request (its bookmark less its lookback)."""
    starts = [strptime_to_utc(value) - timedelta(days=lookback_days(name))
              for name, value in child_bookmarks.items() if name in ANALYTICS_STREAMS and value]
    earliest = min(starts, default=strptime_to_utc(start_date) - timedelta(days=DEFAULT_LOOKBACK_DAYS))
    return earliest.date()


def get_next_url(stream_name, next_url, data):
    """
    Prepare and return the URL to fetch the next page of records.
    """
    if stream_name in CURSOR_BASED_PAGINATION_STREAMS:
        next_page_token = data.get('metadata', {}).get('nextPageToken', None)
        if next_page_token:
            if 'pageToken=' in next_url:
                next_url = re.sub(r'pageToken=[^&]+', 'pageToken={}'.format(next_page_token), next_url)
            else:
                next_url = next_url + "&pageToken={}".format(next_page_token)
        else:
            next_url = None
    else:
        # handles index based paination
        next_url = None
        links = data.get('paging', {}).get('links', [])
        for link in links:
            rel = link.get('rel')
            if rel == 'next':
                href = link.get('href')
                if href:
                    # url must be kept encoded for the creatives endpoint.
                    # Ref - https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-creatives?view=li-lms-2023-01&tabs=http#sample-request-3
                    if "rest/creatives" in href or "rest/posts" in href:
                        return 'https://api.linkedin.com{}'.format(href)
                    # Prepare next page URL
                    next_url = 'https://api.linkedin.com{}'.format(urllib.parse.unquote(href))
    return next_url

def shift_sync_window(params, today, date_window_size, forced_window_size=None):
    """
    Move ahead date window by date_window_size and update params with the new date window.

    LinkedIn's adAnalytics `dateRange` includes its end date, so the next window
    starts the day after the current window's end. Starting on the end date would
    request (and emit) the boundary day twice.

    Once the current window already ends on `today`, the returned start is after
    the returned end; callers stop on `start > end`.
    """
    current_end = datetime.date(
        year=params['dateRange.end.year'],
        month=params['dateRange.end.month'],
        day=params['dateRange.end.day'],
    )

    new_start = current_end + timedelta(days=1)
    new_end = min(today, current_end + timedelta(days=(forced_window_size if forced_window_size else date_window_size)))

    new_params = {**params,
                  'dateRange.start.day': new_start.day,
                  'dateRange.start.month': new_start.month,
                  'dateRange.start.year': new_start.year,
                  'dateRange.end.day': new_end.day,
                  'dateRange.end.month': new_end.month,
                  'dateRange.end.year': new_end.year,}
    return new_start, new_end, new_params

# Name lookups for the pivot values of each stream
RESOLUTION_CONFIGS = {
    "ad_analytics_by_member_country_v2": {
        "endpoint": "geo",
        "locale": "(language:en,country:US)"
    },
    "ad_analytics_by_member_region_v2": {
        "endpoint": "geo",
        "locale": "(language:en,country:US)"
    },
    "ad_analytics_by_member_job_function": {
        "endpoint": "functions",
        "name_path": ['name', 'localized', 'en_US'],
        "locale": "en_US"
    },
    "ad_analytics_by_member_job_title": {
        "endpoint": "titles",
        "name_path": ['name', 'localized', 'en_US'],
        "locale": "en_US"
    },
    "ad_analytics_by_member_industry": {
        "endpoint": "industries",
        "name_path": ['name', 'localized', 'en_US'],
        "locale": "(language:en,country:US)"
    },
    "ad_analytics_by_member_company": {
        "endpoint": "organizations",
        "name_path": ['name', 'localized', 'en_US']
    },
    "ad_analytics_by_member_seniority": {
        "endpoint": "seniorities",
        "name_path": ["name", "localized", "en_US"],
        "locale": None
    },
}


def merge_responses(pivot, data, client=None, stream_name=None, parent_id=None):
    """
    Prepare map with key as primary key and value as the record itself for analytics streams.
    The primary key is a combination of pivotValue and start date fields value.
    Update existing records with the same primary key value.

    When ``parent_id`` is supplied (the sponsored campaign id from the parent
    ``campaigns`` sync), each element is tagged with its campaign URN so the
    downstream URN -> _id transforms produce ``campaign`` / ``campaign_id`` for
    the demographic and firmographic pivots (which do not carry the campaign in
    the API response itself).
    """
    full_records = {}
    urns_to_resolve = set()

    campaign_urn = 'urn:li:sponsoredCampaign:{}'.format(parent_id) if parent_id else None

    for page in data:
        # Loop through each record of the page
        for element in page:
            temp_start = element['dateRange']['start']
            temp_pivotValue = element['pivotValues'][0]
            # adding pivot and pivot_value to make it compatible with the previous tap version
            element['pivot'] = pivot
            element["pivot_value"] = temp_pivotValue
            # Demographic/firmographic pivots (MEMBER_*) do not include the
            # campaign in the API response. Stamp the parent campaign URN so
            # `transform_urn` derives `campaign_id` (matching the schema).
            if campaign_urn and 'campaign' not in element:
                element['campaign'] = campaign_urn

            # Collect URNs for resolution
            if client and stream_name in RESOLUTION_CONFIGS:
                urns_to_resolve.add(temp_pivotValue)

            string_start = '{}-{}-{}'.format(temp_start['year'], temp_start['month'], temp_start['day'])
            primary_key = (temp_pivotValue, string_start)
            if primary_key in full_records:
                # Update existing record with same primary key
                full_records[primary_key].update(element)
            else:
                full_records[primary_key] = element

    # Resolve names if needed
    if client and stream_name in RESOLUTION_CONFIGS:
        resolve_pivot_value_names(client, stream_name, urns_to_resolve, full_records.values())

    return full_records


def resolve_pivot_value_names(client, stream_name, urns_to_resolve, records):
    """Set `pivot_value_name` on each record from the stream's name lookup."""
    config = RESOLUTION_CONFIGS[stream_name]
    resolved_names = batch_resolve_urns(
        client,
        urns_to_resolve,
        config["endpoint"],
        config.get("name_path"),
        config.get("locale")
    )
    # Update records with resolved names
    for record in records:
        code = record["pivot_value"].split(':')[-1]
        record["pivot_value_name"] = resolved_names.get(code, code)

def analytics_field_chunks(catalog, stream_name):
    """
    The `fields` lists for one analytics window: a first call for just `dateRange` and
    `pivotValues`, then the selected metrics in groups of MAX_CHUNK_LENGTH, each with
    `dateRange` and `pivotValues` added so the answers can be merged on them.
    """
    # Here, valid_selected_fields is a list of fields that the user has selected.
    # API accepts these fields in the parameter and returns its value in the response.
    valid_selected_fields = [snake_case_to_camel_case(field)
                             for field in selected_fields(catalog.get_stream(stream_name))
                             if snake_case_to_camel_case(field) not in FIELDS_UNAVAILABLE_FOR_AD_ANALYTICS]

    # When testing the API, if the fields in `field` all return `0` then
    # the API returns its empty response.

    # However, the API distinguishes between a day with non-null values
    # (even if this means the values are all `0`) and a day with null
    # values. We found that requesting these fields gives you the days with
    # non-null values
    first_chunk = [['dateRange', 'pivotValues']]

    chunks = first_chunk + list(split_into_chunks(valid_selected_fields, MAX_CHUNK_LENGTH))

    # We have to append these fields in order to ensure we get them back
    # so that we can create the composite primary key for the record and
    # to merge the multiple responses based on this primary key
    for chunk in chunks:
        for field in ['dateRange', 'pivotValues']:
            if field not in chunk:
                chunk.append(field)
    return chunks


def analytics_windows(last_datetime, date_window_size, today, lookback=DEFAULT_LOOKBACK_DAYS):
    """
    The (start, end) date ranges `sync_ad_analytics` requests, in order: from `lookback`
    days before the bookmark to today, the first window date_window_size + 1 days long and
    the rest date_window_size days (both ends are included by LinkedIn).
    """
    window_start = (strptime_to_utc(last_datetime) - timedelta(days=lookback)).date()
    window_end = min(window_start + timedelta(days=date_window_size), today)
    window_start = min(window_start, today, window_end)
    windows = []
    while window_end <= today:
        windows.append((window_start, window_end))
        if window_end >= today:
            break
        window_start = window_end + timedelta(days=1)
        window_end = min(today, window_end + timedelta(days=date_window_size))
    return windows


def month_windows(last_datetime, today, lookback=DEFAULT_LOOKBACK_DAYS):
    """
    The (start, end) date ranges of a MONTHLY stream: whole calendar months, from the month
    holding `lookback` days before the bookmark through today (the last one ends today).

    LinkedIn labels a MONTHLY row with its whole month whatever window asked for it, so a
    window ending mid-month gave two rows for that month, each covering part of it, and the
    parts' approximate metrics do not add up to the month's (costInUsd came back missing or
    different). One window per month gives the one row LinkedIn, and Fivetran, has for it.
    """
    start = (strptime_to_utc(last_datetime) - timedelta(days=lookback)).date().replace(day=1)
    start = min(start, today.replace(day=1))
    windows = []
    while start <= today:
        next_month = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        windows.append((start, min(next_month - timedelta(days=1), today)))
        start = next_month
    return windows


def is_monthly(stream_name):
    return STREAMS[stream_name].params.get('timeGranularity') == 'MONTHLY'


def month_params(window_start, window_end):
    """The adAnalytics dateRange params of one window."""
    return {'dateRange.start.day': window_start.day,
            'dateRange.start.month': window_start.month,
            'dateRange.start.year': window_start.year,
            'dateRange.end.day': window_end.day,
            'dateRange.end.month': window_end.month,
            'dateRange.end.year': window_end.year}


def stream_windows(stream_name, last_datetime, date_window_size, today, lookback):
    """The windows one analytics stream reads: calendar months for MONTHLY, else analytics_windows."""
    if is_monthly(stream_name):
        return month_windows(last_datetime, today, lookback)
    return analytics_windows(last_datetime, date_window_size, today, lookback)


def normalize_max_concurrency(value):
    """`max_concurrency` from the config as an int from 1 to MAX_CONCURRENCY_LIMIT."""
    if value in (None, ''):
        return DEFAULT_MAX_CONCURRENCY
    try:
        value = int(value)
    except (TypeError, ValueError):
        LOGGER.warning('Invalid max_concurrency %r; using %s', value, DEFAULT_MAX_CONCURRENCY)
        return DEFAULT_MAX_CONCURRENCY
    if value > MAX_CONCURRENCY_LIMIT:
        LOGGER.warning('max_concurrency %s is above %s; using %s', value, MAX_CONCURRENCY_LIMIT, MAX_CONCURRENCY_LIMIT)
    return max(1, min(value, MAX_CONCURRENCY_LIMIT))


_NOTHING = object()


def run_ordered(func, items, max_concurrency):
    """
    Yield func(item) for each item, in the order of `items`, running up to
    max_concurrency calls at once. Results are handed back in input order whatever
    order the calls finish in, so everything downstream (records, bookmarks) stays
    deterministic. The first error is raised and the calls not yet started are dropped.
    """
    items = list(items)
    if max_concurrency <= 1 or len(items) <= 1:
        for item in items:
            yield func(item)
        return
    # At most 2 x max_concurrency calls are submitted ahead of the one being handed back: the
    # answers waiting to be written stay bounded (v1.8.3). Submitting them all at once let the
    # calls outrun the writer: Blackbird's 11-month re-pull held 1.9 GB of answers in the tap.
    ahead = 2 * max_concurrency
    with ThreadPoolExecutor(max_workers=max_concurrency, thread_name_prefix='linkedin-analytics') as pool:
        pending = collections.deque(pool.submit(func, item) for item in items[:ahead])
        rest = iter(items[ahead:])
        try:
            while pending:
                result = pending.popleft().result()
                following = next(rest, _NOTHING)
                if following is not _NOTHING:
                    pending.append(pool.submit(func, following))
                yield result
        finally:
            for future in pending:
                future.cancel()


def campaign_id_of(urn):
    """The numeric id of a sponsoredCampaign URN, else None."""
    if isinstance(urn, str) and urn.startswith(CAMPAIGN_URN_PREFIX):
        campaign_id = urn[len(CAMPAIGN_URN_PREFIX):]
        if campaign_id.isdigit():
            return int(campaign_id)
    return None


def member_pivot_params(stream_name, account_id, window, fields, campaign_id=None):
    """
    adAnalytics `statistics` query for one MEMBER_* stream, account and window,
    pivoted by CAMPAIGN and the stream's member pivot (Rest.li 1.0 query syntax, as
    the tap's other adAnalytics calls). `campaign_id` narrows it to one campaign.
    """
    stream_params = STREAMS[stream_name].params
    window_start, window_end = window
    params = {
        'q': 'statistics',
        'pivots[0]': 'CAMPAIGN',
        'pivots[1]': stream_params['pivot'],
        'timeGranularity': stream_params['timeGranularity'],
        'accounts[0]': 'urn:li:sponsoredAccount:{}'.format(account_id),
    }
    if campaign_id is not None:
        params['campaigns[0]'] = '{}{}'.format(CAMPAIGN_URN_PREFIX, campaign_id)
    params.update({
        'dateRange.start.day': window_start.day,
        'dateRange.start.month': window_start.month,
        'dateRange.start.year': window_start.year,
        'dateRange.end.day': window_end.day,
        'dateRange.end.month': window_end.month,
        'dateRange.end.year': window_end.year,
        'fields': ','.join(fields),
        'start': 0,
        'count': stream_params.get('count', ANALYTICS_ROW_LIMIT),
    })
    return params


def fetch_analytics_rows(client, stream_name, params, row_limit=None):
    """
    All rows of one adAnalytics query, following `next` links if LinkedIn sends any.
    Returns (rows, maybe_truncated): a page holding ANALYTICS_ROW_LIMIT rows or more
    with no next link may have been cut short by LinkedIn.
    """
    query_string = '&'.join(['%s=%s' % (key, value) for (key, value) in params.items()])
    rows = []
    maybe_truncated = False
    for page in sync_analytics_endpoint(client, stream_name, 'adAnalytics', query_string):
        elements = page.get('elements') or []
        rows.extend(elements)
        if len(elements) >= (row_limit or ANALYTICS_ROW_LIMIT) and not get_next_url(stream_name, '', page):
            maybe_truncated = True
    return rows, maybe_truncated


def fetch_member_window(client, stream_name, account_id, window, chunks, campaign_ids):
    """
    Every field chunk of one MEMBER_* stream for one account and window, as a list of
    row lists (one per chunk, in chunk order) for merge_account_responses.

    One account-wide call per chunk covers all campaigns. If any chunk may have hit
    LinkedIn's row cap, the window is fetched again one campaign at a time instead.
    (Splitting the date range would change the MONTHLY rows' start dates; splitting by
    campaign gives the same rows the per-campaign path did.)
    """
    responses = []
    for chunk in chunks:
        rows, maybe_truncated = fetch_analytics_rows(
            client, stream_name, member_pivot_params(stream_name, account_id, window, chunk))
        if maybe_truncated:
            LOGGER.warning('%s: account %s, %s to %s reached %s rows; fetching it per campaign',
                           stream_name, account_id, window[0], window[1], ANALYTICS_ROW_LIMIT)
            return fetch_member_window_per_campaign(client, stream_name, account_id, window, chunks, campaign_ids)
        responses.append(rows)
    return responses


def fetch_member_window_per_campaign(client, stream_name, account_id, window, chunks, campaign_ids):
    """The fallback of fetch_member_window: the same query once per campaign."""
    responses = []
    for campaign_id in campaign_ids:
        for chunk in chunks:
            rows, maybe_truncated = fetch_analytics_rows(
                client, stream_name,
                member_pivot_params(stream_name, account_id, window, chunk, campaign_id=campaign_id))
            if maybe_truncated:
                LOGGER.warning('%s: campaign %s, %s to %s reached %s rows; LinkedIn may have dropped some',
                               stream_name, campaign_id, window[0], window[1], ANALYTICS_ROW_LIMIT)
            responses.append(rows)
    return responses


def merge_account_responses(pivot, data, client, stream_name, campaign_ids):
    """
    merge_responses for the account-wide MEMBER_* calls, whose rows carry
    pivotValues [campaign URN, member URN].

    Each row is reshaped to what the per-campaign call returned: `pivotValues` holds
    just the member URN, `pivot` / `pivot_value` are the member pivot, and `campaign`
    is the campaign URN (so `campaign_id` is filled). Rows are merged on
    (campaign, member value, start date). Only campaigns listed by the campaigns
    stream are kept, as the per-campaign path only asked for those.

    Returns the records in a fixed order: campaign (in campaign_ids order), then
    start date, then member value.
    """
    order = {campaign_id: index for index, campaign_id in enumerate(campaign_ids)}
    full_records = {}
    urns_to_resolve = set()
    dropped = 0

    for page in data:
        for element in page:
            pivot_values = element.get('pivotValues') or []
            campaign_urn = next((v for v in pivot_values if campaign_id_of(v) is not None), None)
            member_values = [v for v in pivot_values if v != campaign_urn]
            campaign_id = campaign_id_of(campaign_urn)
            if campaign_id not in order or not member_values:
                dropped += 1
                continue
            member_value = member_values[0]
            element['pivotValues'] = [member_value]
            element['pivot'] = pivot
            element['pivot_value'] = member_value
            if 'campaign' not in element:
                element['campaign'] = campaign_urn

            if client and stream_name in RESOLUTION_CONFIGS:
                urns_to_resolve.add(member_value)

            temp_start = element['dateRange']['start']
            start_key = (temp_start['year'], temp_start['month'], temp_start['day'])
            primary_key = (order[campaign_id], start_key, member_value)
            if primary_key in full_records:
                full_records[primary_key].update(element)
            else:
                full_records[primary_key] = element

    if dropped:
        LOGGER.info('%s: skipped %s rows for campaigns the campaigns stream did not list', stream_name, dropped)

    records = [full_records[key] for key in sorted(full_records)]
    if client and stream_name in RESOLUTION_CONFIGS:
        resolve_pivot_value_names(client, stream_name, urns_to_resolve, records)
    return records


def sync_member_analytics_by_account(client, catalog, state, start_date, stream_names,
                                     account_id, campaign_ids, date_window_size,
                                     max_concurrency=DEFAULT_MAX_CONCURRENCY):
    """
    Sync the MEMBER_* streams for one account with account-wide calls.

    Every (stream, window) is fetched on a pool of up to max_concurrency threads; the
    results are taken back in stream then window order, and the records are written
    from this thread only, so output order does not depend on which call finishes
    first. Returns {stream_name: (records written, max bookmark)}; the caller writes
    the bookmarks once every account is done, as for the per-campaign streams.
    """
    today = last_day()
    plans = []
    for stream_name in stream_names:
        stream_obj = STREAMS[stream_name]()
        last_datetime = stream_obj.get_bookmark(state, start_date)
        chunks = analytics_field_chunks(catalog, stream_name)
        for window in stream_windows(stream_name, last_datetime, date_window_size, today, lookback_days(stream_name)):
            plans.append((stream_obj, last_datetime, chunks, window))

    LOGGER.info('Account %s: %s member-pivot windows for %s campaigns, %s at a time',
                account_id, len(plans), len(campaign_ids), max_concurrency)

    def fetch(plan):
        stream_obj, _, chunks, window = plan
        return fetch_member_window(client, stream_obj.tap_stream_id, account_id, window, chunks, campaign_ids)

    results = {}
    for plan, responses in zip(plans, run_ordered(fetch, plans, max_concurrency)):
        stream_obj, last_datetime, _, window = plan
        stream_name = stream_obj.tap_stream_id
        total_records, max_bookmark_value = results.get(stream_name, (0, last_datetime))

        records = merge_account_responses(stream_obj.params['pivot'], responses, client, stream_name, campaign_ids)
        time_extracted = utils.now()
        transformed_data = transform_json({stream_obj.data_key: records}, stream_name)[stream_obj.data_key]
        if transformed_data:
            last_datetime_dt = strptime_to_utc(last_datetime) - timedelta(days=lookback_days(stream_name))
            window_bookmark, record_count = stream_obj.process_records(
                catalog=catalog,
                records=transformed_data,
                time_extracted=time_extracted,
                bookmark_field=next(iter(stream_obj.replication_keys)),
                max_bookmark_value=last_datetime,
                last_datetime=strftime(last_datetime_dt))
            if strptime_to_utc(window_bookmark) > strptime_to_utc(max_bookmark_value):
                max_bookmark_value = window_bookmark
            total_records += record_count
            LOGGER.info('%s: account %s, %s to %s: %s records', stream_name, account_id,
                        window[0], window[1], record_count)
        results[stream_name] = (total_records, max_bookmark_value)
    return results


# The daily analytics streams read account-wide (analytics_by_account): one adAnalytics
# `analytics` call per account, window and field chunk (accounts[0]=the account) instead of one
# per campaign. The rows are the same ones the per-campaign calls return: each row is one
# pivot value (the campaign or the creative) and day, and every campaign and creative belongs to
# one account. 2026-12-01: a CrowdStrike US daily sync made 3,696 calls this way per account set
# where the account-wide read makes 14 per stream and window.
DAILY_BY_ACCOUNT_STREAMS = ["ad_analytics_by_campaign", "ad_analytics_by_creative"]
# LinkedIn cuts a DAILY answer without saying so, and not at one row count: impressions-type
# field chunks stop at 15,000 rows, but the chunk holding approximateMemberReach came back with
# 12,574 rows for 19 days of CrowdStrike US creatives where its days hold ~21,000 (1-, 5- and
# 10-day answers, up to 11,275 rows, were whole and equal to the per-campaign ones). So an
# answer of ANALYTICS_ROW_CAP rows or more is never trusted: its window is split in two
# (a DAILY row never spans days, so the halves hold the same rows) down to one day, then asked
# one campaign at a time. The reach metrics (approximateMemberReach) come back empty for a range
# over about 92 days (checked 2026-12-01: 90 days answered, 181 empty), so windows stay at
# ACCOUNT_WINDOW_DAYS (+1 for the first).
# Windows of 14 days: one window's answers (every field chunk) are held until merged, so a long
# window of a large account is a lot of memory (v1.8.3; 60 before).
ACCOUNT_WINDOW_DAYS = 14
ANALYTICS_ROW_CAP = 5000


def daily_account_params(stream_name, window, fields, account_id=None, campaign_id=None):
    """The `analytics` query of one daily stream for one window and field chunk, for an
    account (accounts[0]) or one campaign (campaigns[0], the per-campaign fallback)."""
    stream_params = STREAMS[stream_name].params
    window_start, window_end = window
    params = {'q': 'analytics', 'pivot': stream_params['pivot'], 'timeGranularity': stream_params['timeGranularity']}
    if campaign_id is not None:
        params['campaigns[0]'] = '{}{}'.format(CAMPAIGN_URN_PREFIX, campaign_id)
    else:
        params['accounts[0]'] = 'urn:li:sponsoredAccount:{}'.format(account_id)
    params.update({
        'dateRange.start.day': window_start.day,
        'dateRange.start.month': window_start.month,
        'dateRange.start.year': window_start.year,
        'dateRange.end.day': window_end.day,
        'dateRange.end.month': window_end.month,
        'dateRange.end.year': window_end.year,
        'fields': ','.join(fields),
        'start': 0,
        'count': stream_params.get('count', ANALYTICS_ROW_LIMIT),
    })
    return params


def fetch_daily_account_rows(client, stream_name, account_id, window, fields, campaign_ids, calls, hint=None):
    """Every row of one daily stream, account, window and field chunk (fetch_analytics_rows),
    the window split in halves while LinkedIn may have cut it, then per campaign for a single
    day. `calls` counts the requests ({'calls': n, 'splits': n}). `hint` ({'days': n}, shared by
    the calls of one account and stream) is the longest window not cut so far: a longer one is
    asked in pieces of that length straight away instead of being cut again."""
    window_start, window_end = window
    if hint is not None and hint.get('days') and (window_end - window_start).days + 1 > hint['days']:
        rows = []
        piece_start = window_start
        while piece_start <= window_end:
            piece_end = min(window_end, piece_start + timedelta(days=hint['days'] - 1))
            rows.extend(fetch_daily_account_rows(client, stream_name, account_id, (piece_start, piece_end), fields,
                                                 campaign_ids, calls, hint))
            piece_start = piece_end + timedelta(days=1)
        return rows
    calls['calls'] += 1
    rows, maybe_truncated = fetch_analytics_rows(
        client, stream_name, daily_account_params(stream_name, window, fields, account_id=account_id),
        row_limit=ANALYTICS_ROW_CAP)
    if not maybe_truncated:
        return rows
    calls['splits'] += 1
    if window_start < window_end:
        middle = window_start + timedelta(days=(window_end - window_start).days // 2)
        if hint is not None:
            half = (middle - window_start).days + 1
            hint['days'] = min(hint.get('days') or half, half)
        LOGGER.info('%s: account %s, %s to %s may be cut at %s rows; asking %s to %s and %s to %s',
                    stream_name, account_id, window_start, window_end, len(rows),
                    window_start, middle, middle + timedelta(days=1), window_end)
        return (fetch_daily_account_rows(client, stream_name, account_id, (window_start, middle), fields, campaign_ids,
                                         calls, hint)
                + fetch_daily_account_rows(client, stream_name, account_id, (middle + timedelta(days=1), window_end),
                                           fields, campaign_ids, calls, hint))
    LOGGER.info('%s: account %s, %s may be cut at %s rows; asking each of %s campaigns',
                stream_name, account_id, window_start, len(rows), len(campaign_ids))
    rows = []
    for campaign_id in campaign_ids:
        calls['calls'] += 1
        campaign_rows, cut = fetch_analytics_rows(
            client, stream_name, daily_account_params(stream_name, window, fields, campaign_id=campaign_id),
            row_limit=ANALYTICS_ROW_CAP)
        if cut:
            LOGGER.warning('%s: campaign %s, %s: %s rows, LinkedIn may have dropped some',
                           stream_name, campaign_id, window_start, len(campaign_rows))
        rows.extend(campaign_rows)
    return rows


def sync_daily_analytics_by_account(client, catalog, state, start_date, stream_names, account_id,
                                    campaign_ids, date_window_size, failed_streams,
                                    max_concurrency=DEFAULT_MAX_CONCURRENCY):
    """
    The daily analytics streams of one account, account-wide (DAILY_BY_ACCOUNT_STREAMS).

    Every (stream, window, field chunk) call runs on a pool of up to max_concurrency threads;
    the answers are merged and written from this thread in stream then window order, as the
    per-campaign path writes them (merge_responses, write: process_records from bookmark less
    lookback). Returns {stream_name: (records written, max bookmark)}; the caller writes the
    bookmarks once every account is done. A stream LinkedIn rejects is noted in failed_streams
    and the others carry on.
    """
    today = last_day()
    window_days = ACCOUNT_WINDOW_DAYS
    plans = []
    chunk_counts = {}
    for stream_name in stream_names:
        stream_obj = STREAMS[stream_name]()
        last_datetime = stream_obj.get_bookmark(state, start_date)
        chunks = analytics_field_chunks(catalog, stream_name)
        chunk_counts[stream_name] = len(chunks)
        for window in analytics_windows(last_datetime, window_days, today, lookback_days(stream_name)):
            for index, chunk in enumerate(chunks):
                plans.append((stream_obj, last_datetime, window, index, chunk))

    counts = {'calls': 0, 'splits': 0}
    lock = threading.Lock()
    # The longest window not cut so far, per stream (a plain dict read and set by the workers:
    # a stale read only costs one more split).
    hints = {name: {} for name in stream_names}

    def fetch(plan):
        stream_obj, _, window, _, chunk = plan
        mine = {'calls': 0, 'splits': 0}
        try:
            return fetch_daily_account_rows(client, stream_obj.tap_stream_id, account_id, window, chunk,
                                            campaign_ids, mine, hints[stream_obj.tap_stream_id]), None
        except STREAM_ERRORS as error:
            return None, error
        finally:
            with lock:
                counts['calls'] += mine['calls']
                counts['splits'] += mine['splits']

    started = time.monotonic()
    results = {}
    pending = {}
    for plan, (rows, error) in zip(plans, run_ordered(fetch, plans, max_concurrency)):
        stream_obj, last_datetime, window, index, chunk = plan
        stream_name = stream_obj.tap_stream_id
        if stream_name in failed_streams:
            continue
        if error is not None:
            record_stream_failure(failed_streams, stream_name, error)
            continue
        pending.setdefault((stream_name, window), []).append(rows)
        if index < chunk_counts[stream_name] - 1:
            continue
        responses = pending.pop((stream_name, window))
        total_records, max_bookmark_value = results.get(stream_name, (0, last_datetime))
        pivot = stream_obj.params['pivot']
        raw_records = merge_responses(pivot, responses, client, stream_name)
        if pivot == 'CAMPAIGN':
            # The per-campaign call stamped its campaign; here the row's pivot value is it.
            for element in raw_records.values():
                element.setdefault('campaign', element['pivot_value'])
        transformed_data = transform_json({stream_obj.data_key: list(raw_records.values())}, stream_name)[stream_obj.data_key]
        if transformed_data:
            last_datetime_dt = strptime_to_utc(last_datetime) - timedelta(days=lookback_days(stream_name))
            window_bookmark, record_count = stream_obj.process_records(
                catalog=catalog,
                records=transformed_data,
                time_extracted=utils.now(),
                bookmark_field=next(iter(stream_obj.replication_keys)),
                max_bookmark_value=last_datetime,
                last_datetime=strftime(last_datetime_dt))
            if strptime_to_utc(window_bookmark) > strptime_to_utc(max_bookmark_value):
                max_bookmark_value = window_bookmark
            total_records += record_count
            LOGGER.info('%s: account %s, %s to %s: %s records', stream_name, account_id, window[0], window[1], record_count)
        results[stream_name] = (total_records, max_bookmark_value)
    LOGGER.info('ANALYTICS ACCOUNT account=%s streams=%s windows=%s calls=%s splits=%s concurrency=%s '
                'last_day=%s seconds=%.1f', account_id, ','.join(stream_names),
                len({(p[0].tap_stream_id, p[2]) for p in plans}), counts['calls'], counts['splits'],
                max_concurrency, today, time.monotonic() - started)
    return results


class LinkedInAds:
    """
    A base class representing tap-linkedin-ads streams
    properties:

        tap_stream_id        : stream name for the endpoint
        replicaiton_method   : replication method of given streams. Possible values: FULL_TABLE, INCREMENTAL
        replicaion_keys      : Replications keys for an incremental stream
        key_properties       : Primary keys for a given stream
        path                 : API endpoint relative path, when added to the base URL, creates the full path
        account_filter       : Method for Account filtering. Each uses a different query pattern/parameter:
            search_id_values_param, search_account_values_param, accounts_param
        params               : Query, sort, and other endpoint specific parameters
        data_key             : JSON element containing the records for the endpoint
        bookmark_query_field : Typically a date-time field is used for filtering the query
        bookmark_field       : Replication key field, typically a date-time, used for filtering the results
            and setting the state
        foreign_key          : Primary key of the Parent stream.
        children             : A collection of child endpoints (where the endpoint path includes the parent id)
        parent               : On each of the children, name of the parent stream

    """
    tap_stream_id = None
    replicaiton_method = None
    replication_keys = None
    key_properties = []
    foreign_key = None
    account_filter = None
    path = None
    parent = None
    data_key = None
    children = []
    count = None
    params = {}
    headers = {}
    def write_schema(self, catalog):
        """
        Write the schema for the selected stream.
        """
        stream = catalog.get_stream(self.tap_stream_id)
        schema = stream.schema.to_dict()
        try:
            singer.write_schema(self.tap_stream_id, schema, stream.key_properties)
        except OSError as err:
            LOGGER.info('OS Error writing schema for: %s', self.tap_stream_id)
            raise err

    def write_record(self, record, time_extracted):
        """
        Write the record for the selected stream.
        """
        try:
            singer.write_record(self.tap_stream_id, record, time_extracted=time_extracted)
        except OSError as err:
            LOGGER.info('OS Error writing record for: %s', self.tap_stream_id)
            LOGGER.info('record: %s', record)
            raise err

    def get_bookmark(self, state, default):
        """
        Return bookmark value if available in the state otherwise return start date
        """
        if (state is None) or ('bookmarks' not in state):
            return default
        return (
            state
            .get('bookmarks', {})
            .get(self.tap_stream_id, default)
        )

    # pylint: disable=too-many-arguments,too-many-locals
    def process_records(self,
                        catalog,
                        records,
                        time_extracted,
                        bookmark_field=None,
                        max_bookmark_value=None,
                        last_datetime=None,
                        parent_id=None):
        """
        Transform and write a record if the replication key value is greater than the last bookmark.
        Update maximum bookmark value to write in the state.
        """
        stream = catalog.get_stream(self.tap_stream_id)
        schema = stream.schema.to_dict()
        stream_metadata = metadata.to_map(stream.metadata)
        with metrics.record_counter(self.tap_stream_id) as counter:
            for record in records:
                # If child object, add parent_id to record
                if parent_id and self.parent:
                    record[self.parent + '_id'] = parent_id

                # Transform record for Singer.io
                with Transformer(integer_datetime_fmt=UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) \
                    as transformer:
                    transformed_record = transformer.transform(
                        record,
                        schema,
                        stream_metadata)
                    
                    # For FULL_TABLE replication, always write the record
                    if self.replication_method == "FULL_TABLE":
                        self.write_record(transformed_record, time_extracted=time_extracted)
                        counter.increment()
                        # Still track max bookmark for state
                        if bookmark_field and (bookmark_field in transformed_record):
                            if max_bookmark_value is None or strptime_to_utc(transformed_record[bookmark_field]) > strptime_to_utc(max_bookmark_value):
                                max_bookmark_value = transformed_record[bookmark_field]
                    else:
                        # For INCREMENTAL replication, check bookmark values
                        if bookmark_field and (bookmark_field in transformed_record):
                            # Reset max_bookmark_value to new value if higher
                            if max_bookmark_value is None or strptime_to_utc(transformed_record[bookmark_field]) > strptime_to_utc(max_bookmark_value):
                                max_bookmark_value = transformed_record[bookmark_field]

                            last_dttm = strptime_to_utc(last_datetime)
                            bookmark_dttm = strptime_to_utc(transformed_record[bookmark_field])
                            # Keep only records whose bookmark is after the last_datetime
                            if bookmark_dttm >= last_dttm:
                                self.write_record(transformed_record, time_extracted=time_extracted)
                                counter.increment()
                        else:
                            # Write record if replication key is not available in the record
                            self.write_record(transformed_record, time_extracted=time_extracted)
                            counter.increment()

            return max_bookmark_value, counter.value

    # pylint: disable=too-many-branches,too-many-statements,too-many-arguments,too-many-locals,too-many-nested-blocks
    def sync_endpoint(self,
                      client,
                      catalog,
                      state,
                      page_size,
                      start_date,
                      selected_streams,
                      date_window_size,
                      parent_id=None,
                      account_list=None,
                      skip_inactive_campaigns=False,
                      member_pivots_by_account=False,
                      max_concurrency=1,
                      failed_streams=None,
                      daily_analytics_by_account=False,
                      creatives_by_account=False):
        """
        Sync a specific parent or child endpoint.

        A child stream whose request LinkedIn rejects (STREAM_ERRORS) is noted in
        failed_streams and skipped from then on; its bookmark is left as it was. The
        parent and its other children carry on.

        With skip_inactive_campaigns, analytics children are only requested for the
        campaigns active in their window (see active_campaign_ids).

        With member_pivots_by_account, the MEMBER_* analytics children of `campaigns`
        are synced with account-wide calls once the account's campaigns are listed
        (see sync_member_analytics_by_account), up to max_concurrency calls at once. Only
        streams whose pivot the statistics finder accepts go that way (pivots_by_account):
        none of the MEMBER_* ones do, so they take the per-campaign calls.

        With daily_analytics_by_account (v1.8.0), ad_analytics_by_campaign and
        ad_analytics_by_creative are read account-wide once the account's campaigns are
        listed (sync_daily_analytics_by_account). With creatives_by_account, creatives are
        listed once per account (every campaign's creatives, in pages) instead of one call per
        campaign.
        """
        if failed_streams is None:
            failed_streams = {}
        # Get the latest bookmark for the stream and set the last_datetime
        last_datetime = self.get_bookmark(state, start_date)
        max_bookmark_value = last_datetime
        LOGGER.info('%s: bookmark last_datetime = %s', self.tap_stream_id, max_bookmark_value)

        bookmark_field = next(iter(self.replication_keys))
        # Initialize child_max_bookmarks
        child_max_bookmarks = {}
        children = self.children
        # Loop through all children
        for child_stream_name in children:

            if child_stream_name in selected_streams:
                child_obj = STREAMS[child_stream_name]()
                # Write schema for each child stream
                child_obj.write_schema(catalog)
                child_bookmark_field = child_obj.replication_keys
                if child_bookmark_field:
                    child_last_datetime = child_obj.get_bookmark(state, start_date)
                    # Add the last bookmark of child stream in the `child_max_bookmarks` map
                    child_max_bookmarks[child_stream_name] = child_last_datetime

        # The bookmarks every account's analytics start from. child_max_bookmarks moves as each
        # account finishes; until v1.8.1 the inactive-campaign check of the next account used it,
        # so accounts after the first skipped campaigns active only before the first account's
        # last day (Blackbird, Sep 2026: CrowdStrike EMEA loaded 3.42M of LinkedIn's 4.54M
        # impressions, APJ 1.17M of 1.52M).
        child_start_bookmarks = dict(child_max_bookmarks)

        # Pagination reference:
        # https://docs.microsoft.com/en-us/linkedin/shared/api-guide/concepts/pagination?context=linkedin/marketing/context
        # Each page has a "start" (offset value) and a "count" (batch size, number of records)
        # Increase the "start" by the "count" for each batch.
        # Continue until the "start" exceeds the total_records.
        start = 0 # Starting offset value for each batch API call
        total_records = 0
        page = 1

        if self.tap_stream_id in CURSOR_BASED_PAGINATION_STREAMS:
            # hardcoding the pagesize to 1000 for stream - accounts, as search and pageToken param can't be present at the same time.
            # LinkedIn's largest page for these finders (pageSize 1000; checked 2026-12-01 for
            # campaigns and creatives). At 100, CrowdStrike's 5,856 campaigns and 38,401 creatives
            # took 60 and 386 sequential pages.
            page_size = CURSOR_PAGE_SIZES.get(self.tap_stream_id, CURSOR_PAGE_SIZE)
            endpoint_params = {
                'pageSize': page_size,
                **self.params
            }
        else:
            endpoint_params = {
                'start': start,
                'count': page_size,
                **self.params # adds in endpoint specific, sort, filter params
            }

        querystring = '&'.join(['%s=%s' % (key, value) for (key, value) in endpoint_params.items()])

        urllist = []
        if self.tap_stream_id in NEW_PATH_STREAMS:
            # As per the latest linkedin version, few url formats are modified, it expects advertiser
            # account_id in each url path
            for account in account_list:
                url = "{}/adAccounts/{}/{}?{}".format(BASE_URL, account, self.path, querystring)
                urllist.append((account, url))
        else:
            if self.path == 'posts':
                url = '{}/{}?{}&dscAdAccount=urn%3Ali%3AsponsoredAccount%3A{}'.format(BASE_URL, self.path, querystring, parent_id)
            else:
                url = '{}/{}?{}'.format(BASE_URL, self.path, querystring)
            urllist.append((None, url))

        account_level_children = []
        if member_pivots_by_account and self.tap_stream_id == 'campaigns':
            account_level_children = [c for c in children if c in selected_streams and pivots_by_account(c)]
        daily_account_children = []
        if daily_analytics_by_account and self.tap_stream_id == 'campaigns':
            daily_account_children = [c for c in children if c in selected_streams and c in DAILY_BY_ACCOUNT_STREAMS]
        account_level_children = account_level_children + [c for c in daily_account_children
                                                           if c not in account_level_children]
        account_creatives = (creatives_by_account and self.tap_stream_id == 'campaigns'
                             and 'creatives' in children and 'creatives' in selected_streams)
        analytics_children = [c for c in children if c in selected_streams and c in ANALYTICS_STREAMS
                              and c not in account_level_children]
        for acct_id, next_url in urllist:
            account_campaign_ids = []
            active_campaigns = None
            if skip_inactive_campaigns and self.tap_stream_id == 'campaigns' and analytics_children and acct_id:
                window_start = analytics_window_start(child_start_bookmarks, start_date)
                active_campaigns = active_campaign_ids(client, acct_id, window_start, last_day())
                if not active_campaigns:
                    # Nothing listed: sync every campaign rather than trust an empty answer.
                    active_campaigns = None
                if active_campaigns is not None:
                    LOGGER.info('Account %s: %s campaigns active from %s to %s; analytics only for those',
                                acct_id, len(active_campaigns), window_start, last_day())
            skipped = 0
            while next_url: #pylint: disable=too-many-nested-blocks
                LOGGER.info('URL for %s: %s', self.tap_stream_id, next_url)

                # Get data, API request
                data = client.get(
                    url=next_url,
                    endpoint=self.tap_stream_id,
                    headers=self.headers)
                # time_extracted: datetime when the data was extracted from the API
                time_extracted = utils.now()

                # Transform data with transform_json from transform.py
                #  This function converts unix datetimes, de-nests audit fields,
                #  tranforms URNs to IDs, tranforms/abstracts variably named fields,
                #  converts camelCase to snake_case for fieldname keys.
                # For the Linkedin Ads API, 'elements' is always the root data_key for records.
                # The data_key identifies the collection of records below the <root> element
                transformed_data = [] # initialize the record list
                if self.data_key in data:
                    transformed_data = transform_json(data, self.tap_stream_id)[self.data_key]
                if not transformed_data or transformed_data is None:
                    LOGGER.info('No transformed_data')
                    break # No data results

                pre_singer_transformed_data = copy.deepcopy(transformed_data)
                if account_level_children:
                    account_campaign_ids.extend(
                        record.get('id') for record in pre_singer_transformed_data
                        if record.get('id') is not None)
                if self.tap_stream_id in selected_streams:
                    # Process records and gets the max_bookmark_value and record_count for the set of records
                    max_bookmark_value, record_count = self.process_records(
                        catalog=catalog,
                        records=transformed_data,
                        time_extracted=time_extracted,
                        bookmark_field=bookmark_field,
                        max_bookmark_value=max_bookmark_value,
                        last_datetime=last_datetime,
                        parent_id=parent_id)
                    LOGGER.info('%s, records processed: %s', self.tap_stream_id, record_count)
                    total_records = total_records + record_count

                # Loop thru parent batch records for each children objects
                for child_stream_name in children:
                    if (child_stream_name in selected_streams and child_stream_name not in account_level_children
                            and child_stream_name not in failed_streams
                            and not (account_creatives and child_stream_name == 'creatives')):
                        # For each parent record
                        child_obj = STREAMS[child_stream_name]()

                        if self.tap_stream_id == 'campaigns' and child_stream_name in ANALYTICS_STREAMS:
                            skipped += self.sync_analytics_per_campaign(
                                client, catalog, state, start_date, date_window_size, child_obj,
                                pre_singer_transformed_data, active_campaigns, child_max_bookmarks,
                                failed_streams, max_concurrency)
                            continue

                        for record in pre_singer_transformed_data:

                            parent_id = record.get(child_obj.foreign_key)
                            if (active_campaigns is not None and child_stream_name in ANALYTICS_STREAMS
                                    and str(parent_id).isdigit() and int(parent_id) not in active_campaigns):
                                skipped += 1
                                continue

                            child_stream_params = child_obj.params
                            # Add children filter params based on parent IDs
                            if self.tap_stream_id == 'accounts':
                                account = 'urn:li:sponsoredAccount:{}'.format(parent_id)
                            elif self.tap_stream_id == 'campaigns':
                                campaign = 'urn:li:sponsoredCampaign:{}'.format(parent_id)
                                if child_stream_name == 'creatives':
                                    # The value of the campaigns in the query params should be passed in the encoded format.
                                    # Ref - https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-creatives?view=li-lms-2023-01&tabs=http#sample-request-3
                                    child_stream_params['campaigns'] = 'List(urn%3Ali%3AsponsoredCampaign%3A{})'.format(parent_id)
                                elif child_stream_name in (ANALYTICS_STREAMS):
                                    child_stream_params['campaigns[0]'] = campaign

                            # Update params for the child stream
                            child_obj.params = child_stream_params
                            LOGGER.info('Syncing: %s, parent_stream: %s, parent_id: %s',
                                        child_stream_name,
                                        self.tap_stream_id,
                                        parent_id)

                            # Call sync method for the child stream
                            try:
                                if child_stream_name in ANALYTICS_STREAMS:
                                    child_total_records, child_batch_bookmark_value = child_obj.sync_ad_analytics(
                                        client=client,
                                        catalog=catalog,
                                        last_datetime=child_obj.get_bookmark(state, start_date),
                                        date_window_size=date_window_size,
                                        parent_id=parent_id)
                                else:
                                    child_total_records, child_batch_bookmark_value = child_obj.sync_endpoint(
                                        client=client,
                                        catalog=catalog,
                                        state=state,
                                        page_size=page_size,
                                        start_date=start_date,
                                        selected_streams=selected_streams,
                                        date_window_size=date_window_size,
                                        parent_id=parent_id,
                                        account_list=[acct_id],
                                        failed_streams=failed_streams)
                            except STREAM_ERRORS as error:
                                record_stream_failure(failed_streams, child_stream_name, error)
                                break

                            child_batch_bookmark_dttm = strptime_to_utc(child_batch_bookmark_value)
                            child_max_bookmark = child_max_bookmarks.get(child_stream_name)
                            child_max_bookmark_dttm = strptime_to_utc(child_max_bookmark)
                            if child_batch_bookmark_dttm > child_max_bookmark_dttm:
                                # Update bookmark for child stream.
                                child_max_bookmarks[child_stream_name] = strftime(child_batch_bookmark_dttm)

                            LOGGER.info('Synced: %s, parent_id: %s, total_records: %s',
                                        child_stream_name,
                                        parent_id,
                                        child_total_records)
                            LOGGER.info('FINISHED Syncing: %s', child_stream_name)

                # Pagination: Get next_url
                next_url = get_next_url(self.tap_stream_id, next_url, data)

                if self.tap_stream_id in selected_streams:
                    LOGGER.info('%s: Synced page %s, this page: %s. Total records processed: %s',
                                self.tap_stream_id,
                                page,
                                record_count,
                                total_records)
                page = page + 1

            if active_campaigns is not None:
                LOGGER.info('Account %s: skipped %s analytics requests for inactive campaigns', acct_id, skipped)

            if account_creatives and 'creatives' not in failed_streams and acct_id:
                creatives_obj = STREAMS['creatives']()
                # No campaigns criteria: every creative of the account, in cursor pages.
                creatives_obj.params = {k: v for k, v in STREAMS['creatives'].params.items() if k != 'campaigns'}
                creatives_started = time.monotonic()
                try:
                    child_total_records, child_batch_bookmark_value = creatives_obj.sync_endpoint(
                        client=client, catalog=catalog, state=state, page_size=page_size,
                        start_date=start_date, selected_streams=selected_streams,
                        date_window_size=date_window_size, account_list=[acct_id],
                        failed_streams=failed_streams)
                    if strptime_to_utc(child_batch_bookmark_value) > strptime_to_utc(child_max_bookmarks.get('creatives')):
                        child_max_bookmarks['creatives'] = strftime(strptime_to_utc(child_batch_bookmark_value))
                    LOGGER.info('CREATIVES ACCOUNT account=%s records=%s seconds=%.1f',
                                acct_id, child_total_records, time.monotonic() - creatives_started)
                except STREAM_ERRORS as error:
                    record_stream_failure(failed_streams, 'creatives', error)

            pending_daily = [c for c in daily_account_children if c not in failed_streams]
            if pending_daily and account_campaign_ids:
                account_results = sync_daily_analytics_by_account(
                    client=client, catalog=catalog, state=state, start_date=start_date,
                    stream_names=pending_daily, account_id=acct_id, campaign_ids=account_campaign_ids,
                    date_window_size=date_window_size, failed_streams=failed_streams,
                    max_concurrency=max_concurrency)
                for child_stream_name, (child_total_records, child_batch_bookmark_value) in account_results.items():
                    if strptime_to_utc(child_batch_bookmark_value) > strptime_to_utc(child_max_bookmarks.get(child_stream_name)):
                        child_max_bookmarks[child_stream_name] = strftime(strptime_to_utc(child_batch_bookmark_value))
                    LOGGER.info('Synced: %s, account: %s, total_records: %s',
                                child_stream_name, acct_id, child_total_records)

            pending_account_children = [c for c in account_level_children
                                        if c not in failed_streams and c not in daily_account_children]
            if pending_account_children and account_campaign_ids:
                try:
                    account_results = sync_member_analytics_by_account(
                        client=client,
                        catalog=catalog,
                        state=state,
                        start_date=start_date,
                        stream_names=pending_account_children,
                        account_id=acct_id,
                        campaign_ids=account_campaign_ids,
                        date_window_size=date_window_size,
                        max_concurrency=max_concurrency)
                except STREAM_ERRORS as error:
                    # The streams of one account are fetched together: the error is
                    # charged to each of them.
                    for child_stream_name in pending_account_children:
                        record_stream_failure(failed_streams, child_stream_name, error)
                    account_results = {}
                for child_stream_name, (child_total_records, child_batch_bookmark_value) in account_results.items():
                    child_batch_bookmark_dttm = strptime_to_utc(child_batch_bookmark_value)
                    if child_batch_bookmark_dttm > strptime_to_utc(child_max_bookmarks.get(child_stream_name)):
                        child_max_bookmarks[child_stream_name] = strftime(child_batch_bookmark_dttm)
                    LOGGER.info('Synced: %s, account: %s, total_records: %s',
                                child_stream_name, acct_id, child_total_records)

        # Write child stream's bookmarks (not for a child that failed: it starts from the
        # same place next run)
        for key, val in list(child_max_bookmarks.items()):
            if key not in failed_streams:
                write_bookmark(state, val, key)

        return total_records, max_bookmark_value

    # pylint: disable=too-many-arguments,too-many-locals
    def sync_analytics_per_campaign(self, client, catalog, state, start_date, date_window_size,
                                    child_obj, campaign_records, active_campaigns,
                                    child_max_bookmarks, failed_streams, max_concurrency):
        """
        One analytics child of `campaigns` (the daily ad_analytics_by_campaign and
        ad_analytics_by_creative, the monthly MEMBER_* and placement reports) for one page of
        campaigns: one adAnalytics `analytics` call per campaign, window and field chunk, as
        sync_ad_analytics makes. Until v1.8.0 only the MEMBER_* streams ran here; the daily
        ones went one campaign at a time (a 515-campaign account: one call every 0.12 s).

        The calls of up to max_concurrency campaigns run at once on worker threads
        (fetch_ad_analytics, which writes nothing); the records are written from this
        thread in campaign order (write_ad_analytics), so records and state are the same
        as one campaign at a time, whatever order the calls finish in. A 429 pauses every
        worker (the client's rate gate). A STREAM_ERRORS error ends this stream: the
        campaigns before it are written, the rest are not asked.

        Returns how many campaigns were skipped as inactive.
        """
        child_stream_name = child_obj.tap_stream_id
        skipped = 0
        campaign_ids = []
        for record in campaign_records:
            parent_id = record.get(child_obj.foreign_key)
            if (active_campaigns is not None and str(parent_id).isdigit()
                    and int(parent_id) not in active_campaigns):
                skipped += 1
                continue
            campaign_ids.append(parent_id)

        # Child bookmarks are only written once every account is done, so this is the
        # same for every campaign.
        child_last_datetime = child_obj.get_bookmark(state, start_date)
        base_params = dict(child_obj.params)

        def fetch(parent_id):
            params = {**base_params, 'campaigns[0]': '{}{}'.format(CAMPAIGN_URN_PREFIX, parent_id)}
            return child_obj.fetch_ad_analytics(client, catalog, child_last_datetime, date_window_size,
                                                parent_id=parent_id, params=params)

        # Where the time goes: per page of campaigns, the calls made, how many at once, how long.
        calls_per_window = len(analytics_field_chunks(catalog, child_stream_name))
        started = time.monotonic()
        windows_read = 0
        done = 0
        try:
            for parent_id, windows in zip(campaign_ids, run_ordered(fetch, campaign_ids, max_concurrency)):
                LOGGER.info('Syncing: %s, parent_stream: %s, parent_id: %s',
                            child_stream_name, self.tap_stream_id, parent_id)
                windows_read += len(windows)
                done += 1
                child_total_records, child_batch_bookmark_value = child_obj.write_ad_analytics(
                    client, catalog, child_last_datetime, windows, parent_id=parent_id)

                child_batch_bookmark_dttm = strptime_to_utc(child_batch_bookmark_value)
                if child_batch_bookmark_dttm > strptime_to_utc(child_max_bookmarks.get(child_stream_name)):
                    child_max_bookmarks[child_stream_name] = strftime(child_batch_bookmark_dttm)

                LOGGER.info('Synced: %s, parent_id: %s, total_records: %s',
                            child_stream_name, parent_id, child_total_records)
                LOGGER.info('FINISHED Syncing: %s', child_stream_name)
        except STREAM_ERRORS as error:
            record_stream_failure(failed_streams, child_stream_name, error)
        LOGGER.info('ANALYTICS PAGE stream=%s campaigns=%s skipped_inactive=%s windows=%s calls=%s '
                    'concurrency=%s last_day=%s seconds=%.1f',
                    child_stream_name, done, skipped, windows_read, windows_read * calls_per_window,
                    max_concurrency, last_day(), time.monotonic() - started)
        return skipped

    # pylint: disable=too-many-branches,too-many-statements,unused-argument
    def sync_ad_analytics(self, client, catalog, last_datetime, date_window_size, parent_id=None):
        """
        Sync method for ad_analytics_by_campaign, ad_analytics_by_creative
        """
        windows = self.fetch_ad_analytics(client, catalog, last_datetime, date_window_size,
                                          parent_id=parent_id, params=self.params)
        return self.write_ad_analytics(client, catalog, last_datetime, windows, parent_id=parent_id)

    def fetch_ad_analytics(self, client, catalog, last_datetime, date_window_size, parent_id=None, params=None):
        """
        The API calls of sync_ad_analytics: every window's answers for one parent, as a list
        of (pivot, responses) in window order. Writes nothing, so it can run on a worker
        thread (`params` is this parent's own copy).
        """
        last_datetime_dt = strptime_to_utc(last_datetime) - timedelta(days=lookback_days(self.tap_stream_id))

        # Prepare date window for API call
        window_start_date = last_datetime_dt.date()
        window_end_date = window_start_date + timedelta(days=date_window_size)
        # The last day read: the config's end_date, else today (named `today` below).
        today = last_day()

        # Ensure end_date is not in the future
        if window_end_date > today:
            window_end_date = today
        # Ensure start_date is not in the future
        if window_start_date > today:
            window_start_date = today
        # Ensure start_date is not after end_date
        if window_start_date > window_end_date:
            window_start_date = window_end_date

        # Override the default start and end dates
        static_params = {**(self.params if params is None else params),
                         'dateRange.start.day': window_start_date.day,
                         'dateRange.start.month': window_start_date.month,
                         'dateRange.start.year': window_start_date.year,
                         'dateRange.end.day': window_end_date.day,
                         'dateRange.end.month': window_end_date.month,
                         'dateRange.end.year': window_end_date.year,}

        chunks = analytics_field_chunks(catalog, self.tap_stream_id)

        ############### PAGINATION (for these 2 streams) ###############
        # The Tap requests LinkedIn with one Campaign ID at one time.
        # 1 Campaign permits 100 Ads
        # Considering, 1 Ad is active and the existing behavior of the tap uses 30 Day window size
        #       and timeGranularity = DAILY(Results grouped by day) we get 30 records in one API response
        # Considering the maximum permitted size of Ads are created, "3000" records will be returned in an API response.
        # If "count=100" and records=100 in the API are the same then the next URL will be returned and if we hit that URL, 400 error code will be returned.
        # This case is unreachable because here "count" is 10000 and at maximum, only 3000 records will be returned in an API response.

        # MONTHLY streams read whole calendar months (month_windows), one window each.
        months = month_windows(last_datetime, today, lookback_days(self.tap_stream_id)) \
            if is_monthly(self.tap_stream_id) else []
        if months:
            window_start_date, window_end_date = months.pop(0)
            static_params.update(month_params(window_start_date, window_end_date))

        windows = []
        while window_end_date <= today:
            responses = []
            for chunk in chunks:
                static_params['fields'] = ','.join(chunk)
                query_params = {"start": 0,
                                **static_params}
                query_string = '&'.join(['%s=%s' % (key, value) for (key, value) in query_params.items()])
                LOGGER.info('Syncing %s from %s to %s', parent_id, window_start_date, window_end_date)
                for page in sync_analytics_endpoint(client, self.tap_stream_id, self.path, query_string):
                    if page.get(self.data_key):
                        responses.append(page.get(self.data_key))
            pivot = query_params["pivot"] if "pivot" in query_params.keys() else None
            windows.append((pivot, responses))

            if is_monthly(self.tap_stream_id):
                if not months:
                    break
                window_start_date, window_end_date = months.pop(0)
                static_params = {**static_params, **month_params(window_start_date, window_end_date)}
                continue
            window_start_date, window_end_date, static_params = shift_sync_window(static_params, today, date_window_size)

            # The window just synced ended on today: nothing is left to request.
            if window_start_date > window_end_date:
                break
        return windows

    def write_ad_analytics(self, client, catalog, last_datetime, windows, parent_id=None):
        """
        The writing half of sync_ad_analytics: merge, transform and write each window's
        answers (from fetch_ad_analytics) in window order. Returns (records, bookmark).
        """
        bookmark_field = next(iter(self.replication_keys))
        max_bookmark_value = last_datetime
        last_datetime_dt = strptime_to_utc(last_datetime) - timedelta(days=lookback_days(self.tap_stream_id))

        total_records = 0
        for pivot, responses in windows:
            raw_records = merge_responses(pivot, responses, client, self.tap_stream_id, parent_id)
            time_extracted = utils.now()

            # While we broke the ad_analytics streams out from
            # `sync_endpoint()`, we want to process them the same. And
            # transform_json() expects a dictionary with a key equal to
            # `data_key` and its value is the response from the API

            # Note that `transform_json()` returns the same structure we pass
            # in. `sync_endpoint()` grabs `data_key` from the return value, so
            # we mirror that here
            transformed_data = transform_json({self.data_key: list(raw_records.values())},
                                              self.tap_stream_id)[self.data_key]
            if not transformed_data:
                LOGGER.info('No transformed_data')
            else:
                max_bookmark_value, record_count = self.process_records(
                    catalog=catalog,
                    records=transformed_data,
                    time_extracted=time_extracted,
                    bookmark_field=bookmark_field,
                    max_bookmark_value=last_datetime,
                    last_datetime=strftime(last_datetime_dt),
                    parent_id=parent_id)
                LOGGER.info('%s, records processed: %s', self.tap_stream_id, record_count)
                LOGGER.info('%s: max_bookmark: %s', self.tap_stream_id, max_bookmark_value)
                total_records += record_count

        return total_records, max_bookmark_value

class Accounts(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-accounts#search-for-accounts
    """
    tap_stream_id = "accounts"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified_time"]
    key_properties = ["id"]
    account_filter = "search_id_values_param"
    path = "adAccounts"
    data_key = "elements"
    children = ["video_ads"]
    params = {
        "q": "search"
    }
    headers = {'X-Restli-Protocol-Version': "2.0.0"}

class VideoAds(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads/advertising-targeting/create-and-manage-video#finders
    """
    tap_stream_id = "video_ads"
    replication_keys = ["last_modified_time"]
    replication_method = "INCREMENTAL"
    key_properties = ["content_reference"]
    foreign_key = "id"
    path = "posts"
    data_key = "elements"
    parent = "accounts"
    params = {
        "q": "dscAdAccount",
        "dscAdTypes": "List(VIDEO)",
        "count":100
    }
    headers = {'X-Restli-Protocol-Version': "2.0.0"}

    def sync_endpoint(self, *args, **kwargs):
        try:
            return super().sync_endpoint(*args, **kwargs)
        except Exception as error:
            if "Not enough permissions to access: partnerApiPostsExternal" in str(error):
                LOGGER.warning("Access to the video-ads API is denied due to insufficient permissions. Please reauthenticate or verify the required permissions.")
                LOGGER.error(error)
                # total record count (zero), initial bookmark returned to supress this failure
                return 0, self.get_bookmark(kwargs.get("state"), kwargs.get("start_date"))
            raise error

class AccountUsers(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-account-users#find-ad-account-users-by-accounts
    """
    tap_stream_id = "account_users"
    replication_keys = ["last_modified_time"]
    replication_method = "FULL_TABLE"
    key_properties = ["account_id", "user_person_id"]
    account_filter = "accounts_param"
    path = "adAccountUsers"
    data_key = "elements"
    params = {
        "q": "accounts"
    }

class CampaignGroups(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-campaign-groups#search-for-campaign-groups
    """
    tap_stream_id = "campaign_groups"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified_time"]
    key_properties = ["id"]
    account_filter = "search_account_values_param"
    path = "adCampaignGroups"
    data_key = "elements"
    params = {
        "q": "search"
    }

class Campaigns(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-campaigns#search-for-campaigns
    """
    tap_stream_id = "campaigns"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified_time"]
    key_properties = ["id"]
    account_filter = "search_account_values_param"
    path = "adCampaigns"
    data_key = "elements"
    children = ["creatives"] + ANALYTICS_STREAMS
    params = {
        "q": "search",
        "search.status.values[0]": "ACTIVE",
        "search.status.values[1]": "PAUSED",
        "search.status.values[2]": "ARCHIVED",
        "search.status.values[3]": "COMPLETED",
        "search.status.values[4]": "CANCELED",
        "search.status.values[5]": "DRAFT",
        "search.status.values[6]": "PENDING_DELETION",
        "search.status.values[7]": "REMOVED"
    }

class Creatives(LinkedInAds):
    """
    https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-creatives?view=li-lms-2023-01&tabs=http#search-for-creatives
    """
    tap_stream_id = "creatives"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified_at"]
    key_properties = ["id"]
    path = "creatives"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    # The value of the campaigns in the query params should be passed in the encoded format.
    # Ref - https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-creatives?view=li-lms-2023-01&tabs=http#sample-request-3
    params = {
        "q": "criteria",
        "campaigns": "List(urn%3Ali%3AsponsoredCampaign%3A{})",
        "sortOrder": "ASCENDING"
    }
    # Requires this specific headers for creatives endpoint.
    # Ref - https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads/account-structure/create-and-manage-creatives?view=li-lms-2023-01&tabs=http#search-for-creatives
    headers = {'X-Restli-Protocol-Version': "2.0.0",
               "X-RestLi-Method": "FINDER"}

    def write_schema(self, catalog):
        if self.tap_stream_id in LIST_ONLY_STREAMS:
            return
        super().write_schema(catalog)

    def process_records(self, catalog, records, time_extracted, bookmark_field=None,
                        max_bookmark_value=None, last_datetime=None, parent_id=None):
        """Notes each creative's post for the posts stream (when it runs), then writes the
        creatives, unless they are only listed for the posts (LIST_ONLY_STREAMS)."""
        if POST_REFERENCES is not None:
            for record in records:
                POST_REFERENCES.add(record)
        if self.tap_stream_id in LIST_ONLY_STREAMS:
            return max_bookmark_value, 0
        return super().process_records(catalog, records, time_extracted, bookmark_field=bookmark_field,
                                       max_bookmark_value=max_bookmark_value, last_datetime=last_datetime,
                                       parent_id=parent_id)

class AdAnalyticsByCampaign(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting#analytics-finder
    """
    tap_stream_id = "ad_analytics_by_campaign"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "CAMPAIGN",
        "timeGranularity": "DAILY",
        "count": 10000
    }

class AdAnalyticsByCreative(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting#analytics-finder
    """
    tap_stream_id = "ad_analytics_by_creative"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["creative_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "CREATIVE",
        "timeGranularity": "DAILY",
        "count": 10000
    }

class AdAnalyticsByMemberCompanySize(LinkedInAds):
    """
    https://docs.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting#analytics-finder
    """
    tap_stream_id = "ad_analytics_by_member_company_size"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_COMPANY_SIZE",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberIndustry(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_industry"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_INDUSTRY",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberSeniority(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_seniority"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_SENIORITY",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberJobTitle(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_job_title"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_JOB_TITLE",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberJobFunction(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_job_function"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_JOB_FUNCTION",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberCountryV2(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_country_v2"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_COUNTRY_V2",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberRegionV2(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_region_v2"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_REGION_V2",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByMemberCompany(LinkedInAds):
    tap_stream_id = "ad_analytics_by_member_company"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "MEMBER_COMPANY",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class AdAnalyticsByPlacementName(LinkedInAds):
    tap_stream_id = "ad_analytics_by_placement_name"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["campaign_id", "start_at"]
    account_filter = "accounts_param"
    path = "adAnalytics"
    foreign_key = "id"
    data_key = "elements"
    parent = "campaigns"
    params = {
        "q": "analytics",
        "pivot": "PLACEMENT_NAME",
        "timeGranularity": "MONTHLY",
        "count": 10000
    }

class LeadSyncStream(LinkedInAds):
    """
    Base of the Lead Sync streams: one owner finder (q=owner) per ad account, start/count
    pages. A 403 (or a 401 about leads) for an account skips this stream for that account
    only (leads.lead_access_denial); the other accounts and streams carry on.
    """
    path = None
    data_key = "elements"
    account_filter = None
    headers = {'X-Restli-Protocol-Version': "2.0.0"}

    def owner_params(self, account_id, window=None):
        """The finder's query parameters for one account (before start/count)."""
        raise NotImplementedError

    def to_record(self, element):
        raise NotImplementedError

    def fetch_pages(self, client, account_id, page_size, window=None):
        """Every page of the finder for one account, as lists of raw elements."""
        start = 0
        while True:
            params = {**self.owner_params(account_id, window), 'start': start, 'count': page_size}
            query = '&'.join('{}={}'.format(key, value) for key, value in params.items())
            url = '{}/{}?{}'.format(BASE_URL, self.path, query)
            LOGGER.info('URL for %s: %s', self.tap_stream_id, url)
            data = client.get(url=url, endpoint=self.tap_stream_id, headers=dict(self.headers))
            elements = data.get(self.data_key) or []
            if elements:
                yield elements
            if leads.page_is_last(data, start, page_size):
                return
            start += len(elements)

    def sync_account(self, client, catalog, account_id, page_size, last_datetime, window=None):
        """Write one account's records. Returns (records, max bookmark)."""
        total, max_bookmark = 0, last_datetime
        for elements in self.fetch_pages(client, account_id, page_size, window):
            records = [self.to_record(element) for element in elements]
            max_bookmark, count = self.process_records(
                catalog=catalog,
                records=records,
                time_extracted=utils.now(),
                bookmark_field=next(iter(self.replication_keys)),
                max_bookmark_value=max_bookmark,
                last_datetime=last_datetime)
            total += count
        return total, max_bookmark


class LeadForms(LeadSyncStream):
    """
    The lead gen forms each ad account owns (every version LinkedIn returns).
    https://learn.microsoft.com/en-us/linkedin/marketing/lead-sync/leadsync#find-forms-by-owner
    """
    tap_stream_id = "lead_forms"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified"]
    key_properties = ["id"]
    path = "leadForms"

    def owner_params(self, account_id, window=None):
        return {'q': 'owner', 'owner': leads.owner_param(account_id)}

    def to_record(self, element):
        return leads.lead_form_record(element)

    # pylint: disable=too-many-arguments,unused-argument
    def sync_endpoint(self, client, catalog, state, page_size, start_date, selected_streams,
                      date_window_size, parent_id=None, account_list=None, failed_streams=None,
                      **kwargs):
        total = 0
        max_bookmark = None
        for account_id in account_list or []:
            try:
                count, bookmark = self.sync_account(client, catalog, account_id, page_size, None)
            except (LinkedInForbiddenError, LinkedInUnauthorizedError) as error:
                reason = leads.lead_access_denial(error)
                if reason is None:
                    raise
                leads.log_lead_access_skip(self.tap_stream_id, account_id, reason, error)
                continue
            total += count
            if bookmark and (max_bookmark is None or strptime_to_utc(bookmark) > strptime_to_utc(max_bookmark)):
                max_bookmark = bookmark
            LOGGER.info('%s: account %s: %s forms', self.tap_stream_id, account_id, count)
        return total, max_bookmark or self.get_bookmark(state, start_date)


class LeadFormResponses(LeadSyncStream):
    """
    The leads submitted to each ad account's forms (leadType SPONSORED), test leads included
    (test_lead), incremental by submitted_at with one bookmark per account:
    bookmarks.lead_form_responses = {"<account id>": "<submitted_at>"}. Each run asks
    for submittedAtTimeRange from the account's bookmark less LEAD_RESPONSE_LOOKBACK_DAYS
    (start_date for a new account) to now. An account LinkedIn refuses keeps its bookmark.
    https://learn.microsoft.com/en-us/linkedin/marketing/lead-sync/leadsync#find-lead-form-responses-by-owner
    """
    tap_stream_id = "lead_form_responses"
    replication_method = "INCREMENTAL"
    replication_keys = ["submitted_at"]
    key_properties = ["id"]
    path = "leadFormResponses"

    def owner_params(self, account_id, window=None):
        params = {
            'q': 'owner',
            'owner': leads.owner_param(account_id),
            'leadType': '(leadType:SPONSORED)',
            'limitedToTestLeads': 'false',
        }
        if window:
            params['submittedAtTimeRange'] = '(start:{},end:{})'.format(*window)
        return params

    def to_record(self, element):
        return leads.lead_form_response_record(element)

    def account_bookmarks(self, state):
        value = (state or {}).get('bookmarks', {}).get(self.tap_stream_id)
        return dict(value) if isinstance(value, dict) else {}

    # pylint: disable=too-many-arguments,too-many-locals,unused-argument
    def sync_endpoint(self, client, catalog, state, page_size, start_date, selected_streams,
                      date_window_size, parent_id=None, account_list=None, failed_streams=None,
                      lead_scope_granted=True, **kwargs):
        bookmarks = self.account_bookmarks(state)
        if not lead_scope_granted:
            leads.log_lead_access_skip(
                self.tap_stream_id, '*', 'scope',
                'the sign-in was not granted {}; sign in again to grant lead access'.format(leads.LEAD_SYNC_SCOPES[0]))
            return 0, bookmarks
        now = utils.now()
        end_ms = int(now.timestamp() * 1000)
        total = 0
        for account_id in account_list or []:
            account_key = str(account_id)
            last_datetime = bookmarks.get(account_key) or start_date
            window_start = strptime_to_utc(last_datetime) - timedelta(days=leads.LEAD_RESPONSE_LOOKBACK_DAYS)
            window = (int(window_start.timestamp() * 1000), end_ms)
            try:
                count, bookmark = self.sync_account(
                    client, catalog, account_id, page_size, strftime(window_start), window)
            except (LinkedInForbiddenError, LinkedInUnauthorizedError) as error:
                reason = leads.lead_access_denial(error)
                if reason is None:
                    raise
                leads.log_lead_access_skip(self.tap_stream_id, account_id, reason, error)
                continue
            total += count
            # An account with no leads yet keeps no bookmark: it starts from start_date again.
            if bookmark and strptime_to_utc(bookmark) > strptime_to_utc(last_datetime):
                bookmarks[account_key] = bookmark
            LOGGER.info('%s: account %s: %s responses since %s', self.tap_stream_id, account_id, count,
                        strftime(window_start))
        return total, bookmarks


# Dictionary of the stream classes

class Conversions(LinkedInAds):
    """
    The conversion rules of each ad account (Fivetran CONVERSION_HISTORY columns), from the
    Conversions API's account finder (q=account), start/count pages.
    https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/conversion-tracking#find-conversions-by-ad-account
    """
    tap_stream_id = "conversions"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified"]
    key_properties = ["id"]
    path = "conversions"
    data_key = "elements"
    account_filter = None
    headers = {'X-Restli-Protocol-Version': "2.0.0"}

    def fetch_pages(self, client, account_id, page_size):
        """Every page of one account's conversions, as lists of raw elements."""
        start = 0
        while True:
            query = 'q=account&account={}&start={}&count={}'.format(
                conversions.account_param(account_id), start, page_size)
            url = '{}/{}?{}'.format(BASE_URL, self.path, query)
            LOGGER.info('URL for %s: %s', self.tap_stream_id, url)
            data = client.get(url=url, endpoint=self.tap_stream_id, headers=dict(self.headers))
            elements = data.get(self.data_key) or []
            if elements:
                yield elements
            if leads.page_is_last(data, start, page_size):
                return
            start += len(elements)

    # pylint: disable=too-many-arguments,unused-argument
    def sync_endpoint(self, client, catalog, state, page_size, start_date, selected_streams,
                      date_window_size, parent_id=None, account_list=None, failed_streams=None,
                      **kwargs):
        total = 0
        for account_id in account_list or []:
            count_for_account = 0
            for elements in self.fetch_pages(client, account_id, page_size):
                records = [conversions.conversion_record(element, account_id) for element in elements]
                _, count = self.process_records(
                    catalog=catalog,
                    records=records,
                    time_extracted=utils.now())
                count_for_account += count
            total += count_for_account
            LOGGER.info('%s: account %s: %s conversions', self.tap_stream_id, account_id, count_for_account)
        return total, self.get_bookmark(state, start_date)


class AdAnalyticsByCreativeWithConversionBreakdown(LinkedInAds):
    """
    Conversions per day, campaign, creative and conversion (Fivetran's
    AD_ANALYTICS_BY_CREATIVE_WITH_CONVERSION_BREAKDOWN). One adAnalytics statistics call per
    ad account and window, pivoted by CAMPAIGN, CREATIVE and CONVERSION (conversions.py).

    Windows as the other daily analytics streams: from 7 days before the bookmark to today,
    date_window_size days each. LinkedIn sends only rows with a conversion, so the bookmark is
    the last day read (today) once every account is done, not the last row's day: an account
    with no conversions does not re-read from start_date each run. A window that comes back at
    LinkedIn's row cap is asked again one day at a time.
    """
    tap_stream_id = "ad_analytics_by_creative_with_conversion_breakdown"
    replication_method = "INCREMENTAL"
    replication_keys = ["end_at"]
    key_properties = ["creative_id", "conversion_id", "start_at"]
    path = "adAnalytics"
    data_key = "elements"
    account_filter = None
    params = {"count": ANALYTICS_ROW_LIMIT}

    def fetch_window(self, client, account_id, window):
        """Every row of one account and window (raw adAnalytics elements)."""
        window_start, window_end = window
        LOGGER.info('Syncing %s for account %s from %s to %s', self.tap_stream_id, account_id, window_start, window_end)
        rows, maybe_truncated = fetch_analytics_rows(client, self.tap_stream_id, conversions.statistics_params(
            account_id, window_start, window_end, self.params['count']))
        if not maybe_truncated or window_start >= window_end:
            if maybe_truncated:
                LOGGER.warning('%s: account %s, %s: %s rows, LinkedIn may have cut some',
                               self.tap_stream_id, account_id, window_start, len(rows))
            return rows
        LOGGER.info('%s: account %s, %s to %s may be cut at %s rows; asking one day at a time',
                    self.tap_stream_id, account_id, window_start, window_end, len(rows))
        rows = []
        day = window_start
        while day <= window_end:
            rows.extend(self.fetch_window(client, account_id, (day, day)))
            day += timedelta(days=1)
        return rows

    # pylint: disable=too-many-arguments,too-many-locals,unused-argument
    def sync_endpoint(self, client, catalog, state, page_size, start_date, selected_streams,
                      date_window_size, parent_id=None, account_list=None, max_concurrency=1,
                      failed_streams=None, **kwargs):
        last_datetime = self.get_bookmark(state, start_date)
        today = last_day()
        lookback = lookback_days(self.tap_stream_id)
        windows = analytics_windows(last_datetime, date_window_size, today, lookback)
        LOGGER.info('%s: re-reading %s days before %s', self.tap_stream_id, lookback, last_datetime)
        plans = [(account_id, window) for account_id in account_list or [] for window in windows]
        # Rows from the lookback on are written (as the other analytics streams).
        write_from = strftime(strptime_to_utc(last_datetime) - timedelta(days=lookback))
        max_bookmark = last_datetime
        total = 0

        def fetch(plan):
            return self.fetch_window(client, plan[0], plan[1])

        for (account_id, _window), rows in zip(plans, run_ordered(fetch, plans, max_concurrency)):
            merged = {}
            for element in rows:
                row = conversions.breakdown_element(element, account_id)
                merged[conversions.breakdown_key(row)] = row
            if not merged:
                continue
            records = transform_json({self.data_key: list(merged.values())}, self.tap_stream_id)[self.data_key]
            max_bookmark, count = self.process_records(
                catalog=catalog,
                records=records,
                time_extracted=utils.now(),
                bookmark_field='end_at',
                max_bookmark_value=max_bookmark,
                last_datetime=write_from)
            total += count
        if windows:
            read_to = strftime(datetime.datetime.combine(windows[-1][1], datetime.time(), tzinfo=datetime.timezone.utc))
            if strptime_to_utc(read_to) > strptime_to_utc(max_bookmark):
                max_bookmark = read_to
        LOGGER.info('%s: %s rows for %s accounts', self.tap_stream_id, total, len(account_list or []))
        return total, max_bookmark


class Posts(LinkedInAds):
    """
    The posts behind the creatives (Fivetran's POST_HISTORY and CONTENT): every
    urn:li:share / urn:li:ugcPost the creatives listed this run point at, BATCH_SIZE per batch
    get, up to max_concurrency calls at once. Runs after campaigns (whose creatives it needs).

    A post LinkedIn won't return (404 deleted, 403 another organization's) is left out and counted;
    a refused call (400/403/404 for the whole batch) fails the stream as any other.
    https://learn.microsoft.com/en-us/linkedin/marketing/community-management/shares/posts-api#batch-get-posts
    """
    tap_stream_id = "posts"
    replication_method = "FULL_TABLE"
    replication_keys = ["last_modified_time"]
    key_properties = ["id"]
    path = "posts"
    data_key = "results"
    account_filter = None

    # pylint: disable=too-many-arguments,too-many-locals,unused-argument
    def sync_endpoint(self, client, catalog, state, page_size, start_date, selected_streams,
                      date_window_size, parent_id=None, account_list=None, max_concurrency=1,
                      failed_streams=None, **kwargs):
        references = POST_REFERENCES or posts.References()
        batches = references.batches()
        LOGGER.info('POSTS creatives_with_posts=%s posts=%s batches=%s since=%s unchanged_skipped=%s',
                    references.creatives, len(references.accounts), len(batches),
                    references.since.date().isoformat() if references.since else 'everything',
                    references.skipped_unchanged)

        def fetch(urns):
            return client.get(url=posts.batch_url(BASE_URL, urns), endpoint=self.tap_stream_id,
                              headers=dict(posts.HEADERS))

        total = 0
        missing = {}
        max_bookmark = self.get_bookmark(state, start_date)
        for urns, data in zip(batches, run_ordered(fetch, batches, max_concurrency)):
            results = data.get('results') or {}
            for urn, error in (data.get('errors') or {}).items():
                status = str((error or {}).get('status'))
                missing[status] = missing.get(status, 0) + 1
            records = [posts.post_record(results[urn], references.accounts.get(urn))
                       for urn in urns if urn in results]
            if not records:
                continue
            max_bookmark, count = self.process_records(
                catalog=catalog, records=records, time_extracted=utils.now(),
                bookmark_field='last_modified_time', max_bookmark_value=max_bookmark)
            total += count
        LOGGER.info('POSTS records=%s not_returned=%s', total,
                    ', '.join('{} HTTP {}'.format(n, s) for s, n in sorted(missing.items())) or 0)
        return total, max_bookmark


STREAMS = {
    "accounts": Accounts,
    "video_ads": VideoAds,
    "account_users": AccountUsers,
    "campaign_groups": CampaignGroups,
    "campaigns": Campaigns,
    "creatives": Creatives,
    "ad_analytics_by_campaign": AdAnalyticsByCampaign,
    "ad_analytics_by_creative": AdAnalyticsByCreative,
    "ad_analytics_by_member_company_size": AdAnalyticsByMemberCompanySize,
    "ad_analytics_by_member_industry": AdAnalyticsByMemberIndustry,
    "ad_analytics_by_member_seniority": AdAnalyticsByMemberSeniority,
    "ad_analytics_by_member_job_title": AdAnalyticsByMemberJobTitle,
    "ad_analytics_by_member_job_function": AdAnalyticsByMemberJobFunction,
    "ad_analytics_by_member_country_v2": AdAnalyticsByMemberCountryV2,
    "ad_analytics_by_member_region_v2": AdAnalyticsByMemberRegionV2,
    "ad_analytics_by_member_company": AdAnalyticsByMemberCompany,
    "ad_analytics_by_placement_name": AdAnalyticsByPlacementName,
    "lead_forms": LeadForms,
    "lead_form_responses": LeadFormResponses,
    "conversions": Conversions,
    "ad_analytics_by_creative_with_conversion_breakdown": AdAnalyticsByCreativeWithConversionBreakdown,
    "posts": Posts,
}
