"""
Conversions: the conversion rules of each ad account, and their results per day, campaign,
creative and conversion.

- `conversions`: LinkedIn's Conversions API, one `q=account` finder per ad account
  (start/count pages). Columns follow Fivetran's CONVERSION_HISTORY, plus `campaigns` and
  `associated_campaigns` (Fivetran's CONVERSION_ASSOCIATED_CAMPAIGN).
  https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/conversion-tracking
- `ad_analytics_by_creative_with_conversion_breakdown`: Fivetran's table of the same name
  (key conversion_id, creative_id, day). adAnalytics `q=statistics` with
  pivots CAMPAIGN, CREATIVE, CONVERSION (3 is LinkedIn's limit), timeGranularity DAILY, one
  account-wide call per window. With a CONVERSION pivot LinkedIn returns only the conversion
  metrics (impressions, clicks and cost come back 0 or not at all), and only rows with a
  conversion, so those are the fields asked for.
  https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting

This module only builds requests and reshapes records; the streams are in streams.py.
"""
import json
from datetime import datetime, timezone

CONVERSION_URN_PREFIX = 'urn:lla:llaPartnerConversion:'
CREATIVE_URN_PREFIX = 'urn:li:sponsoredCreative:'
CAMPAIGN_URN_PREFIX = 'urn:li:sponsoredCampaign:'

CONVERSION_PIVOTS = ('CAMPAIGN', 'CREATIVE', 'CONVERSION')

# The metrics LinkedIn fills for a CONVERSION pivot (checked against the API, version 202601).
# Fewer than 20, so one call per window holds them with dateRange and pivotValues.
CONVERSION_METRICS = (
    'externalWebsiteConversions',
    'externalWebsitePostClickConversions',
    'externalWebsitePostViewConversions',
    'conversionValueInLocalCurrency',
    'viralExternalWebsiteConversions',
    'viralExternalWebsitePostClickConversions',
    'viralExternalWebsitePostViewConversions',
)


def account_param(account_id):
    """The Rest.li 2.0 account value for the conversions finder, URN encoded."""
    return 'urn%3Ali%3AsponsoredAccount%3A{}'.format(account_id)


def statistics_params(account_id, window_start, window_end, count):
    """adAnalytics query for one account and window (Rest.li 1.0 syntax, as the tap's other
    adAnalytics calls)."""
    params = {'q': 'statistics'}
    for index, pivot in enumerate(CONVERSION_PIVOTS):
        params['pivots[{}]'.format(index)] = pivot
    params.update({
        'timeGranularity': 'DAILY',
        'accounts[0]': 'urn:li:sponsoredAccount:{}'.format(account_id),
        'dateRange.start.day': window_start.day,
        'dateRange.start.month': window_start.month,
        'dateRange.start.year': window_start.year,
        'dateRange.end.day': window_end.day,
        'dateRange.end.month': window_end.month,
        'dateRange.end.year': window_end.year,
        'fields': ','.join(('dateRange', 'pivotValues') + CONVERSION_METRICS),
        'start': 0,
        'count': count,
    })
    return params


def _id_of(urn, prefix):
    if isinstance(urn, str) and urn.startswith(prefix):
        value = urn[len(prefix):]
        if value.isdigit():
            return int(value)
    return None


def breakdown_element(element, account_id):
    """One adAnalytics row, before transform_json: its campaign, creative and conversion URNs
    as fields (LinkedIn lists pivotValues in pivot order; matched by URN type anyway), and the
    ad account it was asked for.

    transform_json then makes campaign_id, creative_id and account_id from the URNs, and
    start_at / end_at from dateRange. conversion_id is set here: its URN (urn:lla:...) is not
    one transform_urn reads.
    """
    row = dict(element)
    row['account'] = 'urn:li:sponsoredAccount:{}'.format(account_id)
    for urn in element.get('pivotValues') or []:
        if not isinstance(urn, str):
            continue
        if urn.startswith(CAMPAIGN_URN_PREFIX):
            row['campaign'] = urn
        elif urn.startswith(CREATIVE_URN_PREFIX):
            row['creative'] = urn
        elif urn.startswith(CONVERSION_URN_PREFIX):
            row['conversion'] = urn
            row['conversionId'] = _id_of(urn, CONVERSION_URN_PREFIX)
    return row


def breakdown_key(element):
    """(creative, conversion, start day) of a row from breakdown_element."""
    start = (element.get('dateRange') or {}).get('start') or {}
    return (element.get('creative'), element.get('conversion'),
            (start.get('year'), start.get('month'), start.get('day')))


def _millis_to_iso(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return datetime.fromtimestamp(value / 1000.0, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


def _value(element):
    value = element.get('value')
    return value if isinstance(value, dict) else {}


def _number_or_none(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def conversion_record(element, account_id):
    """One conversion rule as a `conversions` row (Fivetran CONVERSION_HISTORY columns)."""
    associated = []
    for item in element.get('associatedCampaigns') or []:
        if not isinstance(item, dict):
            continue
        campaign = item.get('campaign')
        associated.append({
            'campaign': campaign,
            'campaign_id': _id_of(campaign, CAMPAIGN_URN_PREFIX),
            'associated_at': _millis_to_iso(item.get('associatedAt')),
        })
    url_match = element.get('urlMatchRuleExpression')
    account = element.get('account') or 'urn:li:sponsoredAccount:{}'.format(account_id)
    return {
        'id': element.get('id'),
        'account': account,
        'account_id': _id_of(account, 'urn:li:sponsoredAccount:'),
        'name': element.get('name'),
        'type': element.get('type'),
        'enabled': element.get('enabled'),
        'conversion_method': element.get('conversionMethod'),
        'attribution_type': element.get('attributionType'),
        'post_click_attribution_window_size': element.get('postClickAttributionWindowSize'),
        'view_through_attribution_window_size': element.get('viewThroughAttributionWindowSize'),
        'value_type': element.get('valueType'),
        'value_amount': _number_or_none(_value(element).get('amount')),
        'value_currency_code': _value(element).get('currencyCode'),
        'image_pixel_tag': element.get('imagePixelTag'),
        'url_match_rule_expression': None if url_match is None else _json(url_match),
        'url_rules': None if element.get('urlRules') is None else _json(element.get('urlRules')),
        'campaigns': [c for c in element.get('campaigns') or [] if isinstance(c, str)],
        'associated_campaigns': associated,
        'created': _millis_to_iso(element.get('created')),
        'last_modified': _millis_to_iso(element.get('lastModified')),
        'last_callback_at': _millis_to_iso(element.get('lastCallbackAt')),
        'latest_first_party_callback_at': _millis_to_iso(element.get('latestFirstPartyCallbackAt')),
    }


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False)
