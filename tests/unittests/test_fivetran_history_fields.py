"""
The creative and campaign fields behind Fivetran's CREATIVE_HISTORY and CAMPAIGN_HISTORY columns
(review_status, leadgen_call_to_action_*, spotlight_*, follower_*, document_ad_*, text_ad_image,
connected_television_only, *frequency_optimization_preference_*): LinkedIn's answers go through
transform_json and the stream schema the way process_records writes them.
"""
import copy
import json
import os
import unittest

from singer import Transformer, UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING

from tap_linkedin_ads.transform import transform_json

SCHEMAS = os.path.join(os.path.dirname(__file__), '..', '..', 'tap_linkedin_ads', 'schemas')

# Real answers of GET /rest/adAccounts/{account}/creatives (Blackbird, 2026-12-07), trimmed.
LEADGEN = {
    "id": "urn:li:sponsoredCreative:1252101913", "name": "crwd-frai-apj-ind-en-rtg-websitevisitors-wht-faisr-hyad_v2_c1_x_x",
    "isTest": False, "review": {"status": "APPROVED"}, "account": "urn:li:sponsoredAccount:508149076",
    "content": {"reference": "urn:li:share:7455019969869692928"}, "campaign": "urn:li:sponsoredCampaign:474785383",
    "createdAt": 1777415269736, "isServing": True, "intendedStatus": "ACTIVE", "lastModifiedAt": 1796582092463,
    "leadgenCallToAction": {"label": "DOWNLOAD", "destination": "urn:li:adForm:1004890076"},
}
SPOTLIGHT = {
    "id": "urn:li:sponsoredCreative:76042804", "review": {"status": "APPROVED"}, "account": "urn:li:sponsoredAccount:500803319",
    "content": {"spotlight": {
        "logo": "urn:li:image:C4D0BAQHT-jBl0fT7rw", "headline": "Get Started for FREE. No Credit Card Required.",
        "description": "Falcon Prevent™ Protects from Malware, Ransomware & Fileless Attacks",
        "landingPage": "https://go.crowdstrike.com/try-falcon-prevent.html", "callToAction": "Free Trial",
        "organizationName": "CrowdStrike", "showMemberProfilePhoto": True}},
    "campaign": "urn:li:sponsoredCampaign:146353234", "createdAt": 1547747546000, "lastModifiedAt": 1722374416812,
    "servingHoldReasons": ["STOPPED", "CAMPAIGN_STOPPED"],
}
FOLLOW = {
    "id": "urn:li:sponsoredCreative:58395976", "review": {"status": "APPROVED"}, "account": "urn:li:sponsoredAccount:507464990",
    "content": {"follow": {
        "logo": "urn:li:image:C4E0BAQHKGN5t7fosjA", "headline": {"preApproved": "MEMBER_GROW_BUSINESS_NEWS_INSIGHTS"},
        "description": {"preApproved": "STAY_INFORMED_ON_INDUSTRY_NEWS_AND_TRENDS"},
        "callToAction": "VISIT_ORGANIZATION_COMPANY_PAGE", "organizationName": "Customer.io", "showMemberProfilePhoto": True}},
    "campaign": "urn:li:sponsoredCampaign:134312406", "createdAt": 1538692685000, "lastModifiedAt": 1724098374462,
}
DOCUMENT = {
    "id": "urn:li:sponsoredCreative:1267721533", "name": "Japan GTR", "review": {"status": "APPROVED"},
    "account": "urn:li:sponsoredAccount:508149076",
    "content": {"documentAd": {"reference": "urn:li:ugcPost:7463030684102746112", "gatedLeadgenPreviewPageCount": 1}},
    "campaign": "urn:li:sponsoredCampaign:679502213", "createdAt": 1779325172807, "lastModifiedAt": 1788655130911,
    "leadgenCallToAction": {"label": "UNLOCK_FULL_DOCUMENT", "destination": "urn:li:adForm:1013970014"},
}
TEXT_AD = {
    "id": "urn:li:sponsoredCreative:51231784", "review": {"status": "APPROVED"}, "account": "urn:li:sponsoredAccount:500803319",
    "content": {"textAd": {"image": "urn:li:image:C560EAQHuv2MSwY-Z_A", "headline": "Guide to AV Replacement",
                           "description": "How to getter protection & performance.",
                           "landingPage": "https://www.crowdstrike.com/resources/white-papers/guide-to-av-replacement/"}},
    "campaign": "urn:li:sponsoredCampaign:130404374", "createdAt": 1491935051000, "lastModifiedAt": 1723132681621,
}
# The Creatives API's eventAd member (LinkedIn's docs; no event ad of Blackbird's is readable today).
EVENT = {
    "id": "urn:li:sponsoredCreative:490741914", "review": {"status": "REJECTED", "rejectionReasons": ["OTHER"]},
    "account": "urn:li:sponsoredAccount:511538899",
    "content": {"eventAd": {"post": "urn:li:ugcPost:7243920427037659138", "event": "urn:li:event:7242913747168632832",
                            "directSponsoredContent": True, "hidePreviewVideo": False}},
    "campaign": "urn:li:sponsoredCampaign:1", "createdAt": 1727000000000, "lastModifiedAt": 1727000000000,
    "inlineContent": {"post": {"commentary": "Join us", "visibility": "PUBLIC"}},
}

# Real answer of GET /rest/adAccounts/539100819/adCampaigns/831832694 (2026-12-07), trimmed, with the
# optimizationPreference it had in July 2026 (Fivetran's rows: MAX_FREQUENCY 4 per 7 DAY).
CTV_CAMPAIGN = {
    "id": 831832694, "name": "TOFU - Connected TV", "test": False, "type": "SPONSORED_UPDATES", "format": "SINGLE_VIDEO",
    "locale": {"country": "US", "language": "en"}, "status": "PAUSED", "account": "urn:li:sponsoredAccount:539100819",
    "version": {"versionTag": "136"}, "costType": "CPM", "unitCost": {"amount": "36.77", "currencyCode": "USD"},
    "dailyBudget": {"amount": "1140", "currencyCode": "USD"}, "totalBudget": {"amount": "60000", "currencyCode": "USD"},
    "runSchedule": {"start": 1783960699667}, "campaignGroup": "urn:li:sponsoredCampaignGroup:1104614314",
    "changeAuditStamps": {"created": {"time": 1783960014729}, "lastModified": {"time": 1788317382480}},
    "offsiteDeliveryEnabled": True, "connectedTelevisionOnly": True, "audienceExpansionEnabled": False,
    "optimizationPreference": {"frequencyOptimizationPreference": {
        "optimizationType": "MAX_FREQUENCY", "frequency": 4, "timeSpan": {"duration": 7, "unit": "DAY"}}},
}


def written(stream, element):
    """The record process_records writes for one element of LinkedIn's answer."""
    with open(os.path.join(SCHEMAS, '{}.json'.format(stream))) as schema_file:
        schema = json.load(schema_file)
    record = transform_json({'elements': [copy.deepcopy(element)]}, stream)['elements'][0]
    with Transformer(integer_datetime_fmt=UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        return transformer.transform(record, schema, {})


class TestCreativeFields(unittest.TestCase):

    def test_review_and_lead_gen_call_to_action(self):
        record = written('creatives', LEADGEN)
        self.assertEqual(record['review'], {'status': 'APPROVED'})
        self.assertEqual(record['leadgen_call_to_action'],
                         {'label': 'DOWNLOAD', 'destination': 'urn:li:adForm:1004890076'})
        self.assertEqual(record['content'], {'reference': 'urn:li:share:7455019969869692928'})

    def test_spotlight(self):
        self.assertEqual(written('creatives', SPOTLIGHT)['content']['spotlight'], {
            'logo': 'urn:li:image:C4D0BAQHT-jBl0fT7rw', 'headline': 'Get Started for FREE. No Credit Card Required.',
            'description': 'Falcon Prevent™ Protects from Malware, Ransomware & Fileless Attacks',
            'landing_page': 'https://go.crowdstrike.com/try-falcon-prevent.html', 'call_to_action': 'Free Trial',
            'organization_name': 'CrowdStrike', 'show_member_profile_photo': True})

    def test_follow_texts_are_flattened(self):
        self.assertEqual(written('creatives', FOLLOW)['content']['follow'], {
            'logo': 'urn:li:image:C4E0BAQHKGN5t7fosjA', 'headline': 'MEMBER_GROW_BUSINESS_NEWS_INSIGHTS',
            'description': 'STAY_INFORMED_ON_INDUSTRY_NEWS_AND_TRENDS', 'call_to_action': 'VISIT_ORGANIZATION_COMPANY_PAGE',
            'organization_name': 'Customer.io', 'show_member_profile_photo': True})

    def test_follow_custom_text(self):
        element = copy.deepcopy(FOLLOW)
        element['content']['follow']['headline'] = {'custom': 'Follow us'}
        self.assertEqual(written('creatives', element)['content']['follow']['headline'], 'Follow us')

    def test_document_ad(self):
        record = written('creatives', DOCUMENT)
        self.assertEqual(record['content']['document_ad'],
                         {'reference': 'urn:li:ugcPost:7463030684102746112', 'gated_leadgen_preview_page_count': 1})
        self.assertEqual(record['leadgen_call_to_action']['label'], 'UNLOCK_FULL_DOCUMENT')

    def test_text_ad_image(self):
        record = written('creatives', TEXT_AD)
        self.assertEqual(record['content']['text_ad']['image'], 'urn:li:image:C560EAQHuv2MSwY-Z_A')
        self.assertEqual(record['content']['text_ad']['headline'], 'Guide to AV Replacement')

    def test_event_ad_review_reasons_and_inline_content(self):
        record = written('creatives', EVENT)
        self.assertEqual(record['content']['event_ad'], {
            'post': 'urn:li:ugcPost:7243920427037659138', 'event': 'urn:li:event:7242913747168632832',
            'direct_sponsored_content': True, 'hide_preview_video': False})
        self.assertEqual(record['review'], {'status': 'REJECTED', 'rejection_reasons': ['OTHER']})
        self.assertEqual(json.loads(record['inline_content']),
                         {'post': {'commentary': 'Join us', 'visibility': 'PUBLIC'}})

    def test_existing_fields_unchanged(self):
        record = written('creatives', LEADGEN)
        self.assertEqual(record['id'], 'urn:li:sponsoredCreative:1252101913')
        self.assertEqual(record['account_id'], 508149076)
        self.assertEqual(record['campaign_id'], 474785383)
        self.assertEqual(record['intended_status'], 'ACTIVE')
        self.assertTrue(record['is_serving'])


class TestCampaignFields(unittest.TestCase):

    def test_connected_tv_and_frequency_preference(self):
        record = written('campaigns', CTV_CAMPAIGN)
        self.assertTrue(record['connected_television_only'])
        self.assertEqual(record['optimization_preference'], {'frequency_optimization_preference': {
            'optimization_type': 'MAX_FREQUENCY', 'frequency': 4, 'time_span': {'duration': 7, 'unit': 'DAY'}}})

    def test_budgets_locale_version_already_written(self):
        record = written('campaigns', CTV_CAMPAIGN)
        self.assertEqual(record['locale'], {'country': 'US', 'language': 'en'})
        self.assertEqual(record['version'], {'version_tag': '136'})
        self.assertEqual(record['daily_budget']['currency_code'], 'USD')
        self.assertEqual(float(record['daily_budget']['amount']), 1140.0)
        self.assertEqual(float(record['unit_cost']['amount']), 36.77)
        self.assertEqual(record['total_budget']['amount'], '60000')

    def test_without_the_new_fields(self):
        element = {k: v for k, v in CTV_CAMPAIGN.items() if k not in ('connectedTelevisionOnly', 'optimizationPreference')}
        record = written('campaigns', element)
        self.assertNotIn('connected_television_only', record)
        self.assertNotIn('optimization_preference', record)
