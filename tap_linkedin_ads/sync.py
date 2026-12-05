import singer
from tap_linkedin_ads.streams import (STREAMS, STREAM_ERRORS, StreamSyncErrors, write_bookmark,
                                     normalize_max_concurrency, record_stream_failure, set_lookback_days,
                                     set_end_date)
from tap_linkedin_ads import leads, posts
from tap_linkedin_ads import streams as streams_module

LOGGER = singer.get_logger()

LOOKBACK_WINDOW = 7
DATE_WINDOW_SIZE = 30 # days
PAGE_SIZE = 100

def update_currently_syncing(state, stream_name):
    """
    Currently syncing sets the stream currently being delivered in the state.
    If the integration is interrupted, this state property is used to identify the
    starting point to continue from.

    Reference: https://github.com/singer-io/singer-python/blob/master/singer/bookmarks.py#L41-L46
    """
    if (stream_name is None) and ('currently_syncing' in state):
        # Remove the existing currently_syncing stream from the state for the complete sync
        del state['currently_syncing']
    else:
        # Set currently_syncing stream
        singer.set_currently_syncing(state, stream_name)
    singer.write_state(state)

def get_streams_to_sync(selected_streams):
    """
    Get lists of streams to call the sync method.
    For children, ensure that dependent parent_stream is included even if it is not selected.
    """
    streams_to_sync = []

    # Loop thru all selected streams
    for stream_name in selected_streams:
        stream_obj = STREAMS[stream_name]
        # If the stream has a parent_stream, then it is a child stream
        parent_stream = hasattr(stream_obj, 'parent') and stream_obj.parent

        # Append selected parent streams
        if not parent_stream:
            streams_to_sync.append(stream_name)
        else:
            # Append un-selected parent streams of selected children
            if parent_stream not in selected_streams and parent_stream not in streams_to_sync:
                streams_to_sync.append(parent_stream)

    return streams_to_sync

def get_page_size(config):
    """
    Get page size from config.
    Return the default value if an empty string is given and raise an exception if an invalid value is given.
    """
    page_size = config.get('page_size', PAGE_SIZE)
    if page_size == "":
        return PAGE_SIZE
    try:
        if isinstance(page_size, float):
            raise Exception

        page_size = int(page_size)
        if page_size <= 0:
            # Raise an exception if negative page_size is given in the config.
            raise Exception
        return page_size
    except Exception:
        raise Exception("The entered page size ({}) is invalid".format(page_size))

def sync(client, config, catalog, state):
    """
    sync selected streams.
    """
    start_date = config['start_date']
    page_size = get_page_size(config)

    if config.get('date_window_size'):
        LOGGER.info('Using non-standard date window size of %s', config.get('date_window_size'))
        date_window_size = int(config.get('date_window_size'))
    else:
        date_window_size = DATE_WINDOW_SIZE
        LOGGER.info('Using standard date window size of %s', DATE_WINDOW_SIZE)

    # member_pivots_by_account: one account-wide call per window instead of one per
    # campaign, with up to max_concurrency analytics calls at once, for the streams whose
    # pivot LinkedIn's statistics finder accepts. None of the MEMBER_* pivots is accepted
    # (streams.STATISTICS_PIVOTS), so those streams take one call per campaign either way.
    member_pivots_by_account = str(config.get('member_pivots_by_account', True)).lower() not in ('false', '0', 'no', '')
    max_concurrency = normalize_max_concurrency(config.get('max_concurrency'))
    # daily_analytics_by_account (v1.8.0, default on): ad_analytics_by_campaign and
    # ad_analytics_by_creative take one call per account, window and field chunk instead of
    # one per campaign. creatives_by_account: creatives listed per account, not per campaign.
    def flag(name):
        return str(config.get(name, True)).lower() not in ('false', '0', 'no', '')
    daily_analytics_by_account = flag('daily_analytics_by_account')
    creatives_by_account = flag('creatives_by_account')
    # lookback_days_by_stream: {"<daily analytics stream>": days} over the tap's defaults
    # (7 days; 30 for the conversion breakdown).
    LOGGER.info('lookback days by stream (7 unless listed): %s',
                set_lookback_days(config.get('lookback_days_by_stream')))
    LOGGER.info('member_pivots_by_account: %s, daily_analytics_by_account: %s, creatives_by_account: %s, '
                'max_concurrency: %s', member_pivots_by_account, daily_analytics_by_account, creatives_by_account,
                max_concurrency)
    # end_date: the analytics windows (and the inactive-campaign check) stop there, not today.
    LOGGER.info('analytics end_date: %s', set_end_date(config.get('end_date')) or 'today')

    # Get ALL selected streams from catalog
    selected_streams = []
    for stream in catalog.get_selected_streams(state):
        selected_streams.append(stream.stream)
    LOGGER.info('selected_streams: %s', selected_streams)

    if not selected_streams:
        return

    # posts reads the posts the creatives point at: the creatives are listed (and, when not
    # selected themselves, not written), and posts runs once every account's creatives are in.
    streams_module.POST_REFERENCES = None
    streams_module.LIST_ONLY_STREAMS.clear()
    if 'posts' in selected_streams:
        since = (config.get('stream_since') or {}).get('posts')
        streams_module.POST_REFERENCES = posts.References(since=since)
        if 'creatives' not in selected_streams:
            streams_module.LIST_ONLY_STREAMS.add('creatives')
            selected_streams.append('creatives')
        LOGGER.info('posts: the posts of creatives %s', 'changed since {}'.format(since) if since else '(all)')

    # last_stream = Previous currently synced stream, if the load was interrupted
    last_stream = singer.get_currently_syncing(state)
    LOGGER.info('last/currently syncing stream: %s', last_stream)

    # Get the list of streams(to sync stream itself or its child stream) for which
    # sync method needs to be called
    stream_to_sync = get_streams_to_sync(selected_streams)
    if 'posts' in stream_to_sync:
        stream_to_sync = [name for name in stream_to_sync if name != 'posts'] + ['posts']

    # A stream whose request LinkedIn rejects is skipped and the others carry on; the tap
    # exits non-zero once they are done (StreamSyncErrors).
    failed_streams = {}

    # Every stream that works per account gets the same list (the lead streams have no
    # account_filter, so the block below does not set it for them).
    account_list = config['accounts'].replace(" ", "").split(",") if config.get('accounts') else []

    # Loop through all `stream_to_sync` streams
    for stream_name in stream_to_sync:
        stream_obj = STREAMS[stream_name]()

        # Add appropriate account_filter query parameters based on account_filter type
        account_filter = stream_obj.account_filter

        if config.get("accounts") and account_filter is not None:
            account_list = config['accounts'].replace(" ", "").split(",")
            if len(account_list) > 0:
                params = stream_obj.params
                if account_filter == 'search_id_values_param':
                    # Convert account IDs to URN format
                    urn_list = ["urn%3Ali%3AsponsoredAccount%3A{}".format(account_id) for account_id in account_list]
                    # Create the query parameter string
                    param_value = "(id:(values:List({})))".format(','.join(urn_list))
                    params['search'] = param_value
                elif account_filter == 'accounts_param':
                    for idx, account in enumerate(account_list):
                        params['accounts[{}]'.format(idx)] = \
                            'urn:li:sponsoredAccount:{}'.format(account)
                # Update params of specific stream
                stream_obj.params = params

        LOGGER.info('START Syncing: %s', stream_name)
        update_currently_syncing(state, stream_name)

        # Write schema for parent streams
        if stream_name in selected_streams:
            stream_obj.write_schema(catalog)

        # lead_sync_scope_granted: false (the token is known to lack the Lead Sync scope)
        # skips lead_form_responses without asking LinkedIn.
        lead_kwargs = {'lead_scope_granted': leads.scope_granted(config)} if stream_name == 'lead_form_responses' else {}
        try:
            total_records, max_bookmark_value = stream_obj.sync_endpoint(
                client=client, catalog=catalog,
                state=state, page_size=page_size,
                start_date=start_date,
                selected_streams=selected_streams,
                date_window_size=date_window_size,
                account_list=account_list,
                skip_inactive_campaigns=not config.get('sync_inactive_campaigns', False),
                member_pivots_by_account=member_pivots_by_account,
                max_concurrency=max_concurrency,
                failed_streams=failed_streams,
                daily_analytics_by_account=daily_analytics_by_account,
                creatives_by_account=creatives_by_account,
                **lead_kwargs)
        except STREAM_ERRORS as error:
            record_stream_failure(failed_streams, stream_name, error)
            # Its selected children were not synced either.
            for child_stream_name in stream_obj.children:
                if child_stream_name in selected_streams:
                    record_stream_failure(failed_streams, child_stream_name,
                                          'not synced: its parent stream {} failed'.format(stream_name))
            update_currently_syncing(state, None)
            continue

        # Write parent stream's bookmarks
        if stream_obj.replication_keys and stream_name in selected_streams:
            write_bookmark(state, max_bookmark_value, stream_name)

        update_currently_syncing(state, None)
        LOGGER.info('Synced: %s, total_records: %s', stream_name, total_records)
        LOGGER.info('FINISHED Syncing: %s', stream_name)

    if failed_streams:
        raise StreamSyncErrors(failed_streams)
