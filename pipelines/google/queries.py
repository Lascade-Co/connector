from google.ads.googleads.client import GoogleAdsClient

AD_METRICS_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       ad_group.id,
                       ad_group.name,
                       ad_group_ad.ad.id,
                       ad_group_ad.ad.name,
                       ad_group_ad.ad.type,
                       ad_group_ad.status,
                       ad_group_ad.primary_status,
                       ad_group_ad.primary_status_reasons,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.ctr,
                       metrics.average_cpc,
                       metrics.average_cpm,
                       metrics.conversions_by_conversion_date,
                       metrics.conversions_value_by_conversion_date,
                       metrics.conversions,
                       metrics.conversions_value,
                       metrics.cost_per_conversion,
                       metrics.all_conversions,
                       metrics.all_conversions_value,
                       metrics.video_trueview_views
                   FROM ad_group_ad
                   WHERE segments.date BETWEEN '{start}' AND '{end}' \
                   """

CAMPAIGN_METRICS_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       customer.currency_code,
                       customer.time_zone,
                       campaign.id,
                       campaign.name,
                       campaign.advertising_channel_type,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.conversions,
                       metrics.conversions_value,
                       metrics.conversions_by_conversion_date,
                       metrics.conversions_value_by_conversion_date
                   FROM campaign
                   WHERE segments.date BETWEEN '{start}' AND '{end}' \
                   """

CAMPAIGN_QUERY = """
                   SELECT
                       campaign.id,
                       campaign.name,
                       campaign.bidding_strategy_type,
                       campaign.target_roas.target_roas,
                       campaign.maximize_conversion_value.target_roas,
                       campaign_budget.amount_micros,
                       customer.id
                   FROM campaign
                   """

CONVERSION_ACTION_QUERY = """
                   SELECT
                       segments.date,
                       segments.conversion_action_name,
                       segments.conversion_action,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       ad_group.id,
                       ad_group.name,
                       ad_group_ad.ad.id,
                       ad_group_ad.ad.name,
                       metrics.conversions,
                       metrics.conversions_value,
                       metrics.all_conversions,
                       metrics.all_conversions_value
                   FROM ad_group_ad
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   AND segments.conversion_action_name != 'All conversions' \
                   """

CUSTOMER_CLIENT_QUERY = """
                   SELECT
                       customer_client.id,
                       customer_client.descriptive_name,
                       customer_client.currency_code,
                       customer_client.time_zone,
                       customer_client.manager,
                       customer_client.status,
                       customer_client.level
                   FROM customer_client
                   """


# change_event needs both time bounds and a LIMIT of at most 10,000 rows, and refuses a
# start more than 30 days back. Its times are in the account's own time zone.
CHANGE_EVENT_LIMIT = 10_000

CHANGE_EVENT_QUERY = """
                   SELECT
                       customer.id,
                       customer.descriptive_name,
                       change_event.resource_name,
                       change_event.change_date_time,
                       change_event.change_resource_type,
                       change_event.change_resource_name,
                       change_event.resource_change_operation,
                       change_event.client_type,
                       change_event.user_email,
                       change_event.changed_fields,
                       change_event.old_resource,
                       change_event.new_resource,
                       change_event.campaign,
                       change_event.ad_group,
                       campaign.name,
                       ad_group.name
                   FROM change_event
                   WHERE change_event.change_date_time >= '{start}'
                   AND change_event.change_date_time <= '{end}'
                   ORDER BY change_event.change_date_time
                   LIMIT {limit}
                   """

CUSTOMER_TIME_ZONE_QUERY = "SELECT customer.id, customer.time_zone FROM customer"

# A campaign carries its targets and bid limits itself, or takes them from a shared
# (portfolio) strategy. Google leaves accessible_bidding_strategy without bid limits,
# but it is the only view of a strategy that a manager account owns.
CAMPAIGN_SETTINGS_QUERY = """
                   SELECT
                       customer.id,
                       customer.descriptive_name,
                       customer.currency_code,
                       campaign.id,
                       campaign.name,
                       campaign.advertising_channel_type,
                       campaign.status,
                       campaign.serving_status,
                       campaign.primary_status,
                       campaign.primary_status_reasons,
                       campaign.start_date_time,
                       campaign.end_date_time,
                       campaign.bidding_strategy_type,
                       campaign.bidding_strategy_system_status,
                       campaign.target_roas.target_roas,
                       campaign.target_roas.cpc_bid_ceiling_micros,
                       campaign.target_roas.cpc_bid_floor_micros,
                       campaign.maximize_conversion_value.target_roas,
                       campaign.target_cpa.target_cpa_micros,
                       campaign.target_cpa.cpc_bid_ceiling_micros,
                       campaign.target_cpa.cpc_bid_floor_micros,
                       campaign.maximize_conversions.target_cpa_micros,
                       campaign.target_spend.cpc_bid_ceiling_micros,
                       campaign.target_impression_share.cpc_bid_ceiling_micros,
                       campaign.percent_cpc.cpc_bid_ceiling_micros,
                       bidding_strategy.id,
                       bidding_strategy.name,
                       bidding_strategy.target_roas.target_roas,
                       bidding_strategy.target_roas.cpc_bid_ceiling_micros,
                       bidding_strategy.target_roas.cpc_bid_floor_micros,
                       bidding_strategy.maximize_conversion_value.target_roas,
                       bidding_strategy.maximize_conversion_value.cpc_bid_ceiling_micros,
                       bidding_strategy.maximize_conversion_value.cpc_bid_floor_micros,
                       bidding_strategy.target_cpa.target_cpa_micros,
                       bidding_strategy.target_cpa.cpc_bid_ceiling_micros,
                       bidding_strategy.target_cpa.cpc_bid_floor_micros,
                       bidding_strategy.maximize_conversions.target_cpa_micros,
                       bidding_strategy.maximize_conversions.cpc_bid_ceiling_micros,
                       bidding_strategy.maximize_conversions.cpc_bid_floor_micros,
                       bidding_strategy.target_spend.cpc_bid_ceiling_micros,
                       bidding_strategy.target_impression_share.cpc_bid_ceiling_micros,
                       accessible_bidding_strategy.id,
                       accessible_bidding_strategy.name,
                       accessible_bidding_strategy.target_roas.target_roas,
                       accessible_bidding_strategy.maximize_conversion_value.target_roas,
                       accessible_bidding_strategy.target_cpa.target_cpa_micros,
                       accessible_bidding_strategy.maximize_conversions.target_cpa_micros,
                       campaign_budget.id,
                       campaign_budget.name,
                       campaign_budget.period,
                       campaign_budget.amount_micros,
                       campaign_budget.total_amount_micros,
                       campaign_budget.explicitly_shared,
                       campaign_budget.delivery_method
                   FROM campaign
                   WHERE campaign.status != 'REMOVED'
                   """

BIDDING_STRATEGY_QUERY = """
                   SELECT
                       customer.id,
                       customer.descriptive_name,
                       bidding_strategy.id,
                       bidding_strategy.name,
                       bidding_strategy.type,
                       bidding_strategy.status,
                       bidding_strategy.effective_currency_code,
                       bidding_strategy.non_removed_campaign_count,
                       bidding_strategy.target_roas.target_roas,
                       bidding_strategy.target_roas.cpc_bid_ceiling_micros,
                       bidding_strategy.target_roas.cpc_bid_floor_micros,
                       bidding_strategy.maximize_conversion_value.target_roas,
                       bidding_strategy.maximize_conversion_value.cpc_bid_ceiling_micros,
                       bidding_strategy.maximize_conversion_value.cpc_bid_floor_micros,
                       bidding_strategy.target_cpa.target_cpa_micros,
                       bidding_strategy.target_cpa.cpc_bid_ceiling_micros,
                       bidding_strategy.target_cpa.cpc_bid_floor_micros,
                       bidding_strategy.maximize_conversions.target_cpa_micros,
                       bidding_strategy.maximize_conversions.cpc_bid_ceiling_micros,
                       bidding_strategy.maximize_conversions.cpc_bid_floor_micros,
                       bidding_strategy.target_spend.cpc_bid_ceiling_micros,
                       bidding_strategy.target_impression_share.cpc_bid_ceiling_micros
                   FROM bidding_strategy
                   """


# Google sends a share below 10% as 0.0999 and one above 90% as 0.9001, and leaves out a
# share it does not have. The average target is the one in force that day, so this also
# reaches back further than any settings snapshot.
IMPRESSION_SHARE_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       campaign.advertising_channel_type,
                       metrics.search_impression_share,
                       metrics.search_budget_lost_impression_share,
                       metrics.search_rank_lost_impression_share,
                       metrics.search_top_impression_share,
                       metrics.search_budget_lost_top_impression_share,
                       metrics.search_rank_lost_top_impression_share,
                       metrics.search_absolute_top_impression_share,
                       metrics.search_budget_lost_absolute_top_impression_share,
                       metrics.search_rank_lost_absolute_top_impression_share,
                       metrics.search_exact_match_impression_share,
                       metrics.search_click_share,
                       metrics.content_impression_share,
                       metrics.content_budget_lost_impression_share,
                       metrics.content_rank_lost_impression_share,
                       metrics.top_impression_percentage,
                       metrics.absolute_top_impression_percentage,
                       metrics.average_target_roas,
                       metrics.average_target_cpa_micros
                   FROM campaign
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   """

# Where people were, not the places they searched for (that is geographic_view).
COUNTRY_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       campaign.advertising_channel_type,
                       user_location_view.country_criterion_id,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.conversions,
                       metrics.conversions_value
                   FROM user_location_view
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   """

COUNTRY_NAME_QUERY = """
                   SELECT
                       geo_target_constant.id,
                       geo_target_constant.country_code,
                       geo_target_constant.name
                   FROM geo_target_constant
                   WHERE geo_target_constant.target_type = 'Country'
                   """

DEVICE_QUERY = """
                   SELECT
                       segments.date,
                       segments.device,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       campaign.advertising_channel_type,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.conversions,
                       metrics.conversions_value
                   FROM campaign
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   """

KEYWORD_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       ad_group.id,
                       ad_group.name,
                       ad_group_criterion.criterion_id,
                       ad_group_criterion.keyword.text,
                       ad_group_criterion.keyword.match_type,
                       ad_group_criterion.status,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.conversions,
                       metrics.conversions_value,
                       metrics.search_impression_share,
                       metrics.search_rank_lost_impression_share,
                       metrics.historical_quality_score,
                       metrics.historical_search_predicted_ctr,
                       metrics.historical_creative_quality_score,
                       metrics.historical_landing_page_quality_score
                   FROM keyword_view
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   """

# Only terms that were clicked: a term costs nothing until then, and the others are nine
# rows in ten.
SEARCH_TERM_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       ad_group.id,
                       ad_group.name,
                       search_term_view.search_term,
                       search_term_view.status,
                       segments.keyword.ad_group_criterion,
                       segments.keyword.info.text,
                       segments.keyword.info.match_type,
                       segments.search_term_match_type,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.conversions,
                       metrics.conversions_value
                   FROM search_term_view
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   AND metrics.clicks > 0
                   """

# Performance Max has no ad groups or keywords, so its terms come from another view.
PMAX_SEARCH_TERM_QUERY = """
                   SELECT
                       segments.date,
                       customer.id,
                       customer.descriptive_name,
                       campaign.id,
                       campaign.name,
                       campaign_search_term_view.search_term,
                       segments.search_term_targeting_status,
                       segments.search_term_match_type,
                       metrics.cost_micros,
                       metrics.impressions,
                       metrics.clicks,
                       metrics.conversions,
                       metrics.conversions_value
                   FROM campaign_search_term_view
                   WHERE segments.date BETWEEN '{start}' AND '{end}'
                   AND campaign.advertising_channel_type = 'PERFORMANCE_MAX'
                   AND metrics.clicks > 0
                   """


def run_query(
        client: GoogleAdsClient,
        customer_id: str,
        query: str,
):
    ga_service = client.get_service("GoogleAdsService")
    stream = ga_service.search_stream(customer_id=customer_id, query=query)
    for batch in stream:
        for row in batch.results:
            yield row
