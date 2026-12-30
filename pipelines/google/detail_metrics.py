"""Google Ads results cut finer than campaign and day: share, country, device, keyword, term."""

from typing import Any, Iterator

import dlt
from dlt.common.typing import TDataItem
from dlt.destinations.adapters import clickhouse_adapter
from google.ads.googleads.client import GoogleAdsClient

from pipelines.google.date_range import reporting_dates
from pipelines.google.isolation import MERGE_TABLE_SETTINGS, load_per_account
from pipelines.google.queries import (
    COUNTRY_NAME_QUERY,
    COUNTRY_QUERY,
    DEVICE_QUERY,
    IMPRESSION_SHARE_QUERY,
    KEYWORD_QUERY,
    PMAX_SEARCH_TERM_QUERY,
    SEARCH_TERM_QUERY,
    run_query,
)
from pipelines.google.sources import ROLLING_DAYS

# Every run replaces whole days of an account. Google drops search terms and countries from
# a day it has already reported, and a merge on a row key would leave those behind.
WHOLE_DAYS = {"write_disposition": "merge", "merge_key": ["account_id", "date"]}

RESULT_COLUMNS = {
    "date": {"data_type": "date"},
    "campaign_id": {"data_type": "bigint", "nullable": False},  # part of the sorting key
    "cost_micros": {"data_type": "bigint"},
    "impressions": {"data_type": "bigint"},
    "clicks": {"data_type": "bigint"},
    "conversions_by_click_date": {"data_type": "double"},
    "conversions_value_by_click_date": {"data_type": "double"},
}

SHARES = (
    "search_impression_share",
    "search_budget_lost_impression_share",
    "search_rank_lost_impression_share",
    "search_top_impression_share",
    "search_budget_lost_top_impression_share",
    "search_rank_lost_top_impression_share",
    "search_absolute_top_impression_share",
    "search_budget_lost_absolute_top_impression_share",
    "search_rank_lost_absolute_top_impression_share",
    "search_exact_match_impression_share",
    "search_click_share",
    "content_impression_share",
    "content_budget_lost_impression_share",
    "content_rank_lost_impression_share",
    "top_impression_percentage",
    "absolute_top_impression_percentage",
)


def _identity(r: Any, group_name: str) -> dict:
    return {
        "date": r.segments.date,
        "account_id": r.customer.id,
        "account_name": r.customer.descriptive_name,
        "managing_system": group_name,
        "campaign_id": r.campaign.id,
        "campaign_name": r.campaign.name,
    }


def _results(m: Any) -> dict:
    """The names google_ads_campaign_metrics uses, so that SQL can switch tables."""
    return {
        "cost_micros": m.cost_micros,
        "impressions": m.impressions,
        "clicks": m.clicks,
        "conversions_by_click_date": m.conversions,
        "conversions_value_by_click_date": m.conversions_value,
    }


def _sent(message: Any, field: str) -> Any:
    """None where Google sent nothing, which proto-plus would read as 0."""
    return getattr(message, field) if field in message else None


def _enum(value: Any) -> str | None:
    return None if value.name in ("UNSPECIFIED", "UNKNOWN") else value.name


def _query(client, customer_id, query, days_back, start_date, end_date) -> Iterator[Any]:
    start, end = reporting_dates(days_back, start_date=start_date, end_date=end_date)
    return run_query(client, customer_id, query.format(start=start, end=end))


@dlt.resource(
    name="google_ads_campaign_impression_share",  # final table name
    **WHOLE_DAYS,
    columns={
        "date": {"data_type": "date"},
        "campaign_id": {"data_type": "bigint", "nullable": False},
        **{share: {"data_type": "double"} for share in SHARES},
        "average_target_roas": {"data_type": "double"},
        "average_target_cpa": {"data_type": "double"},
    },
)
def impression_share(
        client: GoogleAdsClient, customer_id: str, group_name: str, days_back: int = ROLLING_DAYS,
        *, start_date: str = None, end_date: str = None,
) -> Iterator[TDataItem]:
    """How often a campaign showed out of how often it could, and why not more often."""
    for r in _query(client, customer_id, IMPRESSION_SHARE_QUERY, days_back, start_date, end_date):
        yield {
            **_identity(r, group_name),
            "advertising_channel_type": r.campaign.advertising_channel_type.name,
            **{share: _sent(r.metrics, share) for share in SHARES},
            # 0 is Google's way of saying that the campaign had no such target.
            "average_target_roas": r.metrics.average_target_roas or None,
            "average_target_cpa": (r.metrics.average_target_cpa_micros / 1_000_000) or None,
        }


@dlt.resource(
    name="google_ads_campaign_country_metrics",  # final table name
    **WHOLE_DAYS,
    columns={**RESULT_COLUMNS, "country_code": {"data_type": "text"}, "country_name": {"data_type": "text"}},
)
def country_metrics(
        client: GoogleAdsClient, customer_id: str, group_name: str, days_back: int = ROLLING_DAYS,
        *, start_date: str = None, end_date: str = None,
) -> Iterator[TDataItem]:
    """Campaign results by the country people were in. Adds up to the campaign's own cost."""
    countries = {
        r.geo_target_constant.id: (r.geo_target_constant.country_code, r.geo_target_constant.name)
        for r in run_query(client, customer_id, COUNTRY_NAME_QUERY)
    }
    # Google splits each country by whether the campaign targeted it, which nobody needs here.
    totals = {}
    for r in _query(client, customer_id, COUNTRY_QUERY, days_back, start_date, end_date):
        country_id = r.user_location_view.country_criterion_id
        row = totals.setdefault((r.segments.date, r.campaign.id, country_id), {
            **_identity(r, group_name),
            "advertising_channel_type": r.campaign.advertising_channel_type.name,
            "country_id": country_id,
            "country_code": countries.get(country_id, (None, None))[0],
            "country_name": countries.get(country_id, (None, None))[1],
            **dict.fromkeys(_results(r.metrics), 0),
        })
        for name, value in _results(r.metrics).items():
            row[name] += value
    yield from totals.values()


@dlt.resource(
    name="google_ads_campaign_device_metrics",  # final table name
    **WHOLE_DAYS,
    columns=RESULT_COLUMNS,
)
def device_metrics(
        client: GoogleAdsClient, customer_id: str, group_name: str, days_back: int = ROLLING_DAYS,
        *, start_date: str = None, end_date: str = None,
) -> Iterator[TDataItem]:
    """Campaign results by device. Adds up to the campaign's own cost."""
    for r in _query(client, customer_id, DEVICE_QUERY, days_back, start_date, end_date):
        yield {
            **_identity(r, group_name),
            "advertising_channel_type": r.campaign.advertising_channel_type.name,
            "device": r.segments.device.name,
            **_results(r.metrics),
        }


@dlt.resource(
    name="google_ads_keyword_metrics",  # final table name
    **WHOLE_DAYS,
    columns={
        **RESULT_COLUMNS,
        "search_impression_share": {"data_type": "double"},
        "search_rank_lost_impression_share": {"data_type": "double"},
        "quality_score": {"data_type": "bigint"},
        "expected_click_rate": {"data_type": "text"},
        "ad_relevance": {"data_type": "text"},
        "landing_page_experience": {"data_type": "text"},
    },
)
def keyword_metrics(
        client: GoogleAdsClient, customer_id: str, group_name: str, days_back: int = ROLLING_DAYS,
        *, start_date: str = None, end_date: str = None,
) -> Iterator[TDataItem]:
    """Keyword results with the quality score each keyword had on that day."""
    for r in _query(client, customer_id, KEYWORD_QUERY, days_back, start_date, end_date):
        criterion, m = r.ad_group_criterion, r.metrics
        yield {
            **_identity(r, group_name),
            "ad_group_id": r.ad_group.id,
            "ad_group_name": r.ad_group.name,
            "keyword_id": criterion.criterion_id,
            "keyword": criterion.keyword.text,
            "match_type": criterion.keyword.match_type.name,
            "keyword_status": criterion.status.name,
            **_results(m),
            "search_impression_share": _sent(m, "search_impression_share"),
            "search_rank_lost_impression_share": _sent(m, "search_rank_lost_impression_share"),
            "quality_score": _sent(m, "historical_quality_score"),
            "expected_click_rate": _enum(m.historical_search_predicted_ctr),
            "ad_relevance": _enum(m.historical_creative_quality_score),
            "landing_page_experience": _enum(m.historical_landing_page_quality_score),
        }


@dlt.resource(
    name="google_ads_search_term_metrics",  # final table name
    **WHOLE_DAYS,
    columns={
        **RESULT_COLUMNS,
        "ad_group_id": {"data_type": "bigint"},
        "ad_group_name": {"data_type": "text"},
        "keyword_id": {"data_type": "bigint"},
        "keyword": {"data_type": "text"},
        "keyword_match_type": {"data_type": "text"},
        "term_match_type": {"data_type": "text"},
        "term_status": {"data_type": "text"},
    },
)
def search_term_metrics(
        client: GoogleAdsClient, customer_id: str, group_name: str, days_back: int = ROLLING_DAYS,
        *, start_date: str = None, end_date: str = None,
) -> Iterator[TDataItem]:
    """What people typed before they clicked, with the keyword that matched it.

    term_status says whether the term is already a keyword (ADDED) or blocked (EXCLUDED).
    """
    for r in _query(client, customer_id, SEARCH_TERM_QUERY, days_back, start_date, end_date):
        keyword = r.segments.keyword
        yield {
            **_identity(r, group_name),
            "ad_group_id": r.ad_group.id,
            "ad_group_name": r.ad_group.name,
            "search_term": r.search_term_view.search_term,
            "term_status": _enum(r.search_term_view.status),
            "term_match_type": _enum(r.segments.search_term_match_type),
            # 'customers/1/adGroupCriteria/2~3' -> 3; dynamic search ads have no keyword
            "keyword_id": int(keyword.ad_group_criterion.rsplit("~", 1)[-1]) if keyword.ad_group_criterion else None,
            "keyword": keyword.info.text or None,
            "keyword_match_type": _enum(keyword.info.match_type),
            **_results(r.metrics),
        }
    for r in _query(client, customer_id, PMAX_SEARCH_TERM_QUERY, days_back, start_date, end_date):
        yield {
            **_identity(r, group_name),
            "ad_group_id": None,
            "ad_group_name": None,
            "search_term": r.campaign_search_term_view.search_term,
            "term_status": _enum(r.segments.search_term_targeting_status),
            "term_match_type": _enum(r.segments.search_term_match_type),
            "keyword_id": None,
            "keyword": None,
            "keyword_match_type": None,
            **_results(r.metrics),
        }


# No primary key, because no set of Google's columns is promised to be unique here, and dlt
# would drop rows that share one. Without it ClickHouse gets no index, so months are partitions.
detail_sources = [
    clickhouse_adapter(
        source,
        sort=["account_id", "date", "campaign_id"],
        partition="toYYYYMM(date)",
        settings=MERGE_TABLE_SETTINGS,
    )
    for source in (impression_share, country_metrics, device_metrics, keyword_metrics, search_term_metrics)
]


def run_detail_metrics(
        pipe: dlt.Pipeline, client: GoogleAdsClient, accounts: list[str], group_name: str, days_back: int,
) -> None:
    load_per_account(pipe, accounts, lambda customer_id: [
        source(client=client, customer_id=customer_id, group_name=group_name, days_back=days_back)
        for source in detail_sources
    ], "detail metrics")
