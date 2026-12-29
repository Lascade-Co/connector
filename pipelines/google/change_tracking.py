"""Google Ads change history and daily settings snapshots.

Google keeps change history for 30 days and past settings not at all, so whatever a
run misses for longer than that is gone. Each account therefore loads on its own, after
the spend load, and a failure ends the run red instead of only logging.
"""

import datetime
import json
import logging
from typing import Any, Iterator
from zoneinfo import ZoneInfo

import dlt
from dlt.common.typing import TDataItem
from dlt.destinations.adapters import clickhouse_adapter
from google.ads.googleads.client import GoogleAdsClient
from google.protobuf.json_format import MessageToDict

from pipelines.google.queries import (
    BIDDING_STRATEGY_QUERY,
    CAMPAIGN_SETTINGS_QUERY,
    CHANGE_EVENT_LIMIT,
    CHANGE_EVENT_QUERY,
    CUSTOMER_TIME_ZONE_QUERY,
    run_query,
)

CHANGE_HISTORY_DAYS = 30
# Google measures the 30 days against its own clock at the moment of the query.
CHANGE_HISTORY_MARGIN = datetime.timedelta(hours=1)

# The two settings every merge table here needs (see CLAUDE.md, "Data Loading
# Patterns"), applied when dlt creates the table instead of by a later ALTER.
MERGE_TABLE_SETTINGS = {
    "enable_vertical_merge_algorithm": 0,
    "non_replicated_deduplication_window": 1000,
}

# Where each bidding strategy keeps its target and bid limits. A message sets one
# strategy at most, so the first field that is set is the one in force.
TARGET_ROAS_FIELDS = ("target_roas.target_roas", "maximize_conversion_value.target_roas")
TARGET_CPA_FIELDS = ("target_cpa.target_cpa_micros", "maximize_conversions.target_cpa_micros")
MAX_CPC_FIELDS = (
    "target_roas.cpc_bid_ceiling_micros",
    "maximize_conversion_value.cpc_bid_ceiling_micros",
    "target_cpa.cpc_bid_ceiling_micros",
    "maximize_conversions.cpc_bid_ceiling_micros",
    "target_spend.cpc_bid_ceiling_micros",
    "target_impression_share.cpc_bid_ceiling_micros",
    "percent_cpc.cpc_bid_ceiling_micros",
)
MIN_CPC_FIELDS = (
    "target_roas.cpc_bid_floor_micros",
    "maximize_conversion_value.cpc_bid_floor_micros",
    "target_cpa.cpc_bid_floor_micros",
    "maximize_conversions.cpc_bid_floor_micros",
)

BID_COLUMNS = {
    "target_roas": {"data_type": "double"},
    "target_cpa": {"data_type": "double"},
    "max_cpc_bid": {"data_type": "double"},
    "min_cpc_bid": {"data_type": "double"},
}


def _get(message: Any, path: str) -> Any:
    """Read a field, or None where Google did not send it.

    proto-plus reads an unset number as 0, which would store "no limit" as a limit of 0.
    """
    for name in path.split("."):
        # Not every strategy field exists on every message that can hold one.
        if name not in type(message).meta.fields or name not in message:
            return None
        message = getattr(message, name)
    return message


def _first_set(messages: tuple, paths: tuple[str, ...]) -> Any:
    """The first nonzero value. Google spells "no target" as absent or as 0."""
    for message in messages:
        for path in paths:
            value = _get(message, path)
            if value:
                return value
    return None


def _units(micros: int | None) -> float | None:
    return None if micros is None else micros / 1_000_000


def _bids(*messages: Any) -> dict[str, float | None]:
    return {
        "target_roas": _first_set(messages, TARGET_ROAS_FIELDS),
        "target_cpa": _units(_first_set(messages, TARGET_CPA_FIELDS)),
        "max_cpc_bid": _units(_first_set(messages, MAX_CPC_FIELDS)),
        "min_cpc_bid": _units(_first_set(messages, MIN_CPC_FIELDS)),
    }


def _resource_id(resource_name: str) -> int | None:
    """'customers/1/campaigns/2' -> 2; None for a change outside any campaign."""
    return int(resource_name.rsplit("/", 1)[-1]) if resource_name else None


def _changed_values(resource: Any) -> str:
    """The changed fields as JSON. Fields set to 0 or false stay in."""
    return json.dumps(
        MessageToDict(type(resource).pb(resource), preserving_proto_field_name=True),
        sort_keys=True,
        ensure_ascii=False,
    )


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def account_time_zone(client: GoogleAdsClient, customer_id: str) -> ZoneInfo:
    row = next(iter(run_query(client, customer_id, CUSTOMER_TIME_ZONE_QUERY)))
    return ZoneInfo(row.customer.time_zone)


def _change_rows(
        client: GoogleAdsClient,
        customer_id: str,
        start: datetime.datetime,
        end: datetime.datetime,
) -> Iterator[Any]:
    """Every change between two local times, split in halves wherever Google's limit cuts.

    The halves share their boundary second, since changes carry fractions of a second. A
    change on it can come back twice, and the merge key drops the second copy.
    """
    rows = list(run_query(client, customer_id, CHANGE_EVENT_QUERY.format(
        start=start.strftime("%Y-%m-%d %H:%M:%S"),
        end=end.strftime("%Y-%m-%d %H:%M:%S"),
        limit=CHANGE_EVENT_LIMIT,
    )))
    if len(rows) < CHANGE_EVENT_LIMIT:
        yield from rows
        return
    middle = (start + (end - start) / 2).replace(microsecond=0)
    if middle <= start:
        raise RuntimeError(
            f"Account {customer_id} has over {CHANGE_EVENT_LIMIT} changes within a second of {start}"
        )
    yield from _change_rows(client, customer_id, start, middle)
    yield from _change_rows(client, customer_id, middle, end)


@dlt.resource(
    name="google_ads_change_events",  # final table name
    primary_key=["account_id", "change_id"],
    write_disposition="merge",
    columns={
        "changed_at": {"data_type": "timestamp"},
        "change_date": {"data_type": "date"},
        "campaign_id": {"data_type": "bigint"},
        "campaign_name": {"data_type": "text"},
        "ad_group_id": {"data_type": "bigint"},
        "ad_group_name": {"data_type": "text"},
        "old_values": {"data_type": "text"},
        "new_values": {"data_type": "text"},
    },
)
def change_events(
        client: GoogleAdsClient,
        customer_id: str,
        group_name: str,
        time_zone: ZoneInfo,
) -> Iterator[TDataItem]:
    """
    Fetches who changed what, with the old and new values of each changed field.

    Reads the full 30 days every run, so a missed run repairs itself. Google does not
    report changes to shared bidding strategies here; bidding_strategies has those.
    """
    now = _now().astimezone(time_zone).replace(tzinfo=None)
    start = now - datetime.timedelta(days=CHANGE_HISTORY_DAYS) + CHANGE_HISTORY_MARGIN
    # A little ahead, so that a clock difference cannot cut off the newest changes.
    end = now + CHANGE_HISTORY_MARGIN

    for r in _change_rows(client, customer_id, start, end):
        e = r.change_event
        changed_at = datetime.datetime.fromisoformat(e.change_date_time).replace(tzinfo=time_zone)

        yield {
            "account_id": r.customer.id,
            "account_name": r.customer.descriptive_name,
            "managing_system": group_name,
            "change_id": e.resource_name.rsplit("/", 1)[-1],
            "changed_at": changed_at,
            "change_date": changed_at.date(),  # the account's own calendar day
            "resource_type": e.change_resource_type.name,
            "resource_name": e.change_resource_name,
            "operation": e.resource_change_operation.name,
            "client_type": e.client_type.name,
            "user_email": e.user_email,
            "changed_fields": ",".join(e.changed_fields.paths),
            "campaign_id": _resource_id(e.campaign),
            "campaign_name": r.campaign.name or None,
            "ad_group_id": _resource_id(e.ad_group),
            "ad_group_name": r.ad_group.name or None,
            "old_values": _changed_values(e.old_resource),
            "new_values": _changed_values(e.new_resource),
        }


@dlt.resource(
    name="google_ads_campaign_settings_daily",  # final table name
    primary_key=["account_id", "campaign_id", "date"],
    write_disposition="merge",
    columns={
        "date": {"data_type": "date"},
        "snapshot_at": {"data_type": "timestamp"},
        "start_date": {"data_type": "date"},
        "end_date": {"data_type": "date"},
        "bidding_strategy_id": {"data_type": "bigint"},
        "bidding_strategy_name": {"data_type": "text"},
        "daily_budget": {"data_type": "double"},
        "total_budget": {"data_type": "double"},
        "primary_status_reasons": {"data_type": "text"},
        **BID_COLUMNS,
    },
)
def campaign_settings(
        client: GoogleAdsClient,
        customer_id: str,
        group_name: str,
        time_zone: ZoneInfo,
) -> Iterator[TDataItem]:
    """
    Keeps one row per campaign per day with its budget, targets, bid limits and status.

    google_ads_campaigns has the same budget and target but is replaced every run. The
    values are those at snapshot_at; change_events has the changes within a day.
    """
    snapshot_at = _now()
    date = snapshot_at.astimezone(time_zone).date()

    for r in run_query(client, customer_id, CAMPAIGN_SETTINGS_QUERY):
        c, budget = r.campaign, r.campaign_budget
        shared = r.bidding_strategy if r.bidding_strategy.id else r.accessible_bidding_strategy

        yield {
            "date": date,
            "snapshot_at": snapshot_at,
            "account_id": r.customer.id,
            "account_name": r.customer.descriptive_name,
            "account_currency_code": r.customer.currency_code,
            "managing_system": group_name,
            "campaign_id": c.id,
            "campaign_name": c.name,
            "advertising_channel_type": c.advertising_channel_type.name,
            "status": c.status.name,
            "serving_status": c.serving_status.name,
            "primary_status": c.primary_status.name,
            "primary_status_reasons": ",".join(reason.name for reason in c.primary_status_reasons),
            "start_date": c.start_date_time[:10] or None,
            "end_date": c.end_date_time[:10] or None,
            "bidding_strategy_type": c.bidding_strategy_type.name,
            "bidding_strategy_status": c.bidding_strategy_system_status.name,
            # Set only when the campaign uses a shared strategy
            "bidding_strategy_id": shared.id or None,
            "bidding_strategy_name": shared.name or None,
            **_bids(c, r.bidding_strategy, r.accessible_bidding_strategy),
            "budget_id": budget.id,
            "budget_name": budget.name,
            "budget_period": budget.period.name,
            "budget_delivery_method": budget.delivery_method.name,
            "is_shared_budget": budget.explicitly_shared,
            "daily_budget": _units(_get(budget, "amount_micros")),
            "total_budget": _units(_get(budget, "total_amount_micros")),
        }


@dlt.resource(
    name="google_ads_bidding_strategies_daily",  # final table name
    primary_key=["account_id", "bidding_strategy_id", "date"],
    write_disposition="merge",
    columns={
        "date": {"data_type": "date"},
        "snapshot_at": {"data_type": "timestamp"},
        **BID_COLUMNS,
    },
)
def bidding_strategies(
        client: GoogleAdsClient,
        customer_id: str,
        group_name: str,
        time_zone: ZoneInfo,
) -> Iterator[TDataItem]:
    """
    Keeps one row per shared (portfolio) bidding strategy per day. Google's change
    history leaves these out, so this is the only record of their targets and limits.
    """
    snapshot_at = _now()
    date = snapshot_at.astimezone(time_zone).date()

    for r in run_query(client, customer_id, BIDDING_STRATEGY_QUERY):
        s = r.bidding_strategy

        yield {
            "date": date,
            "snapshot_at": snapshot_at,
            "account_id": r.customer.id,
            "account_name": r.customer.descriptive_name,
            "managing_system": group_name,
            "bidding_strategy_id": s.id,
            "bidding_strategy_name": s.name,
            "bidding_strategy_type": s.type_.name,
            "status": s.status.name,
            "currency_code": s.effective_currency_code,
            "campaign_count": s.non_removed_campaign_count,
            **_bids(s),
        }


change_tracking_sources = [
    clickhouse_adapter(source, settings=MERGE_TABLE_SETTINGS)
    for source in (change_events, campaign_settings, bidding_strategies)
]


def run_change_tracking(
        pipe: dlt.Pipeline,
        client: GoogleAdsClient,
        accounts: list[str],
        group_name: str,
) -> None:
    """Load every account, then fail the run if any of them could not be loaded."""
    failed = []
    for customer_id in accounts:
        try:
            time_zone = account_time_zone(client, customer_id)
            pipe.run([
                source(client=client, customer_id=customer_id, group_name=group_name, time_zone=time_zone)
                for source in change_tracking_sources
            ])
        except Exception:
            logging.exception(f"Google Ads change tracking failed for account {customer_id}")
            failed.append(customer_id)
    if failed:
        raise RuntimeError(
            f"Google Ads change tracking failed for {len(failed)} of {len(accounts)} accounts: "
            f"{', '.join(failed)}. Spend was loaded. Google keeps change history for "
            f"{CHANGE_HISTORY_DAYS} days, and the next good run fills it back in until then."
        )
