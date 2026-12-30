"""Daily record of campaign and ad set settings, because Meta keeps only the current ones.

Built from the rows that the campaigns and ad sets resources read anyway, so it costs no
extra request.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import Any

import dlt
import pendulum
from dlt.common.typing import DictStrAny, TDataItem

# Read on top of the shared defaults, for the travel dataset only.
CAMPAIGN_SETTING_FIELDS = ("bid_strategy",)
AD_SET_SETTING_FIELDS = ("bid_constraints", "learning_stage_info")

_SETTINGS = (
    "account_id",
    "managing_system",
    "name",
    "status",
    "effective_status",
    "bid_strategy",
    "updated_time",
)
_AD_SET_SETTINGS = _SETTINGS + (
    "campaign_id",
    "optimization_goal",
    "billing_event",
    "minimum_roas",
    "learning_status",
    "start_time",
    "end_time",
)
_CAMPAIGN_AMOUNTS = ("daily_budget", "lifetime_budget")
_AD_SET_AMOUNTS = (*_CAMPAIGN_AMOUNTS, "bid_amount")


def _table(name: str, id_column: str, doubles: tuple[str, ...]) -> Any:
    return dlt.mark.make_hints(
        table_name=name,
        write_disposition="merge",
        primary_key=["date", id_column],
        columns={
            "date": {"data_type": "date"},
            "snapshot_at": {"data_type": "timestamp"},
            "updated_time": {"data_type": "timestamp"},
            **{column: {"data_type": "double"} for column in doubles},
        },
        # The two settings every merge table here needs (see CLAUDE.md, "Data Loading Patterns").
        additional_table_hints={
            "x-clickhouse-settings": {
                "enable_vertical_merge_algorithm": 0,
                "non_replicated_deduplication_window": 1000,
            }
        },
    )


def _with_source(amounts: tuple[str, ...]) -> tuple[str, ...]:
    return (*amounts, *(f"{amount}_source" for amount in amounts))


_CAMPAIGN_TABLE = _table("campaign_settings_daily", "campaign_id", _with_source(_CAMPAIGN_AMOUNTS))
_AD_SET_TABLE = _table(
    "ad_set_settings_daily", "ad_set_id", ("minimum_roas", *_with_source(_AD_SET_AMOUNTS))
)


def _amounts(row: DictStrAny, columns: Iterable[str]) -> DictStrAny:
    """Meta's cents as whole AED, and as the account's own currency under ``_source``.

    A GBP budget in AED moves with the exchange rate, so only ``_source`` shows real edits.
    """
    amounts = {}
    for column in columns:
        aed = row.get(column)
        source = row.get(f"{column}_source", aed)
        # Meta sends "0" for a budget that is not set.
        amounts[column] = int(aed) / 100 if aed and int(aed) else None
        amounts[f"{column}_source"] = int(source) / 100 if source and int(source) else None
    return amounts


def _simplify(row: DictStrAny) -> DictStrAny:
    """Two nested ad set settings as plain columns, in the current table too."""
    floor = (row.pop("bid_constraints", None) or {}).get("roas_average_floor")
    row["minimum_roas"] = floor / 10_000 if floor else None
    row["learning_status"] = (row.pop("learning_stage_info", None) or {}).get("status")
    return row


def _with_history(rows, table, settings, id_column, amounts) -> Iterator[TDataItem]:
    now = pendulum.now("UTC")
    for row in rows:
        yield row
        yield dlt.mark.with_hints(
            {
                "date": now.date(),
                "snapshot_at": now,
                id_column: row["id"],
                **{setting: row.get(setting) for setting in settings},
                "source_currency": row.get("source_currency"),
                **_amounts(row, amounts),
            },
            table,
            create_table_variant=True,
        )


def with_campaign_history(rows: Iterable[DictStrAny]) -> Iterator[TDataItem]:
    settings = (*_SETTINGS, "objective")
    return _with_history(rows, _CAMPAIGN_TABLE, settings, "campaign_id", _CAMPAIGN_AMOUNTS)


def with_ad_set_history(rows: Iterable[DictStrAny]) -> Iterator[TDataItem]:
    return _with_history(
        map(_simplify, rows), _AD_SET_TABLE, _AD_SET_SETTINGS, "ad_set_id", _AD_SET_AMOUNTS
    )
