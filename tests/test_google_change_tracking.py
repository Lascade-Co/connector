import datetime
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

from google.ads.googleads.v24.services.types.google_ads_service import GoogleAdsRow
from google.protobuf.field_mask_pb2 import FieldMask

from pipelines.google import change_tracking, google_ads_pipeline

DUBAI = ZoneInfo("Asia/Dubai")
# 02:30 on 2 December in Dubai, still 1 December in UTC
NOW = datetime.datetime(2026, 12, 1, 22, 30, tzinfo=datetime.timezone.utc)
ACCOUNT = 1234567890


# Real API messages rather than stand-ins: the code depends on how they tell a field
# that Google left out from one that is 0.
def _row():
    row = GoogleAdsRow()
    row.customer.id = ACCOUNT
    row.customer.descriptive_name = "Example"
    row.customer.currency_code = "AED"
    row.customer.time_zone = "Asia/Dubai"
    return row


def _change_row(time="2026-11-30 10:51:30.25131", change_id="1796021490251310~0~0"):
    row = _row()
    event = row.change_event
    event.resource_name = f"customers/{ACCOUNT}/changeEvents/{change_id}"
    event.change_date_time = time
    event.change_resource_type = "CAMPAIGN_BUDGET"
    event.change_resource_name = f"customers/{ACCOUNT}/campaignBudgets/5"
    event.resource_change_operation = "UPDATE"
    event.client_type = "GOOGLE_ADS_WEB_CLIENT"
    event.user_email = "someone@example.com"
    event.changed_fields = FieldMask(paths=["amount_micros", "name"])
    event.old_resource.campaign_budget.amount_micros = 75_000_000
    event.new_resource.campaign_budget.amount_micros = 0
    event.campaign = f"customers/{ACCOUNT}/campaigns/7"
    row.campaign.name = "Example campaign"
    return row


def _campaign_row(campaign_id=7):
    row = _row()
    campaign = row.campaign
    campaign.id = campaign_id
    campaign.name = "Example campaign"
    campaign.advertising_channel_type = "SEARCH"
    campaign.status = "ENABLED"
    campaign.serving_status = "SERVING"
    campaign.primary_status = "LIMITED"
    campaign.primary_status_reasons = ["BUDGET_CONSTRAINED", "BIDDING_STRATEGY_LEARNING"]
    campaign.start_date_time = "2025-01-09 23:54:26"
    campaign.bidding_strategy_type = "TARGET_ROAS"
    campaign.bidding_strategy_system_status = "ENABLED"
    row.campaign_budget.id = 5
    row.campaign_budget.name = "Example budget"
    row.campaign_budget.period = "DAILY"
    row.campaign_budget.delivery_method = "STANDARD"
    row.campaign_budget.amount_micros = 240_500_000
    row.campaign_budget.explicitly_shared = False
    return row


def _rows(source, rows, now=NOW):
    with patch.object(change_tracking, "run_query", return_value=iter(rows)) as run_query, \
            patch.object(change_tracking, "_now", return_value=now):
        result = list(source(client=None, customer_id=str(ACCOUNT), group_name="d1", time_zone=DUBAI))
    return result, run_query


class ChangeEventTests(unittest.TestCase):
    def test_maps_every_field(self):
        rows, _ = _rows(change_tracking.change_events, [_change_row()])

        self.assertEqual(rows, [{
            "account_id": ACCOUNT,
            "account_name": "Example",
            "managing_system": "d1",
            "change_id": "1796021490251310~0~0",
            "changed_at": datetime.datetime(2026, 11, 30, 10, 51, 30, 251310, tzinfo=DUBAI),
            "change_date": datetime.date(2026, 11, 30),
            "resource_type": "CAMPAIGN_BUDGET",
            "resource_name": f"customers/{ACCOUNT}/campaignBudgets/5",
            "operation": "UPDATE",
            "client_type": "GOOGLE_ADS_WEB_CLIENT",
            "user_email": "someone@example.com",
            "changed_fields": "amount_micros,name",
            "campaign_id": 7,
            "campaign_name": "Example campaign",
            "ad_group_id": None,
            "ad_group_name": None,
            "old_values": '{"campaign_budget": {"amount_micros": "75000000"}}',
            # A budget set to 0 must not read as "no new value"
            "new_values": '{"campaign_budget": {"amount_micros": "0"}}',
        }])

    def test_the_id_in_the_change_is_the_time_of_the_change(self):
        # Google builds the id from the time in UTC, which proves the time zone handling.
        rows, _ = _rows(change_tracking.change_events, [_change_row()])

        micros = int(rows[0]["change_id"].split("~")[0])
        self.assertEqual(int(rows[0]["changed_at"].timestamp()), micros // 1_000_000)

    def test_a_change_outside_any_campaign_keeps_its_row(self):
        row = _change_row()
        row.change_event.campaign = ""
        row.campaign.name = ""

        rows, _ = _rows(change_tracking.change_events, [row])

        self.assertEqual((rows[0]["campaign_id"], rows[0]["campaign_name"]), (None, None))

    def test_asks_for_just_under_30_days_in_the_accounts_own_time(self):
        _, run_query = _rows(change_tracking.change_events, [])

        query = run_query.call_args.args[2]
        self.assertIn(">= '2026-11-02 03:30:00'", query)
        self.assertIn("<= '2026-12-02 03:30:00'", query)

    def test_splits_the_time_range_until_every_change_fits_under_the_limit(self):
        base = datetime.datetime(2026, 11, 20, 9, 0)
        changes = [
            (base + datetime.timedelta(seconds=n, microseconds=500_000), str(n)) for n in range(40)
        ]

        def answer(client, customer_id, query):
            start, end = (
                datetime.datetime.fromisoformat(query.split(mark)[1].split("'")[0])
                for mark in (">= '", "<= '")
            )
            matching = [_change_row(time.isoformat(" "), cid) for time, cid in changes if start <= time <= end]
            return iter(matching[:change_tracking.CHANGE_EVENT_LIMIT])

        with patch.object(change_tracking, "run_query", side_effect=answer), \
                patch.object(change_tracking, "_now", return_value=NOW), \
                patch.object(change_tracking, "CHANGE_EVENT_LIMIT", 7):
            rows = list(change_tracking.change_events(
                client=None, customer_id=str(ACCOUNT), group_name="d1", time_zone=DUBAI))

        self.assertEqual({r["change_id"] for r in rows}, {cid for _, cid in changes})

    def test_more_changes_in_one_second_than_the_limit_fails_instead_of_dropping_some(self):
        same_second = [_change_row("2026-11-20 09:00:00.1", str(n)) for n in range(3)]
        with patch.object(change_tracking, "run_query", side_effect=lambda *_: iter(same_second)), \
                patch.object(change_tracking, "CHANGE_EVENT_LIMIT", 3), \
                self.assertRaisesRegex(RuntimeError, "within a second"):
            list(change_tracking._change_rows(
                None, str(ACCOUNT), datetime.datetime(2026, 11, 1), datetime.datetime(2026, 11, 30)))


class CampaignSettingsTests(unittest.TestCase):
    def test_maps_every_field_for_a_campaign_with_its_own_target(self):
        row = _campaign_row()
        row.campaign.target_roas.target_roas = 0.9
        row.campaign.target_roas.cpc_bid_ceiling_micros = 2_500_000

        rows, _ = _rows(change_tracking.campaign_settings, [row])

        self.assertEqual(rows, [{
            "date": datetime.date(2026, 12, 2),  # the account's day, not UTC's
            "snapshot_at": NOW,
            "account_id": ACCOUNT,
            "account_name": "Example",
            "account_currency_code": "AED",
            "managing_system": "d1",
            "campaign_id": 7,
            "campaign_name": "Example campaign",
            "advertising_channel_type": "SEARCH",
            "status": "ENABLED",
            "serving_status": "SERVING",
            "primary_status": "LIMITED",
            "primary_status_reasons": "BUDGET_CONSTRAINED,BIDDING_STRATEGY_LEARNING",
            "start_date": "2025-01-09",
            "end_date": None,
            "bidding_strategy_type": "TARGET_ROAS",
            "bidding_strategy_status": "ENABLED",
            "bidding_strategy_id": None,
            "bidding_strategy_name": None,
            "target_roas": 0.9,
            "target_cpa": None,
            "max_cpc_bid": 2.5,
            "min_cpc_bid": None,
            "budget_id": 5,
            "budget_name": "Example budget",
            "budget_period": "DAILY",
            "budget_delivery_method": "STANDARD",
            "is_shared_budget": False,
            "daily_budget": 240.5,
            "total_budget": None,
        }])

    def test_a_shared_strategys_target_and_limits_count_as_the_campaigns(self):
        row = _campaign_row()
        for shared in (row.bidding_strategy, row.accessible_bidding_strategy):
            shared.id = 11
            shared.name = "Shared"
            shared.target_roas.target_roas = 0.8
        row.bidding_strategy.target_roas.cpc_bid_ceiling_micros = 8_000_000

        rows, _ = _rows(change_tracking.campaign_settings, [row])

        self.assertEqual(
            {key: rows[0][key] for key in ("bidding_strategy_id", "bidding_strategy_name", "target_roas", "max_cpc_bid")},
            {"bidding_strategy_id": 11, "bidding_strategy_name": "Shared", "target_roas": 0.8, "max_cpc_bid": 8.0},
        )

    def test_a_strategy_owned_by_the_manager_account_still_gives_its_target(self):
        row = _campaign_row()
        row.accessible_bidding_strategy.id = 12
        row.accessible_bidding_strategy.name = "Manager's"
        row.accessible_bidding_strategy.maximize_conversions.target_cpa_micros = 3_000_000

        rows, _ = _rows(change_tracking.campaign_settings, [row])

        self.assertEqual((rows[0]["bidding_strategy_id"], rows[0]["target_cpa"]), (12, 3.0))

    def test_no_target_is_null_and_not_zero(self):
        rows, _ = _rows(change_tracking.campaign_settings, [_campaign_row()])

        for column in change_tracking.BID_COLUMNS:
            self.assertIsNone(rows[0][column], column)

    def test_removed_campaigns_are_left_out_and_performance_max_is_not(self):
        _, run_query = _rows(change_tracking.campaign_settings, [])

        query = run_query.call_args.args[2]
        self.assertIn("FROM campaign\n", query)
        self.assertIn("campaign.status != 'REMOVED'", query)


class BiddingStrategyTests(unittest.TestCase):
    def test_maps_every_field(self):
        row = _row()
        strategy = row.bidding_strategy
        strategy.id = 11
        strategy.name = "Shared"
        strategy.type_ = "TARGET_ROAS"
        strategy.status = "ENABLED"
        strategy.effective_currency_code = "AED"
        strategy.non_removed_campaign_count = 2
        strategy.target_roas.target_roas = 0.8
        strategy.target_roas.cpc_bid_ceiling_micros = 8_000_000
        strategy.target_roas.cpc_bid_floor_micros = 500_000

        rows, _ = _rows(change_tracking.bidding_strategies, [row])

        self.assertEqual(rows, [{
            "date": datetime.date(2026, 12, 2),
            "snapshot_at": NOW,
            "account_id": ACCOUNT,
            "account_name": "Example",
            "managing_system": "d1",
            "bidding_strategy_id": 11,
            "bidding_strategy_name": "Shared",
            "bidding_strategy_type": "TARGET_ROAS",
            "status": "ENABLED",
            "currency_code": "AED",
            "campaign_count": 2,
            "target_roas": 0.8,
            "target_cpa": None,
            "max_cpc_bid": 8.0,
            "min_cpc_bid": 0.5,
        }])


class RunnerTests(unittest.TestCase):
    def test_new_tables_are_created_with_the_two_settings_every_merge_table_needs(self):
        for source in change_tracking.change_tracking_sources:
            table = source.compute_table_schema()
            self.assertEqual(table["write_disposition"], "merge")
            self.assertEqual(
                table["x-clickhouse-settings"],
                {"enable_vertical_merge_algorithm": 0, "non_replicated_deduplication_window": 1000},
            )

    def test_one_failing_account_does_not_stop_the_others_but_fails_the_run(self):
        loaded = []
        pipe = SimpleNamespace(run=lambda resources: loaded.append(len(resources)))

        def time_zone(client, customer_id):
            if customer_id == "1":
                raise ValueError("no access")
            return DUBAI

        with patch.object(change_tracking, "account_time_zone", side_effect=time_zone), \
                self.assertRaisesRegex(RuntimeError, "1 of 3 accounts: 1"), \
                self.assertLogs(level="ERROR"):
            change_tracking.run_change_tracking(pipe, None, ["1", "2", "3"], "d1")

        self.assertEqual(loaded, [3, 3])

    def test_the_daily_run_loads_spend_first(self):
        steps = []
        group = dict.fromkeys(
            ("client_id", "client_secret", "refresh_token", "project_id", "dev_token", "email", "login_customer_id"), "x")
        pipe = SimpleNamespace(run=lambda sources: steps.append("spend"))
        with patch.object(google_ads_pipeline.sys, "argv", ["main.py", "google", "d1"]), \
                patch.object(google_ads_pipeline, "get_for_group", return_value=(group, ["1"])), \
                patch.object(google_ads_pipeline, "get_client"), \
                patch.object(google_ads_pipeline.dlt, "pipeline", return_value=pipe), \
                patch.object(google_ads_pipeline, "run_change_tracking",
                             side_effect=lambda *args: steps.append("changes")), \
                patch.object(google_ads_pipeline, "run_detail_metrics",
                             side_effect=lambda *args: steps.append("detail")):
            google_ads_pipeline.run()

        self.assertEqual(steps, ["spend", "changes", "detail"])


if __name__ == "__main__":
    unittest.main()
