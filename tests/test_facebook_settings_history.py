"""Daily campaign and ad set settings (travel ``fb___*_settings_daily``)."""

import unittest
from unittest.mock import Mock, patch

import pendulum
from dlt.extract.items import DataItemWithMeta

import facebook_ads
from pipelines.facebook import settings_history, sources
from pipelines.facebook.creative_status import reset_partial_resources

CAMPAIGN = {
    "id": "c1", "name": "Hotels", "status": "ACTIVE", "effective_status": "ACTIVE",
    "objective": "OUTCOME_SALES", "bid_strategy": "COST_CAP", "daily_budget": "50000",
    "lifetime_budget": "0", "updated_time": "2026-12-27T10:00:00+0000",
}
AD_SET = {
    "id": "s1", "name": "GB", "status": "ACTIVE", "effective_status": "ACTIVE",
    "campaign_id": "c1", "bid_strategy": "LOWEST_COST_WITH_MIN_ROAS",
    "bid_constraints": {"roas_average_floor": 11000},
    "learning_stage_info": {"status": "LEARNING", "attribution_windows": ["7d_click"]},
    "daily_budget": "20000", "bid_amount": 160,
}


class SettingsHistoryTests(unittest.TestCase):
    def setUp(self):
        reset_partial_resources()
        self.requested, self.tables = {}, {}

    def _load(self, resource, transform=None):
        """Rows by table, as the resource yields them."""
        account = Mock()

        def chunks(method, fields, _states, _size):
            kind, row = (
                ("campaign", CAMPAIGN) if method is account.get_campaigns else ("ad_set", AD_SET)
            )
            self.requested[kind] = set(fields)
            yield [{name: value for name, value in row.items() if name in fields}]

        with (
            patch.object(facebook_ads, "get_ads_account", return_value=account),
            patch.object(facebook_ads, "get_data_chunked", side_effect=chunks),
            patch.object(
                settings_history.pendulum, "now", return_value=pendulum.parse("2026-12-28T09:00:00Z")
            ),
        ):
            creds = [{"account_id": "1", "token": "t"}]
            items = list(resource._pipe.gen(creds, "d1b", row_transform=transform))

        tables = {}
        for item in items:
            if isinstance(item, DataItemWithMeta):
                self.assertTrue(item.meta.create_table_variant)  # or it lands in the main table
                self.tables[item.meta.hints["table_name"]] = item.meta.hints
                tables.setdefault(item.meta.hints["table_name"], []).append(item.data)
            else:
                tables.setdefault("current", []).append(item)
        return tables

    def test_copies_each_ad_set_into_the_day(self):
        tables = self._load(sources.adsets_all)

        (row,) = tables["ad_set_settings_daily"]
        self.assertEqual(str(row["date"]), "2026-12-28")
        self.assertEqual((row["ad_set_id"], row["campaign_id"]), ("s1", "c1"))
        self.assertEqual((row["account_id"], row["managing_system"]), ("1", "d1b"))
        self.assertEqual((row["daily_budget"], row["bid_amount"]), (200.0, 1.6))
        self.assertIsNone(row["lifetime_budget"])
        self.assertEqual((row["minimum_roas"], row["learning_status"]), (1.1, "LEARNING"))

        # The current table keeps its cents, and gets the two settings as plain columns.
        (current,) = tables["current"]
        self.assertEqual((current["id"], current["daily_budget"]), ("s1", "20000"))
        self.assertEqual((current["minimum_roas"], current["learning_status"]), (1.1, "LEARNING"))
        self.assertNotIn("bid_constraints", current)
        self.assertNotIn("learning_stage_info", current)

    def test_copies_each_campaign_into_the_day(self):
        tables = self._load(sources.campaigns_all)

        (row,) = tables["campaign_settings_daily"]
        self.assertEqual((row["campaign_id"], row["bid_strategy"]), ("c1", "COST_CAP"))
        self.assertEqual((row["daily_budget"], row["lifetime_budget"]), (500.0, None))
        self.assertEqual(tables["current"][0]["daily_budget"], "50000")

    def test_keeps_the_account_currency_beside_aed(self):
        def pounds(row):
            row.update(source_currency="GBP", daily_budget_source=row["daily_budget"])
            row["daily_budget"] = str(int(row["daily_budget"]) * 5)
            return row

        (row,) = self._load(sources.adsets_all, pounds)["ad_set_settings_daily"]
        self.assertEqual(
            (row["source_currency"], row["daily_budget"], row["daily_budget_source"]),
            ("GBP", 1000.0, 200.0),
        )

    def test_asks_for_the_extra_settings_and_the_usual_fields(self):
        self._load(sources.campaigns_all)
        self._load(sources.adsets_all)
        self.assertLessEqual({"bid_strategy", "daily_budget", "name"}, self.requested["campaign"])
        self.assertLessEqual(
            {"bid_constraints", "learning_stage_info", "targeting"}, self.requested["ad_set"]
        )

    def test_tables_keep_one_row_a_day(self):
        self._load(sources.campaigns_all)
        self._load(sources.adsets_all)
        for name, id_column in (
            ("campaign_settings_daily", "campaign_id"),
            ("ad_set_settings_daily", "ad_set_id"),
        ):
            hints = self.tables[name]
            self.assertEqual(hints["write_disposition"], "merge")
            self.assertEqual(hints["primary_key"], ["date", id_column])
            self.assertEqual(
                hints["additional_table_hints"]["x-clickhouse-settings"],
                {"enable_vertical_merge_algorithm": 0, "non_replicated_deduplication_window": 1000},
            )


if __name__ == "__main__":
    unittest.main()
