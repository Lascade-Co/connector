"""Daily campaign and ad set settings (travel ``fb___*_settings_daily``)."""

import tempfile
import unittest
from unittest.mock import Mock, patch

import dlt
import pendulum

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
        self.requested = {}
        self.campaign, self.ad_set = dict(CAMPAIGN), dict(AD_SET)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.pipeline = dlt.pipeline(
            "settings_history", pipelines_dir=folder.name, dataset_name="fb",
            destination=dlt.destinations.duckdb(f"{folder.name}/test.duckdb"),
        )

    def _chunks(self, method, fields, _states, _size):
        kind = "campaign" if method is self.account.get_campaigns else "ad_set"
        self.requested[kind] = set(fields)
        yield [{k: v for k, v in getattr(self, kind).items() if k in fields}]

    def _load(self, day, transform=None):
        self.account = Mock()
        creds = [{"account_id": "1", "token": "t"}]
        with (
            patch.object(facebook_ads, "get_ads_account", return_value=self.account),
            patch.object(facebook_ads, "get_data_chunked", side_effect=self._chunks),
            patch.object(settings_history.pendulum, "now", return_value=pendulum.parse(day)),
        ):
            for resource in (sources.campaigns_all, sources.adsets_all):
                self.pipeline.run(resource(creds, "d1b", row_transform=transform))

    def _rows(self, sql):
        with self.pipeline.sql_client() as client:
            return client.execute_sql(sql)

    def test_keeps_one_row_a_day_and_the_current_tables_as_they_were(self):
        self._load("2026-12-28T09:00:00Z")
        self._load("2026-12-29T03:00:00Z")
        self.ad_set["daily_budget"] = "30000"
        self.ad_set["bid_constraints"] = {"roas_average_floor": 12500}
        self._load("2026-12-29T09:00:00Z")

        self.assertEqual(
            self._rows(
                "select cast(date as varchar), ad_set_id, campaign_id, daily_budget, bid_amount, "
                "minimum_roas, learning_status, managing_system from ad_set_settings_daily order by 1"
            ),
            [
                ("2026-12-28", "s1", "c1", 200.0, 1.6, 1.1, "LEARNING", "d1b"),
                ("2026-12-29", "s1", "c1", 300.0, 1.6, 1.25, "LEARNING", "d1b"),
            ],
        )
        self.assertEqual(
            self._rows(
                "select cast(date as varchar), campaign_id, bid_strategy, daily_budget, "
                "lifetime_budget, account_id from campaign_settings_daily order by 1"
            ),
            [(day, "c1", "COST_CAP", 500.0, None, "1") for day in ("2026-12-28", "2026-12-29")],
        )
        # The current tables still hold one row each, in cents, and no new child tables.
        self.assertEqual(
            self._rows("select id, daily_budget, minimum_roas, learning_status from ad_sets"),
            [("s1", "30000", 1.25, "LEARNING")],
        )
        self.assertEqual(self._rows("select id, daily_budget from campaigns"), [("c1", "50000")])
        self.assertEqual(
            {name for name in self.pipeline.default_schema.tables if not name.startswith("_dlt")},
            {"campaigns", "ad_sets", "campaign_settings_daily", "ad_set_settings_daily"},
        )

    def test_keeps_the_account_currency_beside_aed(self):
        def pounds(row):
            row.update(source_currency="GBP", daily_budget_source=row["daily_budget"])
            row["daily_budget"] = str(int(row["daily_budget"]) * 5)
            return row

        self._load("2026-12-28T09:00:00Z", pounds)
        self.assertEqual(
            self._rows("select source_currency, daily_budget, daily_budget_source from ad_set_settings_daily"),
            [("GBP", 1000.0, 200.0)],
        )

    def test_asks_for_the_extra_settings_and_the_usual_fields(self):
        self._load("2026-12-28T09:00:00Z")
        self.assertLessEqual({"bid_strategy", "daily_budget", "name"}, self.requested["campaign"])
        self.assertLessEqual(
            {"bid_constraints", "learning_stage_info", "targeting"}, self.requested["ad_set"]
        )

    def test_tables_get_the_merge_settings(self):
        self._load("2026-12-28T09:00:00Z")
        for name in ("campaign_settings_daily", "ad_set_settings_daily"):
            settings = self.pipeline.default_schema.get_table(name)["x-clickhouse-settings"]
            self.assertEqual(settings["enable_vertical_merge_algorithm"], 0)


if __name__ == "__main__":
    unittest.main()
