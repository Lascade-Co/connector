"""Placement Insights (travel ``fb___insights_placement``) and reloading one feed."""

import unittest
from unittest.mock import Mock, patch

from facebook_ads.settings import INSIGHTS_BREAKDOWNS_OPTIONS
from pipelines.facebook import facebook_ads_pipeline as module
from pipelines.facebook import sources
from pipelines.facebook.creative_status import (
    account_has_quota_parking,
    get_partial_resources,
    reset_partial_resources,
)
from pipelines.facebook.raw_sources import BREAKDOWN_INSIGHT_FIELDS


class PlacementResourceTests(unittest.TestCase):
    def test_reads_app_and_position_and_merges_by_row(self):
        row = {"publisher_platform": "facebook", "platform_position": "feed", "ad_id": "no_ad_id"}
        with patch.object(sources, "breakdown_insights_src", return_value=[row]) as src:
            rows = list(sources.insights_placement([{"account_id": "1", "token": "t"}], "d1b"))

        preset = src.call_args.args[1]
        self.assertEqual(
            INSIGHTS_BREAKDOWNS_OPTIONS[preset]["breakdowns"],
            ("publisher_platform", "platform_position"),
        )
        self.assertEqual(rows, [{
            "publisher_platform": "facebook",
            "platform_position": "feed",
            "account_id": "1",
            "managing_system": "d1b",
        }])
        table = sources.insights_placement.compute_table_schema()
        keys = {name for name, column in table["columns"].items() if column.get("primary_key")}
        self.assertEqual(
            keys,
            {"account_id", "campaign_id", "date_start", "publisher_platform", "platform_position"},
        )
        self.assertFalse(any(column.get("merge_key") for column in table["columns"].values()))
        self.assertEqual(table["x-clickhouse-settings"]["enable_vertical_merge_algorithm"], 0)

    def test_requests_the_events_that_hold_trials(self):
        self.assertLessEqual({"conversions", "conversion_values"}, set(BREAKDOWN_INSIGHT_FIELDS))


class FeedSelectionTests(unittest.TestCase):
    def setUp(self):
        reset_partial_resources()
        self.addCleanup(reset_partial_resources)

    def _run(self, group, env=None, error=None):
        events, pipelines = [], {}

        def insights(pipeline, _resource, creds, _group, **kwargs):
            feed = kwargs.get("resource_name", "insights")
            events.append((feed, creds[0]["account_id"]))
            if error and feed != "insights":
                self.assertIs(pipeline, pipelines[f"fb_ads_{feed.removeprefix('insights_')}_{group}"])
                raise error

        with (
            patch.object(module.sys, "argv", ["main.py", "facebook", group]),
            patch.dict(module.os.environ, env or {}, clear=True),
            patch.object(module, "enforce_local_facebook_group"),
            patch.object(module, "get_for_group", return_value=({"token": "t"}, ["1", "2"])),
            patch.object(module, "clickhouse_destination"),
            patch.object(
                module.dlt, "pipeline",
                side_effect=lambda **kw: pipelines.setdefault(kw["pipeline_name"], Mock()),
            ),
            patch.object(module, "AedRateProvider"),
            patch.object(module, "budget_currency_map"),
            patch.object(module, "insights_currency_map"),
            patch.object(module, "run_insights_isolated", side_effect=insights),
            patch.object(
                module, "run_structural_resources",
                side_effect=lambda _p, _r, creds, _g: events.append(("state", creds[0]["account_id"])),
            ),
            patch.object(module, "loads_creatives", return_value=False),
            patch.object(module, "_record_fx_rates"),
            patch.object(module, "raise_for_partial_resources"),
        ):
            module.run()
        return events, set(pipelines)

    def test_placements_run_last_and_only_for_chosen_systems(self):
        events, pipelines = self._run("d1b")
        self.assertEqual(events[-4:], [
            ("insights_country", "1"), ("insights_country", "2"),
            ("insights_placement", "1"), ("insights_placement", "2"),
        ])
        self.assertEqual(pipelines, {"fb_ads_d1b", "fb_ads_country_d1b", "fb_ads_placement_d1b"})

        events, pipelines = self._run("m8a")
        self.assertNotIn("insights_placement", {feed for feed, _ in events})
        self.assertEqual(pipelines, {"fb_ads_m8a", "fb_ads_country_m8a"})

    def test_a_backfill_reloads_only_the_chosen_feed(self):
        for feed in ("insights", "insights_country", "insights_placement"):
            with self.subTest(feed=feed):
                env = {"FB_BACKFILL_DAYS": "30", "FB_BACKFILL_FEED": feed}
                self.assertEqual(self._run("d1b", env)[0], [(feed, "1"), (feed, "2")])

    def test_refuses_a_feed_it_would_not_load(self):
        for group, env in (
            ("d1b", {"FB_BACKFILL_FEED": "insights_country"}),  # not a backfill
            ("d1b", {"FB_BACKFILL_DAYS": "30", "FB_BACKFILL_FEED": "insight_country"}),
            ("m8a", {"FB_BACKFILL_DAYS": "30", "FB_BACKFILL_FEED": "insights_placement"}),
        ):
            with self.subTest(group=group, env=env), self.assertRaises(SystemExit):
                self._run(group, env)

    def test_a_failure_parks_the_feed_and_the_rest_still_runs(self):
        events, _ = self._run("d1b", error=RuntimeError("ClickHouse timeout"))
        self.assertEqual(len(events), 8)
        self.assertEqual(
            get_partial_resources(),
            {"insights_country": ("1", "2"), "insights_placement": ("1", "2")},
        )
        # Not a sign of throttling, so the account's other resources go on.
        self.assertFalse(account_has_quota_parking("1"))


if __name__ == "__main__":
    unittest.main()
