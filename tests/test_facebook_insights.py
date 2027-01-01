import contextlib
import unittest
from unittest.mock import Mock, patch

import pendulum

import facebook_ads as facebook_ads_module
from facebook_ads import _is_splittable_insights_failure
from facebook_ads.exceptions import (
    DegradedInsightsReport,
    InsightsJobFailed,
    InsightsJobTimeout,
)
from facebook_ads.helpers import execute_job
from facebook_ads.insights import (
    INSIGHTS_SOURCE_NAME,
    INSIGHTS_WINDOW_CHECKPOINT,
    degraded_report_rows,
    iter_date_windows,
    merge_report_rows,
    plan_insights_date_windows,
    split_insight_fields,
    unique_metrics_missing_despite_delivery,
)
from facebook_ads.settings import INSIGHTS_PRIMARY_KEY


class _FakeJob:
    def __init__(self, *states):
        self._states = list(states)
        self._index = -1
        self.api_get_calls = 0

    def api_get(self):
        self.api_get_calls += 1
        self._index = min(self._index + 1, len(self._states) - 1)
        return self

    def get(self, key, default=None):
        return self._states[self._index].get(key, default)

    def export_all_data(self):
        return dict(self._states[self._index])


class InsightsJobTests(unittest.TestCase):
    def test_returns_the_completed_job(self):
        job = _FakeJob(
            {
                "id": "job-1",
                "async_status": "Job Completed",
                "async_percent_completion": 100,
            }
        )

        result = execute_job(job)

        self.assertIs(result, job)
        self.assertEqual(job.api_get_calls, 1)

    def test_failed_and_skipped_jobs_raise_immediately_with_error_codes(self):
        for status in ("Job Failed", "Job Skipped"):
            with self.subTest(status=status):
                job = _FakeJob(
                    {
                        "id": "job-terminal",
                        "async_status": status,
                        "async_percent_completion": 42,
                        "error_user_msg": "Report could not be produced",
                        "error_code": "80004",
                        "error_subcode": "2446079",
                    }
                )
                with patch("facebook_ads.helpers.time.sleep") as sleep:
                    with self.assertRaises(InsightsJobFailed) as raised:
                        execute_job(job)

                self.assertEqual(job.api_get_calls, 1)
                sleep.assert_not_called()
                self.assertEqual(raised.exception.status, status)
                self.assertEqual(raised.exception.error_code, 80004)
                self.assertEqual(raised.exception.error_subcode, 2446079)
                self.assertIn("Report could not be produced", str(raised.exception))

    def test_timeout_only_polls_the_original_job_and_never_resubmits(self):
        job = _FakeJob(
            {
                "id": "job-timeout",
                "async_status": "Job Running",
                "async_percent_completion": 0,
            }
        )
        with (
            patch("facebook_ads.helpers.time.time", side_effect=[100.0, 106.0]),
            patch("facebook_ads.helpers.time.sleep") as sleep,
        ):
            with self.assertRaises(InsightsJobTimeout):
                execute_job(job, insights_max_wait_to_start_seconds=5)

        self.assertEqual(job.api_get_calls, 1)
        sleep.assert_not_called()

    def test_completed_status_below_100_percent_still_times_out(self):
        job = _FakeJob(
            {
                "id": "job-incomplete",
                "async_status": "Job Completed",
                "async_percent_completion": 99,
            }
        )
        with (
            patch("facebook_ads.helpers.time.time", side_effect=[100.0, 106.0]),
            patch("facebook_ads.helpers.time.sleep") as sleep,
        ):
            with self.assertRaises(InsightsJobTimeout):
                execute_job(
                    job,
                    insights_max_wait_to_start_seconds=100,
                    insights_max_wait_to_finish_seconds=5,
                )

        self.assertEqual(job.api_get_calls, 1)
        sleep.assert_not_called()


class InsightsPlanningTests(unittest.TestCase):
    END_DATE = pendulum.datetime(2026, 8, 5, tz="UTC")

    @staticmethod
    def _state(account_id, *, checkpoint=None, incremental=None):
        resource_state = {}
        if checkpoint is not None:
            resource_state[INSIGHTS_WINDOW_CHECKPOINT] = checkpoint
        if incremental is not None:
            resource_state["incremental"] = {"date_start": {"last_value": incremental}}
        return {
            "sources": {
                INSIGHTS_SOURCE_NAME: {
                    "resources": {
                        f"facebook_insights_{account_id}": resource_state,
                    }
                }
            }
        }

    def _plan(self, state, **overrides):
        options = {
            "initial_load_past_days": 30,
            "attribution_window_days_lag": 7,
            "max_days": 8,
            "end_date": self.END_DATE,
        }
        options.update(overrides)
        return plan_insights_date_windows(state, "act-1", **options)

    def test_new_state_starts_at_initial_window_and_covers_today(self):
        windows = self._plan({})

        self.assertEqual(windows[0][0].to_date_string(), "2026-07-06")
        self.assertEqual(windows[-1][1].to_date_string(), "2026-08-05")
        self.assertTrue(all((end - start).days < 8 for start, end in windows))

    def test_completed_window_checkpoint_is_preferred_over_incremental_cursor(self):
        state = self._state(
            "act-1",
            checkpoint="2026-08-01",
            incremental="2026-07-15",
        )

        windows = self._plan(state)

        self.assertEqual(windows[0][0].to_date_string(), "2026-07-25")
        self.assertEqual(windows[-1][1].to_date_string(), "2026-08-05")

    def test_existing_pipeline_falls_back_to_incremental_cursor(self):
        state = self._state("act-1", incremental="2026-07-30T00:00:00Z")

        windows = self._plan(state)

        self.assertEqual(windows[0][0].to_date_string(), "2026-07-23")

    def test_invalid_checkpoint_falls_back_to_valid_incremental_cursor(self):
        state = self._state(
            "act-1",
            checkpoint="not-a-date",
            incremental="2026-07-30",
        )

        with self.assertLogs(level="WARNING") as logs:
            windows = self._plan(state)

        self.assertEqual(windows[0][0].to_date_string(), "2026-07-23")
        self.assertIn("Ignoring invalid Facebook Insights", "\n".join(logs.output))

    def test_initial_window_is_clamped_to_meta_retention(self):
        windows = self._plan({}, initial_load_past_days=10_000)

        self.assertEqual(windows[0][0], self.END_DATE.subtract(months=37))

    def test_only_data_volume_failures_are_split(self):
        auth = InsightsJobFailed(
            "facebook_insights",
            "Permission denied",
            status="Job Failed",
            error_code=190,
        )
        too_large = InsightsJobFailed(
            "facebook_insights",
            "Report could not be produced",
            status="Job Failed",
            error_code=100,
            error_subcode=1487534,
        )

        self.assertFalse(_is_splittable_insights_failure(auth))
        self.assertTrue(_is_splittable_insights_failure(too_large))

    def test_unique_metrics_are_split_from_core_with_row_identity(self):
        fields = [
            "account_id",
            "campaign_id",
            "adset_id",
            "ad_id",
            "date_start",
            "date_stop",
            "impressions",
            "actions",
            "reach",
            "frequency",
            "unique_clicks",
        ]

        core, unique = split_insight_fields(fields)

        self.assertIn("impressions", core)
        self.assertIn("actions", core)
        self.assertNotIn("reach", core)
        self.assertNotIn("frequency", core)
        self.assertNotIn("actions", unique)
        self.assertEqual(
            set(unique),
            {
                "account_id",
                "campaign_id",
                "adset_id",
                "ad_id",
                "date_start",
                "date_stop",
                "reach",
                "frequency",
                "unique_clicks",
            },
        )

    def test_iterates_inclusive_non_overlapping_eight_day_windows(self):
        start = pendulum.datetime(2026, 1, 1, tz="UTC")
        end = pendulum.datetime(2026, 1, 20, tz="UTC")

        windows = list(iter_date_windows(start, end, max_days=8))

        self.assertEqual(
            [
                (left.to_date_string(), right.to_date_string())
                for left, right in windows
            ],
            [
                ("2026-01-01", "2026-01-08"),
                ("2026-01-09", "2026-01-16"),
                ("2026-01-17", "2026-01-20"),
            ],
        )

    def test_outer_merges_on_every_primary_key_field(self):
        self.assertEqual(
            INSIGHTS_PRIMARY_KEY,
            ("campaign_id", "adset_id", "ad_id", "date_start"),
        )
        core_rows = [
            {
                "campaign_id": "campaign-1",
                "adset_id": "adset-1",
                "ad_id": "ad-1",
                "date_start": "2026-01-01",
                "impressions": 10,
            },
            {
                "campaign_id": "campaign-2",
                "adset_id": "adset-2",
                "ad_id": "ad-1",
                "date_start": "2026-01-01",
                "impressions": 20,
            },
        ]
        unique_rows = [
            {
                "campaign_id": "campaign-1",
                "adset_id": "adset-1",
                "ad_id": "ad-1",
                "date_start": "2026-01-01",
                "reach": 7,
            },
            {
                "campaign_id": "campaign-3",
                "adset_id": "adset-3",
                "ad_id": "ad-3",
                "date_start": "2026-01-02",
                "reach": 3,
            },
        ]

        merged = merge_report_rows([core_rows, unique_rows])
        by_key = {
            tuple(row[field] for field in INSIGHTS_PRIMARY_KEY): row for row in merged
        }

        self.assertEqual(len(by_key), 3)
        self.assertEqual(
            by_key[("campaign-1", "adset-1", "ad-1", "2026-01-01")],
            {
                **core_rows[0],
                "reach": 7,
            },
        )
        self.assertEqual(
            by_key[("campaign-2", "adset-2", "ad-1", "2026-01-01")]["impressions"],
            20,
        )
        self.assertEqual(
            by_key[("campaign-3", "adset-3", "ad-3", "2026-01-02")]["reach"],
            3,
        )


class FailedReportRetryTests(unittest.TestCase):
    def _extract(self, *outcomes):
        """Load one day, where each outcome is a failure or the finished job."""

        account, sleep = Mock(), Mock()
        with (
            patch.object(facebook_ads_module, "get_ads_account", return_value=account),
            patch.object(facebook_ads_module, "execute_job", side_effect=outcomes),
            patch.object(facebook_ads_module.time, "sleep", sleep),
            patch.object(facebook_ads_module.dlt.current, "resource_state", return_value={}),
            patch.dict(facebook_ads_module.os.environ, {}, clear=True),
        ):
            source = facebook_ads_module.facebook_insights_source(
                account_id="act-1",
                access_token="secret",
                fields=("account_id", "date_start", "date_stop", "impressions"),
                report_start_date="2026-08-01",
                report_end_date="2026-08-01",
            )
            try:
                rows, error = list(source.resources["facebook_insights_act-1"]), None
            except InsightsJobFailed as exc:
                rows, error = None, exc
        return rows, error, account.get_insights.call_count, sleep.call_count

    @staticmethod
    def _failure(code, subcode=None):
        return InsightsJobFailed(
            "facebook_insights", "An unexpected error occurred",
            status="Job Failed", error_code=code, error_subcode=subcode,
        )

    def test_a_fault_at_meta_is_asked_again_once_with_a_new_report(self):
        row, job = Mock(), Mock()
        row.export_all_data.return_value = {
            "account_id": "act-1", "campaign_id": "c", "adset_id": "s", "ad_id": "a",
            "date_start": "2026-08-01", "date_stop": "2026-08-01", "impressions": "5",
        }
        job.get_result.return_value = [row]

        with self.assertLogs(level="WARNING"):
            rows, error, reports, waits = self._extract(self._failure(2, 1504044), job)

        self.assertIsNone(error)
        self.assertEqual([r["ad_id"] for r in rows], ["a"])
        self.assertEqual((reports, waits), (2, 1))

    def test_a_second_failure_stops_the_window(self):
        second = self._failure(2)
        with self.assertLogs(level="WARNING"):
            _, error, reports, _ = self._extract(self._failure(1), second)

        self.assertIs(error, second)
        self.assertEqual(reports, 2)

    def test_quota_token_and_unknown_failures_are_not_asked_again(self):
        for code in (17, 80004, 190, 200, None):
            with self.subTest(code=code):
                failure = self._failure(code)
                _, error, reports, waits = self._extract(failure)
                self.assertIs(error, failure)
                self.assertEqual((reports, waits), (1, 0))


class InsightsResultPagingTests(unittest.TestCase):
    def _extract(
        self,
        env,
        rows=(),
        report_start_date="2026-08-01",
        report_end_date="2026-08-01",
        fields=("account_id", "date_start", "date_stop", "impressions"),
    ):
        account = Mock()
        job = Mock()
        job.get_result.return_value = rows
        account.get_insights.return_value = job
        resource_state = {}

        with (
            patch.object(facebook_ads_module, "get_ads_account", return_value=account),
            patch.object(facebook_ads_module, "execute_job", return_value=job),
            patch.object(
                facebook_ads_module.dlt.current,
                "resource_state",
                return_value=resource_state,
            ),
            patch.dict(facebook_ads_module.os.environ, env, clear=True),
        ):
            source = facebook_ads_module.facebook_insights_source(
                account_id="act-1",
                access_token="secret",
                fields=fields,
                report_start_date=report_start_date,
                report_end_date=report_end_date,
            )
            extracted = list(source.resources["facebook_insights_act-1"])

        return extracted, job, resource_state

    def test_completed_report_download_defaults_to_100_rows(self):
        _, job, _ = self._extract({})
        self.assertEqual(job.get_result.call_args.kwargs["params"]["limit"], 100)

    def test_completed_report_download_honors_result_page_size_environment(self):
        _, job, _ = self._extract({"FB_INSIGHTS_RESULT_PAGE_SIZE": "25"})
        self.assertEqual(job.get_result.call_args.kwargs["params"]["limit"], 25)

    def test_explicit_window_keeps_rows_on_both_date_boundaries(self):
        def item(date_start):
            row = Mock()
            row.export_all_data.return_value = {
                "account_id": "act-1",
                "campaign_id": "campaign-1",
                "adset_id": "adset-1",
                "ad_id": f"ad-{date_start}",
                "date_start": date_start,
                "date_stop": date_start,
                "impressions": "1",
            }
            return row

        extracted, _, resource_state = self._extract(
            {},
            rows=(item("2026-08-01"), item("2026-08-02")),
            report_end_date="2026-08-02",
        )

        self.assertEqual(
            [row["date_start"] for row in extracted],
            ["2026-08-01", "2026-08-02"],
        )
        self.assertEqual(
            resource_state[INSIGHTS_WINDOW_CHECKPOINT],
            "2026-08-02",
        )

    def test_daily_resource_emits_trial_and_subscription_metrics(self):
        row = Mock()
        row.export_all_data.return_value = {
            "account_id": "act-1",
            "campaign_id": "campaign-1",
            "adset_id": "adset-1",
            "ad_id": "ad-1",
            "date_start": "2026-08-01",
            "date_stop": "2026-08-01",
            "actions": [
                {
                    "action_type": "offsite_conversion.fb_pixel_start_trial",
                    "value": "3",
                },
                {
                    "action_type": "offsite_conversion.fb_pixel_subscribe",
                    "value": "2",
                },
            ],
            "action_values": [
                {
                    "action_type": "offsite_conversion.fb_pixel_start_trial",
                    "value": "15.5",
                },
                {
                    "action_type": "offsite_conversion.fb_pixel_subscribe",
                    "value": "24.75",
                },
            ],
        }

        extracted, _, _ = self._extract(
            {},
            rows=(row,),
            fields=(
                "account_id",
                "date_start",
                "date_stop",
                "actions",
                "action_values",
            ),
        )

        self.assertEqual(extracted[0]["trial_starts"], 3.0)
        self.assertEqual(extracted[0]["trial_start_value"], 15.5)
        self.assertEqual(extracted[0]["subscriptions"], 2.0)
        self.assertEqual(extracted[0]["subscription_value"], 24.75)


class DegradedReportTests(unittest.TestCase):
    def test_zero_clicks_with_positive_cpm_is_a_normal_row_and_is_not_flagged(self):
        # The ordinary production shape: an ad that served impressions and got no
        # clicks legitimately reports clicks=0 while cpm stays positive. 1,946 such
        # rows exist in production, so pairing `clicks` with `cpm` in the predicate
        # would hard-fail normal daily windows and block every load. `cpm` divides
        # impressions, not clicks — keep it paired with `impressions` alone.
        row = {
            "impressions": "5000",
            "clicks": "0",
            "spend": "10",
            "cpm": "2.0",
            "ctr": "0",
        }

        self.assertEqual(degraded_report_rows([row]), [])

    def test_zeroed_counts_alongside_positive_ratios_are_flagged(self):
        row = {
            "ad_id": "120245993092330720",
            "date_start": "2026-10-13",
            "spend": "0",
            "impressions": "0",
            "clicks": "0",
            "ctr": "7.021132",
            "cpc": "1.500291",
            "cpm": "105.337423",
        }

        self.assertEqual(degraded_report_rows([row]), [row])

    def test_genuine_no_delivery_row_is_not_flagged(self):
        row = {
            "ad_id": "ad-1",
            "date_start": "2026-10-13",
            "impressions": "0",
            "clicks": "0",
            "spend": "0",
        }

        self.assertEqual(degraded_report_rows([row]), [])

    def test_healthy_row_is_not_flagged(self):
        row = {
            "impressions": "2085",
            "clicks": "78",
            "spend": "30.06",
            "ctr": "3.741007",
            "cpc": "0.385385",
            "cpm": "14.417266",
        }

        self.assertEqual(degraded_report_rows([row]), [])

    def test_unique_only_merged_row_without_counts_is_not_flagged(self):
        row = {
            "ad_id": "ad-1",
            "date_start": "2026-10-13",
            "reach": "1900",
            "frequency": "1.097368",
        }

        self.assertEqual(degraded_report_rows([row]), [])

    def test_empty_and_non_numeric_values_neither_flag_nor_raise(self):
        row = {"impressions": "", "clicks": None, "ctr": "abc"}

        self.assertEqual(degraded_report_rows([row]), [])

    def test_absent_counts_alongside_positive_ratios_are_not_flagged(self):
        # Only a count Meta actually reported as zero contradicts a ratio. If a
        # caller ever requests the ratios without `impressions`/`clicks`, every
        # row would otherwise look degraded and hard-fail the whole window.
        for row in (
            {"ctr": "7.021132", "cpc": "1.500291", "cpm": "105.337423"},
            {"impressions": None, "clicks": None, "ctr": "7.021132"},
            {"impressions": "", "clicks": "", "cpm": "105.337423"},
        ):
            with self.subTest(row=row):
                self.assertEqual(degraded_report_rows([row]), [])

    def test_zeroed_spend_alongside_a_positive_cost_ratio_is_flagged(self):
        # spend is the column the incident destroyed, and it can be zeroed while
        # the counts survive. Every per-cost ratio divides it.
        row = {
            "impressions": "2085",
            "clicks": "78",
            "spend": "0",
            "ctr": "3.741007",
            "cpm": "14.417266",
        }

        self.assertEqual(degraded_report_rows([row]), [row])

    def test_sub_unit_spend_without_a_positive_cost_ratio_is_not_flagged(self):
        # spend rounds to minor units, so it can legitimately render as "0".
        # Meta derives the ratios from the same rounded value, so they read 0 too.
        row = {"impressions": "5", "clicks": "0", "spend": "0", "cpm": "0", "ctr": "0"}

        self.assertEqual(degraded_report_rows([row]), [])

    def test_zeroed_unique_report_counts_are_flagged(self):
        # reach/unique_clicks arrive from the separate unique-metrics job, which
        # can be degraded independently of the core report.
        zero_reach = {"reach": "0", "frequency": "1.097368", "cpp": "15.83"}
        zero_unique_clicks = {"unique_clicks": "0", "unique_ctr": "3.1"}

        self.assertEqual(degraded_report_rows([zero_reach]), [zero_reach])
        self.assertEqual(
            degraded_report_rows([zero_unique_clicks]), [zero_unique_clicks]
        )

    def test_unique_metrics_missing_is_only_reported_when_delivery_happened(self):
        self.assertFalse(
            unique_metrics_missing_despite_delivery([{"impressions": "0"}])
        )
        self.assertTrue(
            unique_metrics_missing_despite_delivery(
                [{"impressions": "2085", "clicks": "78"}]
            )
        )
        self.assertFalse(
            unique_metrics_missing_despite_delivery(
                [{"impressions": "2085", "reach": "1900"}]
            )
        )


class DegradedInsightsRetryTests(unittest.TestCase):
    @staticmethod
    def _row(ad_id, **metrics):
        row = Mock()
        row.export_all_data.return_value = {
            "account_id": "act-1",
            "campaign_id": "campaign-1",
            "adset_id": "adset-1",
            "ad_id": ad_id,
            "date_start": "2026-08-01",
            "date_stop": "2026-08-01",
            **metrics,
        }
        return row

    def _resource(self, attempts):
        """Build the resource with one ``get_result`` payload per window attempt.

        The default fields carry no unique metrics, so each window attempt makes
        exactly one ``fetch_report`` call and consumes exactly one payload. The
        patches stay open for the whole test so a raising case can be driven too.
        """

        account = Mock()
        job = Mock()
        job.get_result.side_effect = attempts
        account.get_insights.return_value = job
        resource_state = {}

        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(
            patch.object(facebook_ads_module, "get_ads_account", return_value=account)
        )
        stack.enter_context(
            patch.object(facebook_ads_module, "execute_job", return_value=job)
        )
        stack.enter_context(
            patch.object(
                facebook_ads_module.dlt.current,
                "resource_state",
                return_value=resource_state,
            )
        )
        stack.enter_context(patch.dict(facebook_ads_module.os.environ, {}, clear=True))

        source = facebook_ads_module.facebook_insights_source(
            account_id="act-1",
            access_token="secret",
            fields=("account_id", "date_start", "date_stop", "impressions"),
            report_start_date="2026-08-01",
            report_end_date="2026-08-01",
        )
        return source.resources["facebook_insights_act-1"], job, resource_state

    DEGRADED = {
        "spend": "0",
        "impressions": "0",
        "clicks": "0",
        "ctr": "7.021132",
        "cpc": "1.500291",
        "cpm": "105.337423",
    }
    HEALTHY = {
        "spend": "30.06",
        "impressions": "2085",
        "clicks": "78",
        "ctr": "3.741007",
        "cpc": "0.385385",
        "cpm": "14.417266",
    }

    def test_clean_window_is_fetched_once(self):
        # Cheap insurance against an edit that makes every window retry and
        # silently doubles the Meta job cost of every run.
        resource, job, resource_state = self._resource(
            [[self._row("ad-1", **self.HEALTHY)]]
        )

        extracted = list(resource)

        self.assertEqual(len(extracted), 1)
        self.assertEqual(job.get_result.call_count, 1)
        self.assertEqual(resource_state[INSIGHTS_WINDOW_CHECKPOINT], "2026-08-01")

    def test_retry_returning_fewer_rows_is_not_accepted_as_a_recovery(self):
        # An empty or shortened retry was never validated either, so it must not
        # pass as a recovery and move the checkpoint past the window.
        resource, job, resource_state = self._resource(
            [[self._row("ad-1", **self.DEGRADED)], []]
        )

        with self.assertRaises(DegradedInsightsReport):
            list(resource)

        self.assertNotIn(INSIGHTS_WINDOW_CHECKPOINT, resource_state)

    def test_window_degraded_once_is_refetched_and_the_retry_is_loaded(self):
        resource, job, resource_state = self._resource(
            [
                [self._row("ad-1", **self.DEGRADED)],
                [self._row("ad-1", **self.HEALTHY)],
            ]
        )

        with self.assertLogs(level="WARNING") as logs:
            extracted = list(resource)

        self.assertEqual([row["impressions"] for row in extracted], ["2085"])
        self.assertEqual(job.get_result.call_count, 2)
        self.assertEqual(resource_state[INSIGHTS_WINDOW_CHECKPOINT], "2026-08-01")
        self.assertIn("recovered on retry", "\n".join(logs.output))

    def test_window_degraded_on_both_attempts_raises_before_the_checkpoint_moves(self):
        resource, job, resource_state = self._resource(
            [
                [self._row("ad-1", **self.DEGRADED)],
                [self._row("ad-1", **self.DEGRADED)],
            ]
        )

        with self.assertRaises(DegradedInsightsReport):
            list(resource)

        self.assertEqual(job.get_result.call_count, 2)
        self.assertNotIn(INSIGHTS_WINDOW_CHECKPOINT, resource_state)


if __name__ == "__main__":
    unittest.main()
