import unittest
from unittest.mock import patch

from google.ads.googleads.v24.services.types.google_ads_service import GoogleAdsRow

from pipelines.google import detail_metrics, google_ads_pipeline
from pipelines.google.backfill import METRIC_SOURCES

ACCOUNT = 1234567890


# Real API messages: the code depends on how they tell "not sent" from 0.
def _row(cost=5_000_000, channel="SEARCH"):
    row = GoogleAdsRow()
    row.segments.date = "2026-12-27"
    row.customer.id = ACCOUNT
    row.customer.descriptive_name = "Example"
    row.campaign.id = 7
    row.campaign.name = "Example campaign"
    row.campaign.advertising_channel_type = channel
    row.metrics.cost_micros = cost
    row.metrics.impressions = 100
    row.metrics.clicks = 4
    row.metrics.conversions = 1.5
    row.metrics.conversions_value = 6.25
    return row


IDENTITY = {
    "date": "2026-12-27",
    "account_id": ACCOUNT,
    "account_name": "Example",
    "managing_system": "d1",
    "campaign_id": 7,
    "campaign_name": "Example campaign",
}
RESULTS = {
    "cost_micros": 5_000_000,
    "impressions": 100,
    "clicks": 4,
    "conversions_by_click_date": 1.5,
    "conversions_value_by_click_date": 6.25,
}


def _load(source, answers, **kwargs):
    """answers: {text in the query: rows}"""
    queries = []

    def run_query(client, customer_id, query):
        queries.append(query)
        return iter(next(rows for text, rows in answers.items() if text in query))

    with patch.object(detail_metrics, "run_query", side_effect=run_query):
        rows = list(source(client=None, customer_id=str(ACCOUNT), group_name="d1", **kwargs))
    return rows, queries


class ImpressionShareTests(unittest.TestCase):
    def test_a_share_google_did_not_send_is_null_and_a_real_zero_stays_zero(self):
        row = _row()
        row.metrics.search_impression_share = 0.0999
        row.metrics.search_budget_lost_impression_share = 0
        row.metrics.average_target_roas = 1.5
        row.metrics.average_target_cpa_micros = 0

        rows, _ = _load(detail_metrics.impression_share, {"FROM campaign": [row]})

        self.assertEqual(rows[0]["search_impression_share"], 0.0999)
        self.assertEqual(rows[0]["search_budget_lost_impression_share"], 0)
        self.assertIsNone(rows[0]["content_impression_share"])
        self.assertEqual((rows[0]["average_target_roas"], rows[0]["average_target_cpa"]), (1.5, None))


class CountryTests(unittest.TestCase):
    def test_adds_up_googles_split_by_targeting_and_names_the_country(self):
        targeted, elsewhere, unknown = _row(), _row(cost=1_000_000), _row(cost=2_000_000)
        targeted.user_location_view.country_criterion_id = 2840
        elsewhere.user_location_view.country_criterion_id = 2840
        unknown.user_location_view.country_criterion_id = 0
        us = GoogleAdsRow()
        us.geo_target_constant.id = 2840
        us.geo_target_constant.country_code = "US"
        us.geo_target_constant.name = "United States"

        rows, _ = _load(detail_metrics.country_metrics, {
            "FROM geo_target_constant": [us],
            "FROM user_location_view": [targeted, elsewhere, unknown],
        })

        self.assertEqual(rows[0], {
            **IDENTITY,
            "advertising_channel_type": "SEARCH",
            "country_id": 2840,
            "country_code": "US",
            "country_name": "United States",
            "cost_micros": 6_000_000,
            "impressions": 200,
            "clicks": 8,
            "conversions_by_click_date": 3.0,
            "conversions_value_by_click_date": 12.5,
        })
        self.assertEqual((rows[1]["country_id"], rows[1]["country_code"]), (0, None))
        self.assertEqual(sum(r["cost_micros"] for r in rows), 8_000_000)


class DeviceTests(unittest.TestCase):
    def test_maps_every_field(self):
        row = _row(channel="PERFORMANCE_MAX")
        row.segments.device = "MOBILE"

        rows, _ = _load(detail_metrics.device_metrics, {"FROM campaign": [row]})

        self.assertEqual(rows, [{
            **IDENTITY, "advertising_channel_type": "PERFORMANCE_MAX", "device": "MOBILE", **RESULTS,
        }])


class KeywordTests(unittest.TestCase):
    def test_maps_every_field(self):
        row = _row()
        row.ad_group.id, row.ad_group.name = 2, "Group"
        row.ad_group_criterion.criterion_id = 3
        row.ad_group_criterion.keyword.text = "cheap hotels"
        row.ad_group_criterion.keyword.match_type = "BROAD"
        row.ad_group_criterion.status = "ENABLED"
        row.metrics.search_impression_share = 0.25
        row.metrics.historical_quality_score = 8
        row.metrics.historical_search_predicted_ctr = "ABOVE_AVERAGE"

        rows, _ = _load(detail_metrics.keyword_metrics, {"FROM keyword_view": [row]})

        self.assertEqual(rows, [{
            **IDENTITY,
            "ad_group_id": 2,
            "ad_group_name": "Group",
            "keyword_id": 3,
            "keyword": "cheap hotels",
            "match_type": "BROAD",
            "keyword_status": "ENABLED",
            **RESULTS,
            "search_impression_share": 0.25,
            "search_rank_lost_impression_share": None,
            "quality_score": 8,
            "expected_click_rate": "ABOVE_AVERAGE",
            "ad_relevance": None,
            "landing_page_experience": None,
        }])

    def test_a_keyword_without_a_score_has_none_and_not_zero(self):
        rows, _ = _load(detail_metrics.keyword_metrics, {"FROM keyword_view": [_row()]})
        self.assertIsNone(rows[0]["quality_score"])


class SearchTermTests(unittest.TestCase):
    def test_terms_of_keywords_and_of_performance_max(self):
        term = _row()
        term.ad_group.id, term.ad_group.name = 2, "Group"
        term.search_term_view.search_term = "1 bedroom airbnb"
        term.search_term_view.status = "NONE"
        term.segments.keyword.ad_group_criterion = f"customers/{ACCOUNT}/adGroupCriteria/2~3"
        term.segments.keyword.info.text = "cheap hotels"
        term.segments.keyword.info.match_type = "BROAD"
        term.segments.search_term_match_type = "BROAD"
        pmax = _row()
        pmax.campaign_search_term_view.search_term = "hotel paris"
        pmax.segments.search_term_targeting_status = "EXCLUDED"

        rows, queries = _load(detail_metrics.search_term_metrics, {
            "FROM search_term_view": [term], "FROM campaign_search_term_view": [pmax],
        })

        self.assertEqual(rows[0], {
            **IDENTITY,
            "ad_group_id": 2,
            "ad_group_name": "Group",
            "search_term": "1 bedroom airbnb",
            "term_status": "NONE",
            "term_match_type": "BROAD",
            "keyword_id": 3,
            "keyword": "cheap hotels",
            "keyword_match_type": "BROAD",
            **RESULTS,
        })
        self.assertEqual(
            (rows[1]["search_term"], rows[1]["term_status"], rows[1]["keyword_id"]),
            ("hotel paris", "EXCLUDED", None),
        )
        self.assertEqual(rows[0].keys(), rows[1].keys())
        for query in queries:
            self.assertIn("metrics.clicks > 0", query)


class LoadingTests(unittest.TestCase):
    def test_every_run_replaces_whole_days_and_drops_no_row(self):
        for source in detail_metrics.detail_sources:
            table = source.compute_table_schema()
            columns = table["columns"]
            self.assertEqual(table["write_disposition"], "merge")
            self.assertEqual({c for c in columns if columns[c].get("merge_key")}, {"account_id", "date"})
            self.assertFalse([c for c in columns if columns[c].get("primary_key")])
            self.assertEqual(columns["date"]["data_type"], "date")

    def test_the_date_range_of_a_backfill_reaches_google(self):
        for source in detail_metrics.detail_sources:
            self.assertIn(source, METRIC_SOURCES)
            _, queries = _load(source, {"": []}, start_date="2026-09-01", end_date="2026-09-30")
            self.assertIn("BETWEEN '2026-09-01' AND '2026-09-30'", queries[-1])

    def test_failing_change_tracking_does_not_stop_the_detail_metrics(self):
        group = dict.fromkeys((
            "client_id", "client_secret", "refresh_token", "project_id", "dev_token", "email", "login_customer_id"), "x")
        with patch.object(google_ads_pipeline.sys, "argv", ["main.py", "google", "d1"]), \
                patch.object(google_ads_pipeline, "get_for_group", return_value=(group, ["1"])), \
                patch.object(google_ads_pipeline, "get_client"), \
                patch.object(google_ads_pipeline.dlt, "pipeline"), \
                patch.object(google_ads_pipeline, "run_change_tracking", side_effect=RuntimeError("changes broke")), \
                patch.object(google_ads_pipeline, "run_detail_metrics") as detail, \
                self.assertRaisesRegex(RuntimeError, "changes broke"):
            google_ads_pipeline.run()

        detail.assert_called_once()


if __name__ == "__main__":
    unittest.main()
