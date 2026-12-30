import json
import unittest
from unittest.mock import Mock, patch

from facebook_business.adobjects.ad import Ad
from facebook_business.adobjects.adimage import AdImage
from facebook_business.adobjects.advideo import AdVideo
from facebook_business.exceptions import FacebookRequestError

from pipelines.facebook import creatives
from pipelines.facebook import facebook_ads_pipeline as pipeline
from pipelines.facebook.creative_status import get_partial_resources, reset_partial_resources

STORY = {
    "page_id": "1",
    "link_data": {
        "message": "Fixed text",
        "name": "Fixed title",
        "image_hash": "hash-1",
        "link": "https://example.com",
    },
}
FEED = {
    "bodies": [{"text": "First text", "adlabels": [{"id": "9"}]}, {"text": "Second text"}],
    "titles": [{"text": "First title"}],
    "images": [{"hash": "hash-1"}, {"hash": "hash-2"}, {"hash": "hash-1"}],
    "videos": [{"video_id": "77"}],
    "link_urls": [{"website_url": "https://example.com/de"}],
    "optimization_type": "PLACEMENT",
}


def meta_error(code, subcode=None):
    return FacebookRequestError(
        message="Call was not successful", request_context={}, http_status=400, http_headers={},
        body={"error": {"code": code, "error_subcode": subcode, "message": "refused"}},
    )


class FakeAccount:
    """Answers the two ways the loader asks for ads, with the SDK's own objects."""

    def __init__(self, contents, unreadable=(), page_unreadable=(), error=None):
        self.contents = contents  # {ad id: creative}
        self.unreadable, self.page_unreadable = set(unreadable), set(page_unreadable)
        self.error = error or meta_error(100, 2446211)
        self.lists, self.reads = [], []

    def get_ads(self, fields, params):
        if "filtering" not in params:
            self.lists.append(params)
            return [sdk(Ad, {"id": a, "creative": {"id": c["id"]}}) for a, c in self.contents.items()]
        ids = params["filtering"][0]["value"]
        self.reads.append(ids)
        if self.unreadable.intersection(ids):
            raise self.error
        if "object_story_spec" in fields[1] and self.page_unreadable.intersection(ids):
            raise self.error
        return [sdk(Ad, {"id": a, "creative": dict(self.contents[a])}) for a in ids]


def sdk(kind, data):
    item = kind()
    item.set_data(data)
    return item


def as_asset(item, hints, create_table_variant=False):
    # Without this flag dlt sends every later row of the resource to the asset table too.
    assert create_table_variant
    return "asset", item


def ads(count):
    return {f"ad-{n}": {"id": f"c-{n}", "name": f"Creative {n}"} for n in range(count)}


class AssetTests(unittest.TestCase):
    def assets(self, **creative):
        return [
            (a["asset_type"], a["position"], a["value"])
            for a in creatives.creative_assets({"id": "c-1", **creative})
        ]

    def test_an_ad_with_one_fixed_text_and_image(self):
        self.assertEqual(self.assets(object_story_spec=STORY), [
            ("body", 1, "Fixed text"),
            ("title", 1, "Fixed title"),
            ("image", 1, "hash-1"),
            ("link", 1, "https://example.com"),
        ])

    def test_an_ad_with_several_texts_and_images(self):
        # Most ads are this kind, and the loader before this one stored none of it.
        self.assertEqual(self.assets(object_story_spec={"page_id": "1"}, asset_feed_spec=FEED), [
            ("body", 1, "First text"),
            ("body", 2, "Second text"),
            ("title", 1, "First title"),
            ("image", 1, "hash-1"),
            ("image", 2, "hash-2"),
            ("video", 1, "77"),
            ("link", 1, "https://example.com/de"),
        ])

    def test_a_video_ad(self):
        self.assertEqual(self.assets(object_story_spec={"video_data": {
            "message": "Text", "title": "Title", "link_description": "More", "video_id": "77",
            "image_hash": "cover", "call_to_action": {"value": {"link": "https://example.com"}},
        }}), [
            ("body", 1, "Text"),
            ("title", 1, "Title"),
            ("description", 1, "More"),
            ("video", 1, "77"),
            ("link", 1, "https://example.com"),
        ])

    def test_carousel_cards_count_as_assets(self):
        self.assertEqual(self.assets(object_story_spec={"link_data": {"child_attachments": [
            {"name": "Card 1", "image_hash": "a"}, {"name": "Card 2", "image_hash": "b"},
        ]}}), [
            ("title", 1, "Card 1"), ("title", 2, "Card 2"), ("image", 1, "a"), ("image", 2, "b"),
        ])

    def test_no_content_gives_no_rows(self):
        self.assertEqual(self.assets(), [])


class ReadingTests(unittest.TestCase):
    def read(self, account):
        return [c["id"] for c in creatives._read_creatives(account, list(account.contents))]

    def test_one_unreadable_creative_costs_only_itself(self):
        account = FakeAccount(ads(8), unreadable=["ad-5"])

        with self.assertLogs(level="WARNING") as logs:
            read = self.read(account)

        self.assertEqual(sorted(read), [f"c-{n}" for n in (0, 1, 2, 3, 4, 6, 7)])
        self.assertIn("ad-5", logs.output[0])

    def test_an_ad_on_a_page_out_of_reach_still_gives_its_texts(self):
        account = FakeAccount(ads(2), page_unreadable=["ad-1"])

        self.assertEqual(sorted(self.read(account)), ["c-0", "c-1"])

    def test_quota_token_and_permission_errors_are_not_split_into_more_calls(self):
        for code in (17, 80004, 190, 200):
            account = FakeAccount(ads(4), unreadable=["ad-1"], error=meta_error(code))
            with self.assertRaises(FacebookRequestError):
                self.read(account)
            self.assertEqual(len(account.reads), 1)


class LoadTests(unittest.TestCase):
    def load(self, account, state, now=1_800_000_000):
        with patch.object(creatives, "get_ads_account", return_value=account), \
                patch.object(creatives.dlt.current, "resource_state", return_value=state), \
                patch.object(creatives.time, "time", return_value=now), \
                patch.object(creatives.dlt.mark, "with_hints", side_effect=as_asset):
            items = list(creatives._stream_creatives({"account_id": "1", "token": "t"}, "d1a"))
        return (
            [i for i in items if not isinstance(i, tuple)],
            [i[1] for i in items if isinstance(i, tuple)],
        )

    def test_rows_are_tagged_and_keep_the_whole_feed_as_text(self):
        account = FakeAccount({"ad-1": {"id": "c-1", "object_story_spec": STORY, "asset_feed_spec": FEED}})

        rows, assets = self.load(account, {})

        self.assertEqual((rows[0]["account_id"], rows[0]["managing_system"]), ("1", "d1a"))
        self.assertEqual(json.loads(rows[0]["asset_feed_spec"]), FEED)
        self.assertEqual(rows[0]["object_story_spec"], STORY)
        self.assertEqual(
            {(a["creative_id"], a["account_id"], a["managing_system"]) for a in assets},
            {("c-1", "1", "d1a")},
        )

    def test_the_first_run_reads_everything_and_later_runs_what_changed_since(self):
        account, state = FakeAccount(ads(1)), {"accounts": {"1": {"fingerprints": {}}}}

        self.load(account, state)
        self.load(account, state, now=1_800_100_000)

        self.assertNotIn("updated_since", account.lists[0])
        self.assertEqual(account.lists[1]["updated_since"], 1_800_000_000 - 86_400)
        self.assertEqual(state, {"loaded_until": {"1": 1_800_100_000}})

    def test_archived_ads_are_asked_for(self):
        account = FakeAccount(ads(1))
        self.load(account, {})
        self.assertIn("ARCHIVED", account.lists[0]["effective_status"])

    def test_a_throttled_account_starts_over_next_time(self):
        account, state = FakeAccount(ads(1), unreadable=["ad-0"], error=meta_error(17)), {}

        with self.assertRaises(FacebookRequestError):
            self.load(account, state)

        self.assertEqual(state["loaded_until"], {})

    def test_an_outage_at_meta_does_not_mark_creatives_as_loaded(self):
        for code in (1, 2):
            account, state = FakeAccount(ads(4), unreadable=["ad-2"], error=meta_error(code)), {}
            with self.assertRaises(FacebookRequestError):
                self.load(account, state)
            self.assertEqual(state["loaded_until"], {})

    def test_a_creative_that_two_ads_share_is_read_once(self):
        account = FakeAccount({"ad-1": {"id": "c-1"}, "ad-2": {"id": "c-1"}})
        rows, _ = self.load(account, {})
        self.assertEqual([r["id"] for r in rows], ["c-1"])

    def test_media_rows(self):
        account = Mock()
        account.get_ad_images.return_value = [sdk(AdImage, {
            "hash": "h", "name": "a.jpg", "permalink_url": "https://x", "original_width": 1080,
            "original_height": 1350, "created_time": "2026-12-29T19:28:38+0400"})]
        account.get_ad_videos.return_value = [sdk(AdVideo, {
            "id": "77", "title": "b.mp4", "permalink_url": "/1/videos/77/", "length": 13.8,
            "created_time": "2026-12-28T07:13:19+0000"})]
        with patch.object(creatives, "get_ads_account", return_value=account):
            image, video = creatives._stream_media({"account_id": "1", "token": "t"}, "d1a")

        self.assertEqual((image["media_type"], image["media_id"], image["width"]), ("image", "h", 1080))
        self.assertEqual(video["link"], "https://www.facebook.com/1/videos/77/")
        self.assertEqual(video["length_seconds"], 13.8)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        reset_partial_resources()
        self.addCleanup(reset_partial_resources)

    def run_group(self, group, accounts, structural):
        env = {
            "GITHUB_ACTIONS": "true", "CI": "true", "GITHUB_RUN_ID": "1",
            "GITHUB_REPOSITORY": "example/connector", "RUNNER_NAME": "r",
        }
        rates = Mock()
        rates.resolved_rates.return_value = []
        with patch.object(pipeline.sys, "argv", ["main.py", "facebook", group]), \
                patch.dict(pipeline.os.environ, env, clear=True), \
                patch.object(pipeline, "get_for_group", return_value=({"token": "t"}, accounts)), \
                patch.object(pipeline, "clickhouse_destination"), \
                patch.object(pipeline.dlt, "pipeline") as created, \
                patch.object(pipeline, "AedRateProvider", return_value=rates), \
                patch.object(pipeline, "run_insights_isolated"), \
                patch.object(pipeline, "run_structural_resources", side_effect=structural):
            self.pipe = created.return_value
            pipeline.run()

    def test_only_the_listed_systems_load_creatives(self):
        for group, expected in (("d1", True), ("d1c", True), ("d2a", False), ("m4b", False)):
            loaded = []
            self.run_group(group, ["1"], lambda p, resources, creds, g: loaded.append(resources))
            self.assertEqual(creatives.creative_sources in loaded, expected, group)

    def test_failing_creatives_cost_nothing_else_but_fail_the_run(self):
        loaded = []

        def structural(p, resources, creds, group):
            if resources is creatives.creative_sources:
                loaded.append(creds[0]["account_id"])
                if creds[0]["account_id"] == "1":
                    raise meta_error(200)

        with self.assertLogs(level="ERROR"), self.assertRaisesRegex(RuntimeError, "ad_creatives: 1"):
            self.run_group("d1a", ["1", "2"], structural)

        self.assertEqual(loaded, ["1", "2"])
        self.assertEqual(get_partial_resources(), {"ad_creatives": ("1",)})
        self.pipe.drop.assert_called_once_with()  # or account 2 would only finish 1's load


if __name__ == "__main__":
    unittest.main()
