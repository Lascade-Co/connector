"""What each ad shows: its texts, images, videos and links.

Content is read through the ads that use it. That skips the many creatives no ad uses, and
one request covers 50 ads. Most ads keep their texts and images in ``asset_feed_spec``
(several texts, or an image per placement) and only the rest in ``object_story_spec``.
"""

from __future__ import annotations

import itertools
import json
import logging
import string
import time
from collections.abc import Iterator
from typing import Any

import dlt
from dlt.common.typing import DictStrAny, TDataItem
from dlt.destinations.adapters import clickhouse_adapter
from facebook_business.exceptions import FacebookRequestError

from facebook_ads.helpers import get_ads_account, get_data_chunked
from pipelines.facebook.creative_status import mark_partial_creative_account, mark_partial_resource
from pipelines.facebook.rate_limit import stream_with_rate_limit_guard

# Systems whose creatives load. D2's creative reads failed every day until they were turned
# off on 2026-10-19, so D1 goes first. Add a system here to load its creatives too.
CREATIVE_SYSTEMS = ("d1",)

CREATIVE_FIELDS = (
    "id",
    "name",
    "status",
    "thumbnail_url",
    "object_story_spec",
    "asset_feed_spec",
    "effective_object_story_id",
    "call_to_action_type",
    "object_type",
    "url_tags",
    "product_set_id",
)
# Everything but DELETED. Meta leaves out archived ads unless asked, and those have spend too.
AD_STATUSES = (
    "ACTIVE",
    "PAUSED",
    "CAMPAIGN_PAUSED",
    "ADSET_PAUSED",
    "ARCHIVED",
    "DISAPPROVED",
    "PENDING_REVIEW",
    "PREAPPROVED",
    "PENDING_BILLING_INFO",
    "IN_PROCESS",
    "WITH_ISSUES",
)
LIST_PAGE_SIZE = 500
ADS_PER_REQUEST = 50
# Ads updated while the previous run was reading are read again.
OVERLAP_SECONDS = 86_400

# Meta's codes for a request, not a token or a permission, that it cannot answer. Only these
# are worth asking again for fewer ads.
_UNREADABLE_CODES = frozenset((1, 2, 100))
# The only one of them that is about the creative itself. The others can pass by themselves.
_UNREADABLE_CREATIVE_CODE = 100

# The two settings every merge table here needs (see CLAUDE.md, "Data Loading Patterns").
MERGE_TABLE_SETTINGS = {
    "enable_vertical_merge_algorithm": 0,
    "non_replicated_deduplication_window": 1000,
}


def loads_creatives(group_name: str) -> bool:
    """Shards such as d1a belong to the system d1."""
    return group_name.rstrip(string.ascii_lowercase) in CREATIVE_SYSTEMS


# ---------------------------------------------------------------------------
# READING
# ---------------------------------------------------------------------------


def _ads_with_new_content(account: Any, updated_since: int | None) -> dict[str, str]:
    """One ad for each creative, as {creative id: ad id}."""
    params = {} if updated_since is None else {"updated_since": updated_since}
    ads = {}
    for chunk in get_data_chunked(
        account.get_ads, ("id", "creative"), AD_STATUSES, LIST_PAGE_SIZE, params
    ):
        for ad in chunk:
            creative_id = (ad.get("creative") or {}).get("id")
            if creative_id:
                ads.setdefault(creative_id, ad["id"])
    return ads


def _read_creatives(
    account: Any, ad_ids: list[str], fields: tuple[str, ...] = CREATIVE_FIELDS
) -> Iterator[DictStrAny]:
    """Read the creatives of some ads, and go on without the ones Meta cannot read.

    One unreadable creative fails the whole request, so a failed request is halved until
    the bad creative stands alone.
    """
    try:
        ads = [
            ad
            for chunk in get_data_chunked(
                account.get_ads,
                ("id", f"creative{{{','.join(fields)}}}"),
                AD_STATUSES,
                ADS_PER_REQUEST,
                {"filtering": [{"field": "ad.id", "operator": "IN", "value": ad_ids}]},
            )
            for ad in chunk
        ]
    except FacebookRequestError as exc:
        if exc.api_error_code() not in _UNREADABLE_CODES:
            raise
        if len(ad_ids) > 1:
            half = len(ad_ids) // 2
            yield from _read_creatives(account, ad_ids[:half], fields)
            yield from _read_creatives(account, ad_ids[half:], fields)
        elif exc.api_error_code() != _UNREADABLE_CREATIVE_CODE:
            # An outage at Meta, not this creative. Skipping it would mark it as loaded.
            raise
        elif "object_story_spec" in fields:
            # Meta refuses this field when the token has no access to the ad's page.
            yield from _read_creatives(
                account, ad_ids, tuple(f for f in fields if f != "object_story_spec")
            )
        else:
            logging.warning(
                "Meta cannot read the creative of ad %s (code %s, subcode %s); skipping it",
                ad_ids[0],
                exc.api_error_code(),
                exc.api_error_subcode(),
            )
        return
    for ad in ads:
        if ad.get("creative"):
            yield ad["creative"]


# ---------------------------------------------------------------------------
# SHAPING
# ---------------------------------------------------------------------------


def _story_assets(story: DictStrAny) -> Iterator[tuple[str, Any]]:
    """Assets of an ad with one fixed text and image or video."""
    link = story.get("link_data") or {}
    video = story.get("video_data") or {}
    photo = story.get("photo_data") or {}
    template = story.get("template_data") or {}

    yield "body", link.get("message")
    yield "title", link.get("name")
    yield "description", link.get("description")
    yield "image", link.get("image_hash")
    yield "link", link.get("link")

    yield "body", video.get("message")
    yield "title", video.get("title")
    yield "description", video.get("link_description")
    yield "video", video.get("video_id")
    yield "link", ((video.get("call_to_action") or {}).get("value") or {}).get("link")

    yield "body", photo.get("caption")
    yield "image", photo.get("image_hash")

    yield "body", template.get("message")
    yield "title", template.get("name")
    yield "description", template.get("description")
    yield "link", template.get("link")

    for card in (link.get("child_attachments") or []) + (template.get("child_attachments") or []):
        yield "title", card.get("name")
        yield "description", card.get("description")
        yield "image", card.get("image_hash")
        yield "video", card.get("video_id")
        yield "link", card.get("link")


# asset_feed_spec list -> (asset type, key that holds the asset)
_FEED_ASSETS = {
    "bodies": ("body", "text"),
    "titles": ("title", "text"),
    "descriptions": ("description", "text"),
    "images": ("image", "hash"),
    "videos": ("video", "video_id"),
    "link_urls": ("link", "website_url"),
}


def creative_assets(creative: DictStrAny) -> list[DictStrAny]:
    """One row per distinct text, image, video and link of a creative, wherever Meta put it."""
    feed = creative.get("asset_feed_spec") or {}
    found = itertools.chain(
        _story_assets(creative.get("object_story_spec") or {}),
        (
            (asset_type, asset.get(key))
            for name, (asset_type, key) in _FEED_ASSETS.items()
            for asset in feed.get(name) or []
        ),
    )
    values: dict[str, list[str]] = {}
    for asset_type, value in found:
        if value and value not in values.setdefault(asset_type, []):
            values[asset_type].append(value)
    return [
        {"creative_id": creative["id"], "asset_type": asset_type, "position": position, "value": value}
        for asset_type, of_type in values.items()
        for position, value in enumerate(of_type, start=1)
    ]


# A second table of the same resource, so that a creative and its assets load together.
# Merging on creative_id drops assets that a creative no longer has.
_ASSET_TABLE = dlt.mark.make_hints(
    table_name="ad_creative_assets",
    write_disposition="merge",
    primary_key=["creative_id", "asset_type", "position"],
    merge_key="creative_id",
    columns={"position": {"data_type": "bigint"}, "value": {"data_type": "text"}},
    additional_table_hints={"x-clickhouse-settings": MERGE_TABLE_SETTINGS},
)


def _stream_creatives(cred: dict[str, str], group_name: str) -> Iterator[TDataItem]:
    account_id = cred["account_id"]
    account = get_ads_account(account_id, cred["token"], 300, None)
    # Written only once the account is through, so a throttled one starts over next time.
    state = dlt.current.resource_state()
    state.pop("accounts", None)  # one fingerprint per creative, from the loader before this one
    loaded_until = state.setdefault("loaded_until", {})
    started = int(time.time())
    previous = loaded_until.get(account_id)

    ads = _ads_with_new_content(account, previous and previous - OVERLAP_SECONDS)
    logging.info("ad_creatives account=%s creatives to read=%d", account_id, len(ads))

    read = 0
    for ad_ids in itertools.batched(ads.values(), ADS_PER_REQUEST):
        for creative in _read_creatives(account, list(ad_ids)):
            read += 1
            tags = {"account_id": account_id, "managing_system": group_name}
            for asset in creative_assets(creative):
                yield dlt.mark.with_hints(
                    {**asset, **tags}, _ASSET_TABLE, create_table_variant=True
                )
            feed = creative.pop("asset_feed_spec", None)
            yield {
                **creative,
                # Whole and as text: dlt would make a dozen child tables of it.
                "asset_feed_spec": json.dumps(feed, ensure_ascii=False) if feed else None,
                **tags,
            }
    if read < len(ads):
        logging.warning(
            "ad_creatives account=%s: Meta returned %d of %d creatives", account_id, read, len(ads)
        )
    loaded_until[account_id] = started


@dlt.resource(
    name="ad_creatives",
    primary_key="id",
    write_disposition="merge",
    columns={"asset_feed_spec": {"data_type": "text"}},
)
def creatives_all(accounts, group_name: str):
    yield from stream_with_rate_limit_guard(
        accounts,
        group_name,
        _stream_creatives,
        resource_name="ad_creatives",
        on_partial=mark_partial_creative_account,
    )


def _stream_media(cred: dict[str, str], group_name: str) -> Iterator[TDataItem]:
    account_id = cred["account_id"]
    account = get_ads_account(account_id, cred["token"], 300, None)
    tags = {"account_id": account_id, "managing_system": group_name}

    for chunk in get_data_chunked(
        account.get_ad_images,
        ("hash", "name", "permalink_url", "original_width", "original_height", "created_time"),
        None,
        LIST_PAGE_SIZE,
    ):
        for image in chunk:
            yield {
                "media_type": "image",
                "media_id": image["hash"],
                "name": image.get("name"),
                "link": image.get("permalink_url"),
                "width": image.get("original_width"),
                "height": image.get("original_height"),
                "created_time": image.get("created_time"),
                **tags,
            }
    for chunk in get_data_chunked(
        account.get_ad_videos,
        ("id", "title", "permalink_url", "length", "created_time"),
        None,
        LIST_PAGE_SIZE,
    ):
        for video in chunk:
            path = video.get("permalink_url")
            yield {
                "media_type": "video",
                "media_id": video["id"],
                "name": video.get("title"),
                "link": f"https://www.facebook.com{path}" if path else None,
                "length_seconds": video.get("length"),
                "created_time": video.get("created_time"),
                **tags,
            }


@dlt.resource(
    name="ad_media",
    primary_key=["account_id", "media_type", "media_id"],
    write_disposition="merge",
    columns={
        "width": {"data_type": "bigint"},
        "height": {"data_type": "bigint"},
        "length_seconds": {"data_type": "double"},
        "created_time": {"data_type": "timestamp"},
    },
)
def media_all(accounts, group_name: str):
    """File names and links of the account's images and videos, for the ids in the assets."""
    yield from stream_with_rate_limit_guard(
        accounts,
        group_name,
        _stream_media,
        resource_name="ad_media",
        on_partial=lambda account_id: mark_partial_resource("ad_media", account_id),
    )


clickhouse_adapter(media_all, settings=MERGE_TABLE_SETTINGS)

creative_sources = [creatives_all, media_all]
