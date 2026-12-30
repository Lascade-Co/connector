import datetime
import json
import logging
import os
import string
import sys
import tomllib as toml  # noqa
from pathlib import Path
from typing import Any, Dict, List


def enforce_local_facebook_group(group_name: str) -> None:
    """Allow local Facebook API runs only for the designated test group."""
    is_github_runner = (
        os.getenv("GITHUB_ACTIONS", "").casefold() == "true"
        and os.getenv("CI", "").casefold() == "true"
        and (os.getenv("GITHUB_RUN_ID") or "").isdigit()
        and bool(os.getenv("GITHUB_REPOSITORY"))
        and bool(os.getenv("RUNNER_NAME"))
    )
    if is_github_runner:
        return

    if group_name != "d1c":
        raise SystemExit(
            "Local Facebook ETL execution is restricted to group 'd1c'; "
            f"received {group_name!r}. Other groups may run only in GitHub Actions."
        )


def load_config(group: str, platform: str) -> Dict[str, Any]:
    """
    Load configuration for a group from secrets/<platform>.json.
    Unlike get_for_group, does not assume account_ids exists.
    """
    if Path("secrets").exists():
        secrets_path = Path("secrets") / f"{platform}.json"
    else:
        secrets_path = Path(f"{platform}.json")

    if not secrets_path.exists():
        raise SystemExit(f"Cannot find secrets file at {secrets_path!s}")

    with secrets_path.open("r") as fh:
        data = json.load(fh)

    if group not in data:
        raise SystemExit(f"Group '{group}' not found in {platform} secrets file.")

    return data[group]


def get_for_group(group: str, platform: str) -> tuple[Dict[str, str], List[str | Dict[str, str]]]:
    """
    Get configuration and account IDs for a specific group and platform.

    Returns:
        For facebook/google: (group_config, list of account ID strings)
        For google_play/app_store: (group_config, list of app config dicts)
    """
    config = load_config(group, platform)
    accounts_ids = config["account_ids"]

    if platform in ("google_play", "app_store"):
        return config, accounts_ids
    return config, [str(aid) for aid in accounts_ids]


def managing_system(group: str) -> str:
    """The system a group belongs to: shards such as d1a and d1b are both d1."""
    return group.rstrip(string.ascii_lowercase)


def discard_failed_load(pipeline) -> None:
    """Take a pipeline back to what the destination holds, after a run that failed.

    dlt keeps a load that failed, and the next `run` finishes that one and ignores the data
    it was given. `drop_pending_packages` is not enough: it keeps the state, so a checkpoint
    would move past rows that never loaded.
    """
    pipeline.drop()
    pipeline.sync_destination()


def get(dictionary: Dict[str, Any], *keys: str | int, default: Any = None) -> Any:
    """
    Get a value from a nested dictionary using a list of keys.
    If the key is not found, return the default value.
    """
    for key in keys:
        try:
            dictionary = dictionary[key]
        except (KeyError, TypeError, IndexError):
            return default
    return dictionary


def setup_logging():
    """
    Set up logging for the pipeline.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(levelname)s │ %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)]
    )


def date_key_from_ga4(dim_date: Any | None) -> str | None:
    """
    Normalize GA4 date dimension to ISO date string YYYY-MM-DD.
    GA4 "date" is typically 'YYYYMMDD'. If already 'YYYY-MM-DD', return as-is.
    Returns None if input is None or malformed.
    """
    if dim_date is None:
        return None
    # Handle datetime/date inputs directly
    if isinstance(dim_date, datetime.datetime):
        return dim_date.date().isoformat()
    if isinstance(dim_date, datetime.date):
        return dim_date.isoformat()
    # Fallback to string handling
    s = str(dim_date).strip()
    if not s:
        return None
    if '-' in s:
        # assume already ISO date
        return s
    if len(s) == 8 and s.isdigit():
        return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"
    # Fallback: return original string; downstream may coerce/validate
    return s


essentially_iso_lengths = {10}


def date_key_from_play(date_str: Any | None) -> str | None:
    """
    Normalize Google Play CSV Date to ISO date string YYYY-MM-DD.
    Input is usually already 'YYYY-MM-DD'; return None if missing/empty.
    """
    if date_str is None:
        return None
    if isinstance(date_str, datetime.datetime):
        return date_str.date().isoformat()
    if isinstance(date_str, datetime.date):
        return date_str.isoformat()
    s = str(date_str).strip()
    if not s:
        return None
    return s
