"""Loads that must not cost the day's spend or another account's data when they fail."""

import logging
from collections.abc import Callable

import dlt

from utils import discard_failed_load

# The two settings every merge table here needs (see CLAUDE.md, "Data Loading
# Patterns"), applied when dlt creates the table instead of by a later ALTER.
MERGE_TABLE_SETTINGS = {
    "enable_vertical_merge_algorithm": 0,
    "non_replicated_deduplication_window": 1000,
}


def load_per_account(
        pipe: dlt.Pipeline,
        accounts: list[str],
        resources: Callable[[str], list],
        what: str,
) -> None:
    """Load every account, then fail the run if any of them could not be loaded."""
    failed = []
    for customer_id in accounts:
        try:
            pipe.run(resources(customer_id))
        except Exception:
            logging.exception(f"Google Ads {what} failed for account {customer_id}")
            failed.append(customer_id)
            discard_failed_load(pipe)
    if failed:
        raise RuntimeError(
            f"Google Ads {what} failed for {len(failed)} of {len(accounts)} accounts: "
            f"{', '.join(failed)}. Spend was loaded. The next good run reads the last 30 days "
            f"again, so nothing is lost until then."
        )
