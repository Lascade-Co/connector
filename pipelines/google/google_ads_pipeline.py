import logging
import os

import dlt
import sys

from dlt.sources.credentials import GcpOAuthCredentials

from google_ads import get_client
from pipelines.google.change_tracking import run_change_tracking
from pipelines.google.detail_metrics import run_detail_metrics
from pipelines.google.sources import all_sources, customer_clients, get_days_back
from utils import get_for_group

# Sources whose query carries no date range, so they take no days_back argument
SOURCES_WITHOUT_DATE_RANGE = {"campaign_budgets"}


def run():
    if len(sys.argv) < 2 or not sys.argv[2]:
        raise ValueError("Please provide a group name as the second argument.")

    group_name = sys.argv[2]
    group, accounts = get_for_group(group_name, "google")

    logging.info(f"Running Google Ads pipeline for group: {group_name}")
    logging.info(f"Pulling accounts: {', '.join(accounts)}")

    # Check for backfill mode
    days_back = get_days_back()
    backfill_days_env = os.getenv("GOOGLE_BACKFILL_DAYS")
    if backfill_days_env:
        logging.info(f"Backfill mode: pulling {days_back} days of data")

    client = get_client(
        GcpOAuthCredentials(
            client_id=group["client_id"],
            client_secret=group["client_secret"],
            refresh_token=group["refresh_token"],
            project_id=group["project_id"]),
        group["dev_token"],
        group["email"],
        group["login_customer_id"]
    )

    # Support custom pipeline name suffix for backfill runs
    pipeline_suffix = os.getenv("PIPELINE_NAME_SUFFIX", "")
    pipeline_name = f"google_ads_{group_name}{pipeline_suffix}"

    pipe = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="clickhouse",
        dataset_name="google",
    )
    sources = [customer_clients(client=client, mcc_id=group["login_customer_id"], group_name=group_name)]
    for customer_id in accounts:
        for source_func in all_sources:
            if source_func.__name__ in SOURCES_WITHOUT_DATE_RANGE:
                sources.append(source_func(client=client, customer_id=customer_id, group_name=group_name))
            else:
                sources.append(source_func(client=client, customer_id=customer_id, group_name=group_name, days_back=days_back))
    pipe.run(sources)
    # Separate and last, so that these can never cost us the day's spend, or each other.
    failures = []
    for load in (
        lambda: run_change_tracking(pipe, client, accounts, group_name),
        lambda: run_detail_metrics(pipe, client, accounts, group_name, days_back),
    ):
        try:
            load()
        except RuntimeError as exc:
            failures.append(str(exc))
    if failures:
        raise RuntimeError(" ".join(failures))
