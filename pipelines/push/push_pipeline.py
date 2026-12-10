import logging
import os
import sys
from typing import Any

import dlt
from dlt.common.normalizers.naming import snake_case

from pipelines.esim.manifest import fetch_manifest, parse_manifest
from pipelines.push.constants import PUSH_COLUMN_HINTS, SUPPORTED_SCHEMA_VERSIONS
from pipelines.push.sources import push_analytics
from utils import load_config

logger = logging.getLogger(__name__)

# Vertical merges crash on tables with lightweight deletes (Code 295; CLAUDE.md,
# Data Loading Patterns), and every dlt merge here issues one.
#
# Deliberately NOT non_replicated_deduplication_window: this table is loaded by
# DELETE + INSERT...SELECT, and a retried merge job re-issues the same INSERT
# after its DELETE removed the first attempt's rows. With the window on,
# ClickHouse may skip that INSERT as a duplicate block: rows lost silently,
# and count() - uniqExact(id) stays 0. Without it the worst case is a visible
# duplicate, which that check catches.
TABLE_SETTINGS = {
    "enable_vertical_merge_algorithm": "0",
}


def parse_push_manifest(raw_datasets: list[dict[str, Any]]) -> list[dict[str, Any]]:
    datasets = parse_manifest(
        raw_datasets,
        hints=PUSH_COLUMN_HINTS,
        hint_min_versions={},
        supported_versions=SUPPORTED_SCHEMA_VERSIONS,
        constants_path="pipelines/push/constants.py",
    )

    ungated = [
        d["name"]
        for d in datasets
        if d["name"] not in SUPPORTED_SCHEMA_VERSIONS or d["name"] not in PUSH_COLUMN_HINTS
    ]
    if ungated:
        raise ValueError(
            f"Push manifest has datasets with no SUPPORTED_SCHEMA_VERSIONS or PUSH_COLUMN_HINTS entry: "
            f"{', '.join(ungated)}. Review them and add an entry in pipelines/push/constants.py."
        )

    columns_by_name = {d["name"]: d["columns"] or {} for d in datasets}
    for raw in raw_datasets:
        if raw.get("available") is not True:
            continue
        name = raw["name"].strip().replace("-", "_")
        columns = columns_by_name[name]
        nullable_fields = raw.get("nullable_fields") or []
        if not isinstance(nullable_fields, list) or not all(
            isinstance(field, str) for field in nullable_fields
        ):
            raise ValueError(f"Dataset '{name}' has invalid 'nullable_fields'.")
        unhinted = [
            field
            for field in nullable_fields
            if columns.get(field, {}).get("nullable") is not True
        ]
        if unhinted:
            raise ValueError(
                f"Dataset '{name}' declares nullable_fields not hinted nullable: "
                f"{', '.join(unhinted)}. Add them to PUSH_COLUMN_HINTS in pipelines/push/constants.py."
            )
    return datasets


def ensure_table_settings(pipeline: dlt.Pipeline, tables: list[str], strict: bool = False) -> None:
    """Apply TABLE_SETTINGS to each merge table that exists.

    Runs before the load as well as after it: a table left by a failed first
    load must get the settings before the next merge issues its DELETE.
    ALTER ... MODIFY SETTING is idempotent and metadata-only, so it is simply
    re-run instead of parsing create_table_query.

    The pre-load call is best effort (strict=False): errors are logged and the
    data still loads. The post-load call is strict: the data is already
    committed, so raising there costs nothing and fails the job, which is what
    alerts Slack - an ERROR log on a green run is read by nobody.
    """
    naming = snake_case.NamingConvention()
    settings = ", ".join(f"{key} = {value}" for key, value in TABLE_SETTINGS.items())
    failed = []
    try:
        with pipeline.sql_client() as client:
            for name in tables:
                name = naming.normalize_table_identifier(name)
                try:
                    database, table = client.make_qualified_table_name_path(name, quote=False)
                    exists = client.execute_sql(
                        "SELECT 1 FROM system.tables WHERE database = %s AND name = %s",
                        database,
                        table,
                    )
                    if not exists:
                        logger.info("Table %s.%s does not exist yet; skipping table settings.", database, table)
                        continue
                    client.execute_sql(
                        f"ALTER TABLE {client.make_qualified_table_name(name)} MODIFY SETTING {settings}"
                    )
                    logger.info("Applied table settings to %s.%s: %s", database, table, settings)
                except Exception:
                    logger.exception("Could not apply push table settings to %s", name)
                    failed.append(name)
    except Exception:
        logger.exception("Could not open ClickHouse to apply push table settings")
        failed = list(tables)

    if failed and strict:
        raise RuntimeError(
            f"Push table settings ({settings}) could not be applied to: {', '.join(failed)}. "
            "Without them vertical merges can crash on lightweight deletes (Code 295)."
        )


def run() -> None:
    if len(sys.argv) < 3 or not sys.argv[2]:
        raise ValueError("Please provide a group name as the second argument.")

    group_name = sys.argv[2]
    config = load_config(group_name, "push")

    logger.info("Running push Analytics Export pipeline for group: %s", group_name)

    raw_datasets = fetch_manifest(
        base_url=config["base_url"], api_key=config["api_key"], label="push"
    )
    datasets = parse_push_manifest(raw_datasets)
    logger.info(
        "Discovered %d datasets: %s",
        len(datasets),
        ", ".join(dataset["name"] for dataset in datasets),
    )

    suffix = os.getenv("PIPELINE_NAME_SUFFIX", "")
    pipeline = dlt.pipeline(
        pipeline_name=f"push_analytics_{group_name}{suffix}",
        destination="clickhouse",
        dataset_name="push",
    )

    merge_tables = [d["name"] for d in datasets if d["write_disposition"] == "merge"]
    ensure_table_settings(pipeline, merge_tables)

    load_info = pipeline.run(
        push_analytics(
            base_url=config["base_url"],
            api_key=config["api_key"],
            datasets=datasets,
        )
    )
    logger.info("Pipeline completed: %s", load_info)

    ensure_table_settings(pipeline, merge_tables, strict=True)


if __name__ == "__main__":
    run()
