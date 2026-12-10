# Every backend field is typed here, before the first load (dlt never retypes a
# column): only the backend's nullable_fields are nullable, timestamps are ISO
# strings, and text fields that are often "" stay non-null.
#
# dedup_sort on updated_at matters: a long run (the first backfill above all)
# can fetch two versions of one push, because a row is exported again whenever
# it changes. dlt's merge keeps an arbitrary one of them unless told to keep the
# newest, and a settled row is never fetched again.
PUSH_COLUMN_HINTS = {
    "push_sends": {
        "id": {"data_type": "bigint", "nullable": False},
        "push_app_code": {"data_type": "text", "nullable": False},
        "brand_code": {"data_type": "text", "nullable": False},
        "platform": {"data_type": "text", "nullable": False},
        "name": {"data_type": "text", "nullable": False},
        "triggered_by": {"data_type": "text", "nullable": False},
        "campaign_id": {"data_type": "text", "nullable": False},
        "campaign_shard": {"data_type": "bigint", "nullable": True},
        "status": {"data_type": "text", "nullable": False},
        "success_count": {"data_type": "bigint", "nullable": False},
        "failure_count": {"data_type": "bigint", "nullable": False},
        "open_count": {"data_type": "bigint", "nullable": False},
        "recipient_open_count": {"data_type": "bigint", "nullable": False},
        "created_at": {"data_type": "timestamp", "nullable": False},
        "scheduled_for": {"data_type": "timestamp", "nullable": True},
        "sent_at": {"data_type": "timestamp", "nullable": False},
        "updated_at": {"data_type": "timestamp", "nullable": False, "dedup_sort": "desc"},
    },
}

# Reviewed backend schema versions; gated on MAJOR like esim (see
# pipelines/esim/constants.py SUPPORTED_SCHEMA_VERSIONS). Every push dataset
# must have an entry here.
SUPPORTED_SCHEMA_VERSIONS = {
    "push_sends": frozenset({"1.0"}),
}
