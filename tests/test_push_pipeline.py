import copy
import unittest
from unittest.mock import MagicMock, patch

import dlt

from pipelines.esim.sources import make_incremental_resource
from pipelines.push.constants import PUSH_COLUMN_HINTS
from pipelines.push import push_pipeline
from pipelines.push.push_pipeline import ensure_table_settings, parse_push_manifest

# Shape of the email-push backend's analytics_export/views/manifest.py DATASETS.
BACKEND_MANIFEST = [
    {
        "name": "push-sends",
        "endpoint": "/internal/analytics/exports/push-sends/",
        "primary_key": "id",
        "watermark_field": "updated_at",
        "default_limit": 500,
        "strategy": "incremental",
        "schema_version": "1.0",
        "settle_seconds": 120,
        "nullable_fields": ["scheduled_for", "campaign_shard"],
        "available": True,
    },
]


def _manifest(**overrides) -> list[dict]:
    raw = copy.deepcopy(BACKEND_MANIFEST)
    raw[0].update(overrides)
    return raw


def _resource(config: dict):
    return make_incremental_resource(
        dataset_name=config["name"],
        config=config,
        base_url="https://example.invalid",
        api_key="test-key",
        endpoint=config["endpoint"],
        label="push",
    )


class PushManifestTests(unittest.TestCase):
    def test_parses_backend_manifest(self):
        with self.assertNoLogs("pipelines.esim.manifest", level="WARNING"):
            datasets = parse_push_manifest(_manifest())

        self.assertEqual(len(datasets), 1)
        dataset = datasets[0]
        self.assertEqual(dataset["name"], "push_sends")
        self.assertEqual(dataset["write_disposition"], "merge")
        self.assertEqual(dataset["primary_key"], "id")
        self.assertEqual(dataset["watermark_field"], "updated_at")
        self.assertEqual(dataset["schema_version"], "1.0")
        self.assertEqual(dataset["columns"], PUSH_COLUMN_HINTS["push_sends"])

    def test_unreviewed_minor_warns_with_push_constants_path(self):
        with self.assertLogs("pipelines.esim.manifest", level="WARNING") as logs:
            dataset = parse_push_manifest(_manifest(schema_version="1.1"))[0]

        self.assertEqual(dataset["schema_version"], "1.1")
        output = "".join(logs.output)
        self.assertIn("SCHEMA DRIFT", output)
        self.assertIn("pipelines/push/constants.py", output)

    def test_unreviewed_major_raises(self):
        with self.assertRaisesRegex(ValueError, "pipelines/push/constants.py"):
            parse_push_manifest(_manifest(schema_version="2.0"))

    def test_dataset_without_gating_entry_raises(self):
        raw = _manifest()
        raw.append({**raw[0], "name": "push-opens", "endpoint": "/x/", "nullable_fields": []})
        with self.assertRaisesRegex(ValueError, "push_opens"):
            parse_push_manifest(raw)

    def test_gated_dataset_without_hints_raises(self):
        raw = _manifest()
        raw.append({**raw[0], "name": "push-opens", "endpoint": "/x/", "nullable_fields": []})
        versions = {"push_sends": frozenset({"1.0"}), "push_opens": frozenset({"1.0"})}
        with patch("pipelines.push.push_pipeline.SUPPORTED_SCHEMA_VERSIONS", versions), \
                self.assertRaisesRegex(ValueError, "PUSH_COLUMN_HINTS"):
            parse_push_manifest(raw)

    def test_invalid_nullable_fields_raise(self):
        for value in ("scheduled_for", ["scheduled_for", 1]):
            with self.assertRaisesRegex(ValueError, "invalid 'nullable_fields'"):
                parse_push_manifest(_manifest(nullable_fields=value))
        parse_push_manifest(_manifest(nullable_fields=None))

    def test_nullable_field_without_nullable_hint_raises(self):
        raw = _manifest(nullable_fields=["scheduled_for", "campaign_shard", "name"])
        with self.assertRaisesRegex(ValueError, "name"):
            parse_push_manifest(raw)


class PushResourceTests(unittest.TestCase):
    def test_resource_schema_applies_hints(self):
        config = parse_push_manifest(_manifest())[0]
        columns = _resource(config).compute_table_schema()["columns"]

        self.assertEqual(columns["campaign_shard"]["data_type"], "bigint")
        self.assertTrue(columns["campaign_shard"]["nullable"])
        self.assertEqual(columns["scheduled_for"]["data_type"], "timestamp")
        self.assertTrue(columns["scheduled_for"]["nullable"])
        self.assertFalse(columns["open_count"]["nullable"])
        # Keep the newest of two versions of one push fetched in the same run.
        self.assertEqual(columns["updated_at"]["dedup_sort"], "desc")

    def test_incremental_last_value_is_sent_as_updated_after(self):
        config = parse_push_manifest(_manifest())[0]
        last_value = "2026-12-01T10:00:00+00:00"
        resource = _resource(config)
        resource.apply_hints(
            incremental=dlt.sources.incremental("updated_at", initial_value=last_value)
        )

        with patch("pipelines.esim.sources.fetch_all_pages", return_value=iter([])) as fetch:
            list(resource)

        fetch.assert_called_once()
        self.assertEqual(fetch.call_args.kwargs["updated_after"], last_value)
        self.assertEqual(fetch.call_args.kwargs["label"], "push")


class EnsureTableSettingsTests(unittest.TestCase):
    def _pipeline(self, rows):
        client = MagicMock()
        client.make_qualified_table_name_path.return_value = ["travel", "push___push_sends"]
        client.make_qualified_table_name.return_value = "`travel`.`push___push_sends`"
        client.execute_sql.side_effect = [rows, None]
        pipeline = MagicMock()
        pipeline.sql_client.return_value.__enter__.return_value = client
        return pipeline, client

    def _alters(self, client):
        return [c for c in client.execute_sql.call_args_list if "ALTER TABLE" in c.args[0]]

    def test_alters_existing_table(self):
        pipeline, client = self._pipeline([(1,)])
        ensure_table_settings(pipeline, ["PushSends"])

        # Table names are normalized the way dlt names tables.
        client.make_qualified_table_name_path.assert_called_once_with("push_sends", quote=False)
        alters = self._alters(client)
        self.assertEqual(len(alters), 1)
        self.assertEqual(
            alters[0].args[0],
            "ALTER TABLE `travel`.`push___push_sends` MODIFY SETTING "
            "enable_vertical_merge_algorithm = 0",
        )

    def test_no_alter_when_table_missing(self):
        pipeline, client = self._pipeline([])
        ensure_table_settings(pipeline, ["push_sends"], strict=True)
        self.assertEqual(self._alters(client), [])

    def test_errors_are_logged_not_raised_when_not_strict(self):
        pipeline = MagicMock()
        pipeline.sql_client.return_value.__enter__.side_effect = RuntimeError("no connection")
        with self.assertLogs("pipelines.push.push_pipeline", level="ERROR"):
            ensure_table_settings(pipeline, ["push_sends"])

    def test_strict_raises_and_one_failing_table_does_not_skip_the_rest(self):
        client = MagicMock()
        client.make_qualified_table_name_path.side_effect = lambda n, quote: ["travel", f"push___{n}"]
        client.make_qualified_table_name.side_effect = lambda n: f"`travel`.`push___{n}`"

        def execute(sql, *args):
            if sql.startswith("ALTER") and "push_a" in sql:
                raise RuntimeError("no ALTER grant")
            return [(1,)]

        client.execute_sql.side_effect = execute
        pipeline = MagicMock()
        pipeline.sql_client.return_value.__enter__.return_value = client
        with self.assertLogs("pipelines.push.push_pipeline", level="ERROR"), \
                self.assertRaisesRegex(RuntimeError, "push_a"):
            ensure_table_settings(pipeline, ["push_a", "push_b"], strict=True)
        self.assertTrue(any("push_b" in c.args[0] for c in self._alters(client)))


class RunTests(unittest.TestCase):
    def test_settings_checked_before_and_after_the_load(self):
        calls = []
        pipeline = MagicMock()
        pipeline.run.side_effect = lambda *a, **k: calls.append("run")
        with patch("pipelines.push.push_pipeline.sys.argv", ["main.py", "push", "default"]), \
             patch("pipelines.push.push_pipeline.load_config", return_value={"base_url": "https://x", "api_key": "k"}), \
             patch("pipelines.push.push_pipeline.fetch_manifest", return_value=_manifest(name=" push-sends ")), \
             patch("pipelines.push.push_pipeline.dlt.pipeline", return_value=pipeline), \
             patch("pipelines.push.push_pipeline.push_analytics"), \
             patch("pipelines.push.push_pipeline.ensure_table_settings",
                   side_effect=lambda p, tables, strict=False: calls.append(("settings", tables, strict))):
            push_pipeline.run()
        self.assertEqual(
            calls,
            [("settings", ["push_sends"], False), "run", ("settings", ["push_sends"], True)],
        )


if __name__ == "__main__":
    unittest.main()
