import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import dlt
from dlt.pipeline.pipeline import Pipeline

from pipelines.google.isolation import load_per_account


@dlt.resource(name="results", write_disposition="append")
def results(account):
    yield {"account": account}
    dlt.current.resource_state().setdefault("loaded", []).append(account)


class FailedLoadTests(unittest.TestCase):
    """With a real dlt pipeline, because the fault is in what dlt keeps between runs."""

    def test_an_account_that_fails_to_load_does_not_take_the_next_one_along(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        destination = Path(folder.name, "destination")
        pipe = dlt.pipeline(
            "failed_load_test",
            destination=dlt.destinations.filesystem(destination.as_uri()),
            dataset_name="test",
            pipelines_dir=str(Path(folder.name, "pipelines")),
        )
        self.addCleanup(pipe.deactivate)
        real_load, calls = Pipeline.load, []

        def load(*args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                raise ConnectionResetError("reset")
            return real_load(*args, **kwargs)

        with patch.object(Pipeline, "load", load), self.assertLogs(level="ERROR"), \
                self.assertRaisesRegex(RuntimeError, "failed for 1 of 4 accounts: B"):
            load_per_account(pipe, ["A", "B", "C", "D"], lambda account: [results(account)], "test")

        loaded = [
            json.loads(line)["account"]
            for file in destination.glob("test/results/*")
            for line in (gzip.decompress(file.read_bytes()) if file.suffix == ".gz" else file.read_bytes()).splitlines()
        ]
        self.assertEqual(sorted(loaded), ["A", "C", "D"])
        # B must not count as loaded, or a checkpoint would skip its rows for good.
        (source,) = pipe.state["sources"].values()
        self.assertEqual(source["resources"]["results"]["loaded"], ["A", "C", "D"])


if __name__ == "__main__":
    unittest.main()
