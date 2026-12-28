import os
import unittest
from types import SimpleNamespace
from unittest import mock

from pipelines.pg import db_utils

CREDS = SimpleNamespace(host="db.example.com", port=5432, username="u", password="p", database="d")


class PgTunnelTest(unittest.TestCase):
    def connect_args(self, source: str, env: dict) -> dict:
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(db_utils.dlt, "secrets", mock.Mock(get=mock.Mock(return_value=CREDS))), \
                mock.patch.object(db_utils.psycopg2, "connect") as connect:
            db_utils.get_pg_connection(source)
        return connect.call_args.kwargs

    def test_without_tunnel_uses_the_credentials(self):
        args = self.connect_args("pg_replication", {})
        self.assertEqual((args["host"], args["port"]), ("db.example.com", 5432))

    def test_tunnel_replaces_only_host_and_port(self):
        args = self.connect_args("pg_replication", {"PG_REPLICATION_TUNNEL": "127.0.0.1:15432"})
        self.assertEqual((args["host"], args["port"]), ("127.0.0.1", 15432))
        self.assertEqual((args["user"], args["password"], args["database"]), ("u", "p", "d"))

    def test_other_sources_are_not_redirected(self):
        args = self.connect_args("pg_marine", {"PG_REPLICATION_TUNNEL": "127.0.0.1:15432"})
        self.assertEqual((args["host"], args["port"]), ("db.example.com", 5432))


if __name__ == "__main__":
    unittest.main()
