"""Same store contract on a real disposable PostgreSQL service."""
import os
import unittest
import uuid

from nginx_qa.temporal_twin import Store
from tests.test_temporal_twin import StoreContract


@unittest.skipUnless(os.environ.get("NGINX_QA_TEST_POSTGRES_DSN"), "real PostgreSQL service required")
class PostgresTemporalTwinTests(StoreContract, unittest.TestCase):
    def make_store(self):
        import psycopg
        dsn = os.environ["NGINX_QA_TEST_POSTGRES_DSN"]
        store = Store(identity=str(uuid.uuid4()), dsn=dsn)
        store.initialize()  # refuses to adopt/delete an existing authority
        def cleanup():
            with psycopg.connect(dsn, autocommit=True) as conn, conn.transaction():
                conn.execute("SELECT pg_advisory_xact_lock(342499381208112601)")
                row = conn.execute("SELECT identity FROM qa_temporal_twin.twin_authority WHERE singleton=1").fetchone()
                self.assertEqual(row[0], store.identity)
                conn.execute("DROP SCHEMA qa_temporal_twin CASCADE")
        self.addCleanup(cleanup)
        return store


from tests.test_temporal_twin_game import GameContract


@unittest.skipUnless(os.environ.get("NGINX_QA_TEST_POSTGRES_DSN"), "real PostgreSQL service required")
class PostgresGameTests(GameContract, unittest.TestCase):
    make_store = PostgresTemporalTwinTests.make_store
