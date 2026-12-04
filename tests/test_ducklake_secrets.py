"""Check benchmark credential selection without AWS requests or persistent secret files."""

import os
import unittest
from unittest.mock import patch

import duckdb

from utils.create_ducklake_secrets import (
    benchmark_s3_credentials,
    benchmark_s3_secret_query,
    validate_env,
)


LAKE_ENV = {
    'DUCKLAKE_STORAGE_S3_KEY_ID': 'r2-key',
    'DUCKLAKE_STORAGE_S3_SECRET': 'r2-secret',
    'DUCKLAKE_STORAGE_S3_ENDPOINT': 'r2://test/',
    'DUCKLAKE_STORAGE_R2_ACCOUNT_ID': 'test-account',
    'DUCKLAKE_CATALOG_PG_PASSWORD': 'test-password',
    'DUCKLAKE_CATALOG_PG_HOST': 'localhost',
    'DUCKLAKE_CATALOG_PG_USER': 'test-user',
}
AWS_ENV = {'AWS_ACCESS_KEY_ID': 'aws-key', 'AWS_SECRET_ACCESS_KEY': 'aws-secret'}
LEGACY_ENV = {
    'BENCHMARK_LAKE_S3_KEY_ID': 'local-key',
    'BENCHMARK_LAKE_S3_SECRET': 'local-secret',
}


class BenchmarkCredentialsTest(unittest.TestCase):
    def test_temporary_credentials_include_session_token(self):
        with patch.dict(os.environ, {**LAKE_ENV, **AWS_ENV, 'AWS_SESSION_TOKEN': 'aws-token'}, clear=True):
            validate_env()
            self.assertEqual(benchmark_s3_credentials(), ('aws-key', 'aws-secret', 'aws-token'))
            query = benchmark_s3_secret_query()
        self.assertIn("SESSION_TOKEN 'aws-token'", query)
        self.assertIn("SCOPE 's3://duckdb-benchmark-lake-847122343688'", query)

    def test_local_credentials_do_not_mix_with_aws_credentials_or_token(self):
        env = {**LAKE_ENV, **AWS_ENV, **LEGACY_ENV, 'AWS_SESSION_TOKEN': 'aws-token'}
        with patch.dict(os.environ, env, clear=True):
            validate_env()
            self.assertEqual(benchmark_s3_credentials(), ('local-key', 'local-secret', None))
            query = benchmark_s3_secret_query()
        self.assertNotIn('SESSION_TOKEN', query)
        self.assertNotIn('aws-key', query)

    def test_standard_static_credentials_work_without_session_token(self):
        with patch.dict(os.environ, {**LAKE_ENV, **AWS_ENV}, clear=True):
            validate_env()
            self.assertEqual(benchmark_s3_credentials(), ('aws-key', 'aws-secret', None))
            self.assertNotIn('SESSION_TOKEN', benchmark_s3_secret_query())

    def test_missing_credentials_fail(self):
        with patch.dict(os.environ, LAKE_ENV, clear=True):
            with self.assertRaisesRegex(ValueError, 'AWS_ACCESS_KEY_ID'):
                validate_env()

    def test_partial_local_pair_does_not_fall_back_to_standard_credentials(self):
        for missing in LEGACY_ENV:
            with self.subTest(missing=missing):
                env = {**LAKE_ENV, **AWS_ENV, **LEGACY_ENV}
                del env[missing]
                with patch.dict(os.environ, env, clear=True):
                    with self.assertRaisesRegex(ValueError, missing):
                        validate_env()

    def test_empty_local_credentials_fail_without_falling_back(self):
        for empty in LEGACY_ENV:
            with self.subTest(empty=empty):
                env = {**LAKE_ENV, **AWS_ENV, **LEGACY_ENV, empty: ''}
                with patch.dict(os.environ, env, clear=True):
                    with self.assertRaisesRegex(ValueError, empty):
                        validate_env()

    def test_partial_standard_pair_fails_even_with_a_session_token(self):
        for missing in AWS_ENV:
            with self.subTest(missing=missing):
                env = {**LAKE_ENV, **AWS_ENV, 'AWS_SESSION_TOKEN': 'aws-token'}
                del env[missing]
                with patch.dict(os.environ, env, clear=True):
                    with self.assertRaisesRegex(ValueError, missing):
                        validate_env()

    def test_duckdb_accepts_temporary_credentials_and_escaped_values(self):
        env = {**AWS_ENV, 'AWS_SECRET_ACCESS_KEY': "secret'quoted", 'AWS_SESSION_TOKEN': "token'quoted"}
        with patch.dict(os.environ, env, clear=True):
            query = benchmark_s3_secret_query()
        # Keep the test entirely in memory, even though production persists its secrets.
        query = query.replace('CREATE OR REPLACE PERSISTENT SECRET', 'CREATE OR REPLACE SECRET')
        with duckdb.connect() as con:
            con.execute(query)
            self.assertEqual(con.execute(
                """SELECT type, persistent FROM duckdb_secrets()
                   WHERE name = 'benchmark_s3_secret' AND NOT persistent"""
            ).fetchone(), ('s3', False))


if __name__ == '__main__':
    unittest.main()
