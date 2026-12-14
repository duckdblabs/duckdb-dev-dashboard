"""New suites appear on both overview and query-history pages without page-specific lists."""

import re
import unittest
from pathlib import Path

import duckdb


ROOT = Path(__file__).resolve().parents[1]
SUITES_SQL = (ROOT / "evidence/sources/benchmarks/benchmark_series_list.sql").read_text()
PLATFORMS_SQL = (ROOT / "evidence/queries/benchmark_suite_platforms.sql").read_text()
REGULAR = "linux|x86_64|c6id.4xlarge"
METAL = "linux|x86_64|c8id.metal-96xl"


class BenchmarkSuitesTest(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect()
        self.addCleanup(self.con.close)
        self.con.execute("""
            create table benchmark_geomean (
                storage_type varchar, benchmark_series varchar, benchmark varchar,
                scale_factor double, os varchar, cpu_arch_label varchar, machine_label varchar,
                merge_commit_date date
            );
            insert into benchmark_geomean values
                ('duckdb', 'tpcds @ sf100', 'tpcds', 100, 'linux', 'x86_64', 'c6id.4xlarge', '2026-08-01'),
                ('duckdb', 'tpch @ sf100', 'tpch', 100, 'linux', 'x86_64', 'c6id.4xlarge', '2026-08-01'),
                ('duckdb', 'clickbench', 'clickbench', null, 'linux', 'x86_64', 'c6id.4xlarge', '2026-08-01'),
                ('ducklake', 'tpcds @ sf100', 'tpcds', 100, 'linux', 'x86_64', 'c6id.4xlarge', '2026-08-01');
            create table benchmark_query_times as
                select *, 'ok' as status from benchmark_geomean where false;
            create schema benchmarks;
            create view benchmarks.geomean_runs as select * from benchmark_geomean;
            create view benchmarks.query_times as select * from benchmark_query_times;
        """)

    def refresh(self):
        self.con.execute("create or replace table benchmarks.benchmark_series_list as " + SUITES_SQL)

    def options(self, storage, history=False, platform=REGULAR):
        path = (ROOT / f"evidence/pages/benchmarks/{storage}/queries.md" if history
                else ROOT / f"evidence/pages/benchmarks/{storage}.md")
        sql = re.search(r"```sql platform_suite_options\n(.*?)\n```", path.read_text(), re.S).group(1)
        sql = sql.replace("${benchmark_suite_platforms}", f"({PLATFORMS_SQL}\n)")
        rows = self.con.execute(sql).fetchall()
        return [(series, label) for platform_id, series, label in rows if platform_id == platform]

    def add_suite(self, storage, series, benchmark, scale, *, machine="c6id.4xlarge",
                  arch="x86_64", os="linux", merge_date="2026-08-01"):
        self.con.execute("insert into benchmark_geomean values (?, ?, ?, ?, ?, ?, ?, ?)",
                         [storage, series, benchmark, scale, os, arch, machine, merge_date])

    def test_suite_arrives_only_on_the_storage_backend_that_has_results(self):
        self.refresh()
        self.assertNotIn(("h2oai", "H2O.ai (1 billion rows)"), self.options("duckdb"))
        self.add_suite("duckdb", "h2oai", "h2oai", None)
        self.add_suite("duckdb", "h2oai", "h2oai", None)
        self.refresh()
        for history in (False, True):
            with self.subTest(history=history):
                self.assertEqual(self.options("duckdb", history).count(
                    ("h2oai", "H2O.ai (1 billion rows)")), 1)
                self.assertEqual(self.options("ducklake", history),
                                 [("tpcds @ sf100", "TPC-DS @ sf100")])

    def test_h2oai_and_future_suites_appear_on_overviews_and_in_dropdowns(self):
        for storage in ("duckdb", "ducklake"):
            self.add_suite(storage, "h2oai", "h2oai", None)
            self.add_suite(storage, "future-suite @ sf10", "future-suite", 10)
        self.refresh()
        for storage in ("duckdb", "ducklake"):
            for history in (False, True):
                with self.subTest(storage=storage, history=history):
                    options = self.options(storage, history)
                    self.assertIn(("h2oai", "H2O.ai (1 billion rows)"), options)
                    self.assertIn(("future-suite @ sf10", "future-suite @ sf10"), options)

    def test_overview_preserves_existing_order_and_formats_other_scale_factors(self):
        self.add_suite("duckdb", "h2oai", "h2oai", None)
        self.add_suite("duckdb", "tpch @ sf10", "tpch", 10)
        self.refresh()
        self.assertEqual(self.options("duckdb"), [
            ("tpcds @ sf100", "TPC-DS @ sf100"),
            ("tpch @ sf10", "TPC-H @ sf10"),
            ("tpch @ sf100", "TPC-H @ sf100"),
            ("clickbench", "ClickBench"),
            ("h2oai", "H2O.ai (1 billion rows)")
        ])

    def test_suites_match_the_backend_os_architecture_and_machine(self):
        self.add_suite("duckdb", "tpcds @ sf1000", "tpcds", 1000, machine="c8id.metal-96xl")
        self.add_suite("duckdb", "clickbench", "clickbench", None, machine="c8id.metal-96xl")
        self.add_suite("ducklake", "tpcds @ sf1000", "tpcds", 1000)
        self.add_suite("duckdb", "tpcds @ sf10", "tpcds", 10, os="windows")
        self.add_suite("duckdb", "tpcds @ sf30", "tpcds", 30, arch="arm64")
        self.add_suite("duckdb", "tpcds @ sf50", "tpcds", 50, os=None)
        self.refresh()
        for history in (False, True):
            with self.subTest(history=history):
                self.assertEqual(self.options("duckdb", history, REGULAR), [
                    ("tpcds @ sf100", "TPC-DS @ sf100"),
                    ("tpch @ sf100", "TPC-H @ sf100"),
                    ("clickbench", "ClickBench"),
                ])
                self.assertEqual(self.options("duckdb", history, METAL), [
                    ("tpcds @ sf1000", "TPC-DS @ sf1000"), ("clickbench", "ClickBench"),
                ])
                self.assertEqual(self.options("ducklake", history, REGULAR), [
                    ("tpcds @ sf100", "TPC-DS @ sf100"), ("tpcds @ sf1000", "TPC-DS @ sf1000"),
                ])
                self.assertEqual(self.options("ducklake", history, METAL), [])
                self.assertEqual(self.options("duckdb", history, "unknown|x86_64|c6id.4xlarge"),
                                 [("tpcds @ sf50", "TPC-DS @ sf50")])

    def test_release_baseline_and_dated_failures_keep_their_suites_available(self):
        self.add_suite("duckdb", "tpcds @ sf1000", "tpcds", 1000, merge_date=None)
        self.con.execute("""
            insert into benchmark_query_times values
                ('duckdb', 'h2oai', 'h2oai', null, 'linux', 'x86_64', 'c6id.4xlarge', '2026-08-01', 'failed'),
                ('duckdb', 'h2oai', 'h2oai', null, 'linux', 'x86_64', 'c6id.4xlarge', '2026-08-01', 'failed'),
                ('duckdb', 'tpch @ sf10', 'tpch', 10, 'linux', 'x86_64', 'c6id.4xlarge', null, 'failed');
        """)
        self.refresh()
        for history in (False, True):
            with self.subTest(history=history):
                options = self.options("duckdb", history)
                self.assertIn(("tpcds @ sf1000", "TPC-DS @ sf1000"), options)
                self.assertEqual(options.count(("h2oai", "H2O.ai (1 billion rows)")), 1)
                self.assertNotIn(("tpch @ sf10", "TPC-H @ sf10"), options)

    def test_platform_switch_works_with_a_cached_suite_list_without_platform_id(self):
        self.add_suite("duckdb", "tpcds @ sf1000", "tpcds", 1000, machine="c8id.metal-96xl")
        self.add_suite("duckdb", "clickbench", "clickbench", None, machine="c8id.metal-96xl")
        self.refresh()
        self.con.execute("""
            create or replace table benchmarks.benchmark_series_list as
            select distinct * exclude (platform_id) from benchmarks.benchmark_series_list;
        """)
        for history in (False, True):
            with self.subTest(history=history):
                regular = [
                    ("tpcds @ sf100", "TPC-DS @ sf100"),
                    ("tpch @ sf100", "TPC-H @ sf100"),
                    ("clickbench", "ClickBench"),
                ]
                self.assertEqual(self.options("duckdb", history, REGULAR), regular)
                self.assertEqual(self.options("duckdb", history, METAL), [
                    ("tpcds @ sf1000", "TPC-DS @ sf1000"), ("clickbench", "ClickBench"),
                ])
                self.assertEqual(self.options("duckdb", history, REGULAR), regular)


if __name__ == "__main__":
    unittest.main()
