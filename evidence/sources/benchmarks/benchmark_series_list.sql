-- Discover suites across all dates and versions, including release baselines.
with suite_platforms as (
  select storage_type, os, cpu_arch_label, machine_label, benchmark_series, benchmark, scale_factor
  from benchmark_geomean
  union
  -- Query history can show failures from partial runs with no positive timings for a geomean.
  select storage_type, os, cpu_arch_label, machine_label, benchmark_series, benchmark, scale_factor
  from benchmark_query_times
  where merge_commit_date is not null and status <> 'ok'
)
select distinct
  storage_type,
  concat_ws('|', coalesce(os, 'unknown'), cpu_arch_label, machine_label) as platform_id,
  benchmark_series,
  benchmark,
  scale_factor,
  case benchmark
    when 'tpcds' then 'TPC-DS'
    when 'tpch' then 'TPC-H'
    when 'clickbench' then 'ClickBench'
    when 'h2oai' then 'H2O.ai'
    else benchmark
  end || case
    when scale_factor is not null then ' @ sf' || printf('%g', scale_factor)
    when benchmark = 'h2oai' then ' (1 billion rows)'
    else ''
  end as suite_label,
  case benchmark
    when 'tpcds' then 1
    when 'tpch' then 2
    when 'clickbench' then 3
    when 'h2oai' then 4
    else 5
  end as suite_order
from suite_platforms
order by storage_type, platform_id, suite_order, suite_label
