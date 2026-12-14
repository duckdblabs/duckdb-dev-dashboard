-- Derive platform membership from the run tables. A cached suite list may only have labels.
with suite_platforms as (
  select storage_type, benchmark_series, os, cpu_arch_label, machine_label
  from benchmarks.geomean_runs
  union
  select storage_type, benchmark_series, os, cpu_arch_label, machine_label
  from benchmarks.query_times
  where merge_commit_date is not null and status <> 'ok'
), labels as (
  select distinct storage_type, benchmark_series, suite_label, suite_order
  from benchmarks.benchmark_series_list
)
select distinct
  p.storage_type,
  concat_ws('|', coalesce(p.os, 'unknown'), p.cpu_arch_label, p.machine_label) as platform_id,
  p.benchmark_series,
  coalesce(l.suite_label, p.benchmark_series) as suite_label,
  coalesce(l.suite_order, 5) as suite_order
from suite_platforms p
left join labels l using (storage_type, benchmark_series)
