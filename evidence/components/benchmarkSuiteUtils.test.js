import test from 'node:test';
import assert from 'node:assert/strict';
import {
  benchmarkSuiteAnchor,
  benchmarkSuitesForPlatform,
  createBenchmarkDisplayQuery,
  selectBenchmarkSuite
} from './benchmarkSuiteUtils.js';

const suites = ['clickbench', 'h2oai', 'tpcds @ sf100', 'future-suite @ sf10']
  .map((benchmark_series) => ({ benchmark_series }));

test('query-history links accept H2O.ai and future suites discovered in the data', () => {
  assert.equal(selectBenchmarkSuite('h2oai', suites), 'h2oai');
  assert.equal(selectBenchmarkSuite('future-suite @ sf10', suites), 'future-suite @ sf10');
});

test('unknown or unsafe URL suite values fall back to the existing default', () => {
  for (const requested of [null, undefined, '', 'absent', "h2oai'; drop table runs; --"]) {
    assert.equal(selectBenchmarkSuite(requested, suites), 'tpcds @ sf100');
  }
});

test('a platform without TPC-DS defaults to its first available suite', () => {
  assert.equal(selectBenchmarkSuite(null, [{ benchmark_series: 'h2oai' }]), 'h2oai');
  assert.equal(selectBenchmarkSuite('h2oai', []), null);
});

test('changing platforms keeps valid suites and falls back from an unavailable scale', () => {
  const regular = 'linux|x86_64|c6id.4xlarge';
  const metal = 'linux|x86_64|c8id.metal-96xl';
  const options = [
    { platform_id: regular, benchmark_series: 'tpcds @ sf100' },
    { platform_id: metal, benchmark_series: 'tpcds @ sf1000' },
    { platform_id: metal, benchmark_series: 'tpch @ sf1000' },
    { platform_id: regular, benchmark_series: 'clickbench' },
    { platform_id: metal, benchmark_series: 'clickbench' }
  ];
  const regularOptions = benchmarkSuitesForPlatform(options, regular);
  const metalOptions = benchmarkSuitesForPlatform(options, metal);
  const current = selectBenchmarkSuite(null, regularOptions);
  assert.equal(current, 'tpcds @ sf100');
  assert.equal(selectBenchmarkSuite(current, metalOptions), 'tpcds @ sf1000');
  assert.equal(selectBenchmarkSuite('tpch @ sf1000', metalOptions), 'tpch @ sf1000');
  assert.equal(selectBenchmarkSuite('clickbench', metalOptions), 'clickbench');
});

test('dynamic overview headings preserve the existing suite anchors', () => {
  assert.equal(benchmarkSuiteAnchor('TPC-DS @ sf100'), 'tpc-ds--sf100');
  assert.equal(benchmarkSuiteAnchor('TPC-H @ sf100'), 'tpc-h--sf100');
  assert.equal(benchmarkSuiteAnchor('ClickBench'), 'clickbench');
  assert.equal(benchmarkSuiteAnchor('H2O.ai (1 billion rows)'), 'h2oai-1-billion-rows');
});

test('URL-selected query displays fetch actual SQL without using prerendered rows', () => {
  let fetches = 0;
  const display = createBenchmarkDisplayQuery((text, options) => {
    assert.equal(options.disableCache, true);
    return { text, fetch: () => fetches++, rows: ['groupby_q01'] };
  });
  const hydrated = {
    id: 'query_history', text: "select * where benchmark = 'h2oai'",
    opts: {}, rows: ['q01']
  };
  const fresh = display(hydrated, true);
  assert.deepEqual(fresh.rows, ['groupby_q01']);
  assert.equal(fetches, 1);
  assert.equal(display(hydrated, true), fresh);
  assert.equal(fetches, 1);
});

test('the top chart receives the requested suite on first load without a release-line click', () => {
  const prerendered = [{ benchmark_series: 'tpcds @ sf100', geomean_seconds: 1 }];
  const requested = [{ benchmark_series: 'tpch @ sf100', geomean_seconds: 2 }];
  const display = createBenchmarkDisplayQuery((text, options) => {
    const query = { text, rows: [] };
    query.fetch = () => { query.rows = options.disableCache ? requested : prerendered; };
    return query;
  });
  const initial = {
    id: 'geomean', text: "select * where benchmark_series = 'tpch @ sf100'",
    opts: {}, rows: prerendered
  };
  assert.deepEqual(display(initial, true).rows, requested);
});

test('changing filters replaces the displayed query for that dataset', () => {
  const fetched = [];
  const display = createBenchmarkDisplayQuery((text) => ({
    text, fetch: () => fetched.push(text)
  }));
  const source = { id: 'query_history', text: 'first selection', opts: {} };
  const first = display(source, true);
  const second = display({ ...source, text: 'next selection' }, true);
  assert.notEqual(second, first);
  assert.deepEqual(fetched, ['first selection', 'next selection']);
});

test('prerendering and unresolved inputs do not trigger a client query', () => {
  const display = createBenchmarkDisplayQuery(() => assert.fail('Query must not run'));
  const source = { id: 'query_history', text: 'select 1', opts: {} };
  assert.equal(display(source, false), source);
  const unresolved = { ...source, opts: { noResolve: true } };
  assert.equal(display(unresolved, true), unresolved);
  assert.equal(display(undefined, true), undefined);
});
