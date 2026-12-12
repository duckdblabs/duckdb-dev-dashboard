<script context="module">
  export const evidenceInclude = true;
</script>

<script>
  import { getInputSetter, getReadonlyInputContext } from '@evidence-dev/sdk/utils/svelte';
  import { benchmarkSuitesForPlatform, selectBenchmarkSuite } from './benchmarkSuiteUtils.js';

  export let suites;
  export let initialPlatform;
  export let requested;

  const inputs = getReadonlyInputContext();
  const setSuiteInput = getInputSetter('suite_select');
  let appliedRequest;
  let selectedSuite;

  $: platform = typeof $inputs.platform_select?.value === 'string'
    ? $inputs.platform_select.value : initialPlatform;
  $: options = benchmarkSuitesForPlatform(suites, platform);
  $: {
    const current = $inputs.suite_select?.value;
    // Apply the URL suite once its platform is selected, then keep the user's current choice.
    const request = JSON.stringify([initialPlatform, requested]);
    const useRequest = platform === initialPlatform && request !== appliedRequest;
    selectedSuite = selectBenchmarkSuite(useRequest && requested ? requested : current, options);
    if (suites?.dataLoaded) {
      if (useRequest) appliedRequest = request;
      setSuite(selectedSuite);
    }
  }

  function setSuite(value) {
    const current = $inputs.suite_select?.value;
    const suite = options.find((suite) => suite.benchmark_series === value);
    if (suite?.benchmark_series === (typeof current === 'string' ? current : undefined)) return;
    setSuiteInput(suite?.benchmark_series, suite?.suite_label);
  }
</script>

<label class="mt-2 mb-4 mr-2 inline-flex h-8 items-center gap-2 rounded-md border border-base-300 bg-base-100 px-3 text-sm font-medium shadow-sm">
  <span>Benchmark suite</span>
  <select
      class="min-w-0 bg-base-100 disabled:opacity-50"
      value={selectedSuite}
      disabled={options.length === 0}
      on:change={(event) => setSuite(event.currentTarget.value)}
  >
    {#each options as suite (suite.benchmark_series)}
      <option value={suite.benchmark_series} selected={suite.benchmark_series === selectedSuite}>
        {suite.suite_label}
      </option>
    {/each}
  </select>
</label>
