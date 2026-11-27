using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;

namespace ZiggyCreatures.Caching.Fusion.Benchmarks;

/// <summary>
/// Memory cache hits that start an eager refresh: every operation hits a different entry that is past its eager refresh threshold.
/// <br/>Allocated bytes include the background refresh (factory run and new entry), because allocations are measured process-wide.
/// </summary>
[Config(typeof(Config))]
public class EagerRefreshBenchmark
{
	private sealed class Config : InProcessMemoryConfig
	{
		public Config()
			: base(Job.Default.WithInvocationCount(OperationsPerIteration).WithUnrollFactor(1))
		{
		}
	}

	const int OperationsPerIteration = 4096;
	const string Value = "test value";

	private readonly string[] _keys = [.. Enumerable.Range(0, OperationsPerIteration).Select(i => $"product:catalog:eu-west:item:{i:D11}")];

	private FusionCache _cache = null!;
	private FusionCacheEntryOptions _options = null!;
	private int _next;

	[GlobalSetup]
	public void Setup()
	{
		// EAGER REFRESH AFTER ABOUT 86 MS (0.0001% OF 1 DAY)
		_cache = new FusionCache(new FusionCacheOptions { DefaultEntryOptions = { Duration = TimeSpan.FromDays(1), EagerRefreshThreshold = 0.000001f } });
		_options = _cache.DefaultEntryOptions.Duplicate();
	}

	[IterationSetup]
	public void IterationSetup()
	{
		// LET THE REFRESHES OF THE PREVIOUS ITERATION FINISH, THEN MAKE EVERY ENTRY ELIGIBLE AGAIN
		Thread.Sleep(100);
		foreach (var key in _keys)
			_cache.Set(key, Value, _options);
		Thread.Sleep(200);
		_next = 0;
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		_cache.Dispose();
	}

	[Benchmark]
	public ValueTask<string> GetOrSetAsync() => _cache.GetOrSetAsync<string>(_keys[_next++], static (_, _) => Task.FromResult(Value), default, _options);

	[Benchmark]
	public string GetOrSet() => _cache.GetOrSet<string>(_keys[_next++], static (_, _) => Value, default, _options);
}
