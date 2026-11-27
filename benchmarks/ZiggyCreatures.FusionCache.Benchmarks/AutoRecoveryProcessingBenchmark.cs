using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using ZiggyCreatures.Caching.Fusion.Chaos;
using ZiggyCreatures.Caching.Fusion.Serialization.SystemTextJson;

namespace ZiggyCreatures.Caching.Fusion.Benchmarks;

/// <summary>
/// The L2 is back after an outage: one operation is one auto-recovery pass that replays the queued writes.
/// <br/>The pass is started directly, as the auto-recovery background loop does, instead of waiting for its delay.
/// </summary>
[Config(typeof(Config))]
public class AutoRecoveryProcessingBenchmark
{
	private sealed class Config : InProcessMemoryConfig
	{
		public Config()
			: base(Job.Default.WithInvocationCount(1).WithUnrollFactor(1))
		{
		}
	}

	const int QueuedItems = 1000;
	const string Value = "test value";

	private readonly string[] _keys = [.. Enumerable.Range(0, QueuedItems).Select(i => $"product:catalog:eu-west:item:{i:D11}")];

	private FusionCache _cache = null!;
	private ChaosDistributedCache _distributedCache = null!;
	private FusionCacheEntryOptions _options = null!;

	[GlobalSetup]
	public void Setup()
	{
		// LONG DELAY: THE BACKGROUND LOOP STAYS IDLE AND ONLY THE BENCHMARK PROCESSES THE QUEUE
		_cache = new FusionCache(new FusionCacheOptions
		{
			EnableAutoRecovery = true,
			AutoRecoveryDelay = TimeSpan.FromHours(1),
			DefaultEntryOptions = { Duration = TimeSpan.FromDays(1) }
		});

		_distributedCache = new ChaosDistributedCache(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())));
		_cache.SetupDistributedCache(_distributedCache, new FusionCacheSystemTextJsonSerializer());

		_options = _cache.DefaultEntryOptions.Duplicate();
	}

	[IterationSetup]
	public void IterationSetup()
	{
		_distributedCache.SetAlwaysThrow();
		foreach (var key in _keys)
			_cache.Set(key, Value, _options);
		_distributedCache.SetNeverThrow();
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		_cache.Dispose();
	}

	[Benchmark]
	public ValueTask<bool> ProcessQueueAsync() => _cache.AutoRecovery.TryProcessQueueAsync("benchmark", CancellationToken.None);
}
