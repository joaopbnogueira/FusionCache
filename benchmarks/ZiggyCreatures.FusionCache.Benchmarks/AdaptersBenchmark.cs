using BenchmarkDotNet.Attributes;
using Microsoft.AspNetCore.OutputCaching;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;

namespace ZiggyCreatures.Caching.Fusion.Benchmarks;

/// <summary>
/// The HybridCache and OutputCache adapters, resolved from DI the way an ASP.NET Core application uses them:
/// <br/>- HybridGetOrCreateAsync: a HybridCache hit
/// <br/>- OutputCacheGetAsync: an OutputCache store hit for a 2 KB response body
/// <br/>- OutputCacheSetAsync: an OutputCache store write of that body
/// </summary>
[Config(typeof(InProcessMemoryConfig))]
public class AdaptersBenchmark
{
	const string HybridKey = "product:catalog:eu-west:item:00012345678";
	const string HybridValue = "test value";
	const string OutputCacheKey = "GET\u001eHTTPS\u001eSHOP.EXAMPLE.COM/PRODUCTS/12345678";

	static readonly byte[] ResponseBody = new byte[2048];

	private ServiceProvider _serviceProvider = null!;
	private HybridCache _hybridCache = null!;
	private IOutputCacheStore _outputCacheStore = null!;

	[GlobalSetup]
	public void Setup()
	{
		var services = new ServiceCollection();
		services.AddFusionCache()
			.WithDefaultEntryOptions(options => options.Duration = TimeSpan.FromDays(1))
			.AsHybridCache();
		services.AddFusionOutputCache();

		_serviceProvider = services.BuildServiceProvider();
		_hybridCache = _serviceProvider.GetRequiredService<HybridCache>();
		_outputCacheStore = _serviceProvider.GetRequiredService<IOutputCacheStore>();

		_hybridCache.SetAsync(HybridKey, HybridValue).AsTask().GetAwaiter().GetResult();
		_outputCacheStore.SetAsync(OutputCacheKey, ResponseBody, null, TimeSpan.FromDays(1), CancellationToken.None).AsTask().GetAwaiter().GetResult();
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		_serviceProvider.Dispose();
	}

	[Benchmark]
	public ValueTask<string> HybridGetOrCreateAsync() => _hybridCache.GetOrCreateAsync(HybridKey, static _ => ValueTask.FromResult(HybridValue));

	[Benchmark]
	public ValueTask<byte[]?> OutputCacheGetAsync() => _outputCacheStore.GetAsync(OutputCacheKey, CancellationToken.None);

	[Benchmark]
	public ValueTask OutputCacheSetAsync() => _outputCacheStore.SetAsync(OutputCacheKey, ResponseBody, null, TimeSpan.FromMinutes(5), CancellationToken.None);
}
