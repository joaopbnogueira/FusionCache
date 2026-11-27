using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using ZiggyCreatures.Caching.Fusion.Serialization;
using ZiggyCreatures.Caching.Fusion.Serialization.CysharpMemoryPack;
using ZiggyCreatures.Caching.Fusion.Serialization.SystemTextJson;

namespace ZiggyCreatures.Caching.Fusion.Benchmarks;

/// <summary>
/// L1 + L2 (MemoryDistributedCache) operations with a realistic JSON payload:
/// <br/>- L2HitAsync, L2Hit: L1 read skipped, so every read deserializes from L2
/// <br/>- SetAsync: L1 + L2 write in the foreground
/// <br/>- SetBackgroundAsync: L1 write, L2 write in the background (AllowBackgroundDistributedCacheOperations)
/// <br/>- RemoveBackgroundAsync: L1 remove, L2 remove in the background
/// </summary>
[Config(typeof(InProcessMemoryConfig))]
public class DistributedPathsBenchmark
{
	public enum SerializerKind
	{
		SystemTextJson,
		CysharpMemoryPack
	}

	const string Key = "product:catalog:eu-west:item:00012345678";

	// ABOUT 400 BYTES, THE SIZE OF A SMALL CATALOG ITEM
	const string Payload = """{"id":12345678,"sku":"EU-WEST-12345678","name":"Stainless steel water bottle 750ml","price":{"amount":24.90,"currency":"EUR"},"stock":{"warehouse":"eu-west-1","available":182,"reserved":7},"tags":["outdoor","kitchen","bestseller"],"description":"Double wall vacuum insulated bottle that keeps drinks cold for 24 hours and hot for 12 hours.","updatedAt":"2026-11-27T10:15:00Z"}""";

	[ParamsAllValues]
	public SerializerKind Serializer { get; set; }

	private FusionCache _cache = null!;
	private FusionCacheEntryOptions _readOptions = null!;
	private FusionCacheEntryOptions _writeOptions = null!;
	private FusionCacheEntryOptions _backgroundWriteOptions = null!;

	[GlobalSetup]
	public void Setup()
	{
		var options = new FusionCacheOptions
		{
			DefaultEntryOptions = { Duration = TimeSpan.FromDays(1) }
		};

		_cache = new FusionCache(options);

		IFusionCacheSerializer serializer = Serializer switch
		{
			SerializerKind.CysharpMemoryPack => new FusionCacheCysharpMemoryPackSerializer(),
			_ => new FusionCacheSystemTextJsonSerializer()
		};

		_cache.SetupDistributedCache(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())), serializer);

		_writeOptions = _cache.DefaultEntryOptions.Duplicate();

		_readOptions = _cache.DefaultEntryOptions.Duplicate();
		_readOptions.SkipMemoryCacheRead = true;

		_backgroundWriteOptions = _cache.DefaultEntryOptions.Duplicate();
		_backgroundWriteOptions.AllowBackgroundDistributedCacheOperations = true;

		_cache.Set(Key, Payload, _writeOptions);
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		_cache.Dispose();
	}

	[Benchmark]
	public async ValueTask<string?> L2HitAsync() => (await _cache.TryGetAsync<string?>(Key, _readOptions)).GetValueOrDefault(null);

	[Benchmark]
	public string? L2Hit() => _cache.TryGet<string?>(Key, _readOptions).GetValueOrDefault(null);

	[Benchmark]
	public ValueTask SetAsync() => _cache.SetAsync(Key, Payload, _writeOptions);

	[Benchmark]
	public ValueTask SetBackgroundAsync() => _cache.SetAsync(Key, Payload, _backgroundWriteOptions);

	[Benchmark]
	public ValueTask RemoveBackgroundAsync() => _cache.RemoveAsync(Key, _backgroundWriteOptions);
}
