using FusionCacheTests.Stuff;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using Xunit;
using ZiggyCreatures.Caching.Fusion;

namespace FusionCacheTests;

public class FailSafeBackgroundCompletionTests
{
	private const string Key = "foo";
	private const int Fallback = 1;
	private const int Fresh = 2;

	public enum FallbackSource
	{
		StaleDistributedEntry,
		FailSafeDefaultValue,
	}

	[Theory]
	[InlineData(FallbackSource.StaleDistributedEntry)]
	[InlineData(FallbackSource.FailSafeDefaultValue)]
	public async Task FallbackDoesNotOverwriteTheBackgroundFactoryResultAsync(FallbackSource fallbackSource)
	{
		using var scenario = new TimedOutFactoryScenario(fallbackSource);

		var value = await scenario.Cache.GetOrSetAsync<int>(Key, _ => scenario.FactoryResult.Task, scenario.FailSafeDefaultValue, token: TestContext.Current.CancellationToken);

		Assert.Equal(Fallback, value);
		scenario.AssertMemoryHoldsTheFactoryResult();
	}

	[Theory]
	[InlineData(FallbackSource.StaleDistributedEntry)]
	[InlineData(FallbackSource.FailSafeDefaultValue)]
	public void FallbackDoesNotOverwriteTheBackgroundFactoryResult(FallbackSource fallbackSource)
	{
		using var scenario = new TimedOutFactoryScenario(fallbackSource);

		var value = scenario.Cache.GetOrSet<int>(Key, _ => scenario.FactoryResult.Task.GetAwaiter().GetResult(), scenario.FailSafeDefaultValue, token: TestContext.Current.CancellationToken);

		Assert.Equal(Fallback, value);
		scenario.AssertMemoryHoldsTheFactoryResult();
	}

	[Fact]
	public async Task BackgroundFactoryCompletesWhenThereIsNoFallbackAsync()
	{
		using var scenario = new TimedOutFactoryScenario(FallbackSource.FailSafeDefaultValue);

		await Assert.ThrowsAsync<SyntheticTimeoutException>(async () => await scenario.Cache.GetOrSetAsync<int>(Key, _ => scenario.FactoryResult.Task, token: TestContext.Current.CancellationToken));

		scenario.FactoryResult.SetResult(Fresh);
		scenario.AssertMemoryHoldsTheFactoryResult();
	}

	[Fact]
	public void BackgroundFactoryCompletesWhenThereIsNoFallback()
	{
		using var scenario = new TimedOutFactoryScenario(FallbackSource.FailSafeDefaultValue);

		Assert.Throws<SyntheticTimeoutException>(() => scenario.Cache.GetOrSet<int>(Key, _ => scenario.FactoryResult.Task.GetAwaiter().GetResult(), token: TestContext.Current.CancellationToken));

		scenario.FactoryResult.SetResult(Fresh);
		scenario.AssertMemoryHoldsTheFactoryResult();
	}

	// A cache whose factory times out. When fail-safe activates, the factory completes while the caller is paused before its memory write.
	private sealed class TimedOutFactoryScenario
		: IDisposable
	{
		private readonly ManualResetEventSlim _backgroundFactoryCompleted = new();

		public TimedOutFactoryScenario(FallbackSource fallbackSource)
		{
			Cache = new FusionCache(new FusionCacheOptions
			{
				EnableSyncEventHandlersExecution = true,
				DefaultEntryOptions = { IsFailSafeEnabled = true },
			});

			if (fallbackSource == FallbackSource.StaleDistributedEntry)
			{
				Cache.DefaultEntryOptions.FactorySoftTimeout = TimeSpan.FromMilliseconds(50);
				Cache.SetupDistributedCache(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())), TestsUtils.GetSerializer(SerializerType.SystemTextJson));
				Cache.Set<int>(Key, Fallback, options => options.SetDuration(TimeSpan.Zero).SetSkipMemoryCacheWrite());
			}
			else
			{
				Cache.DefaultEntryOptions.FactoryHardTimeout = TimeSpan.FromMilliseconds(50);
				FailSafeDefaultValue = Fallback;
			}

			Cache.Events.BackgroundFactorySuccess += (_, _) => _backgroundFactoryCompleted.Set();
			Cache.Events.FailSafeActivate += (_, _) =>
			{
				FactoryResult.TrySetResult(Fresh);

				// Long enough for a background completion that has already started to finish. Bounded, because the completion must not start before the caller's memory write.
				_backgroundFactoryCompleted.Wait(TimeSpan.FromMilliseconds(250));
			};
		}

		public FusionCache Cache { get; }
		public TaskCompletionSource<int> FactoryResult { get; } = new();
		public MaybeValue<int> FailSafeDefaultValue { get; }

		public void AssertMemoryHoldsTheFactoryResult()
		{
			Assert.True(_backgroundFactoryCompleted.Wait(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken));
			Assert.Equal(Fresh, Cache.GetOrDefault<int>(Key, options => options.SetSkipDistributedCacheRead(true), token: TestContext.Current.CancellationToken));
		}

		public void Dispose()
		{
			Cache.Dispose();
			_backgroundFactoryCompleted.Dispose();
		}
	}
}
