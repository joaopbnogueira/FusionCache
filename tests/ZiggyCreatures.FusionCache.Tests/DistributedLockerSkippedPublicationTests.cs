using FusionCacheTests.Stuff;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using Xunit;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Chaos;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed.Memory;

namespace FusionCacheTests;

public class DistributedLockerSkippedPublicationTests
{
	public enum FactoryOutcome
	{
		// Controls: the publication runs, and releases the distributed lock.
		OptionsUnchanged,
		SkipDistributedCacheWrite,
		// The publication is skipped.
		SkipDistributedOperations,
		FailSafeAfterSerializationError,
	}

	[Theory]
	[InlineData(FactoryOutcome.OptionsUnchanged)]
	[InlineData(FactoryOutcome.SkipDistributedCacheWrite)]
	[InlineData(FactoryOutcome.SkipDistributedOperations)]
	[InlineData(FactoryOutcome.FailSafeAfterSerializationError)]
	public async Task DistributedLockIsReleasedAfterTheFactoryAsync(FactoryOutcome outcome)
	{
		using var scenario = new LockedFactoryScenario(outcome);

		var value = await scenario.Owner.GetOrSetAsync<int>(LockedFactoryScenario.Key, (ctx, _) => Task.FromResult(scenario.Factory(ctx)), LockedFactoryScenario.FailSafeDefaultValue, token: TestContext.Current.CancellationToken);

		Assert.Equal(scenario.ExpectedValue, value);
		scenario.AssertLockReleasedOnce();

		using var deadline = scenario.CreateContenderDeadline();
		Assert.Equal(2, await scenario.Contender.GetOrSetAsync<int>(LockedFactoryScenario.Key, _ => Task.FromResult(2), token: deadline.Token));
	}

	[Theory]
	[InlineData(FactoryOutcome.OptionsUnchanged)]
	[InlineData(FactoryOutcome.SkipDistributedCacheWrite)]
	[InlineData(FactoryOutcome.SkipDistributedOperations)]
	[InlineData(FactoryOutcome.FailSafeAfterSerializationError)]
	public void DistributedLockIsReleasedAfterTheFactory(FactoryOutcome outcome)
	{
		using var scenario = new LockedFactoryScenario(outcome);

		var value = scenario.Owner.GetOrSet<int>(LockedFactoryScenario.Key, (ctx, _) => scenario.Factory(ctx), LockedFactoryScenario.FailSafeDefaultValue, token: TestContext.Current.CancellationToken);

		Assert.Equal(scenario.ExpectedValue, value);
		scenario.AssertLockReleasedOnce();

		using var deadline = scenario.CreateContenderDeadline();
		Assert.Equal(2, scenario.Contender.GetOrSet<int>(LockedFactoryScenario.Key, _ => 2, token: deadline.Token));
	}

	// Two caches that share a distributed locker: the owner runs a factory with a chosen outcome, then the contender must be able to take the same lock.
	private sealed class LockedFactoryScenario
		: IDisposable
	{
		public const string Key = "foo";
		public const int FailSafeDefaultValue = -1;

		private readonly MemoryDistributedLocker _locker = new(new MemoryDistributedLockerOptions());
		private readonly ChaosSerializer _serializer = new(TestsUtils.GetSerializer(SerializerType.SystemTextJson));
		private readonly ListLogger<FusionCache> _ownerLogger = new();
		private readonly FactoryOutcome _outcome;

		public LockedFactoryScenario(FactoryOutcome outcome)
		{
			_outcome = outcome;

			// Auto-clone, when the factory turns it on, has to serialize an int too.
			Owner = new FusionCache(new FusionCacheOptions { SkipAutoCloneForImmutableObjects = false }, logger: _ownerLogger);
			Owner.SetupDistributedCache(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())), _serializer);
			Owner.SetupDistributedLocker(_locker);

			// No distributed cache: the contender has to take the lock and run its own factory.
			Contender = new FusionCache(new FusionCacheOptions());
			Contender.SetupDistributedLocker(_locker);
		}

		public FusionCache Owner { get; }

		public FusionCache Contender { get; }

		public int ExpectedValue => _outcome == FactoryOutcome.FailSafeAfterSerializationError ? FailSafeDefaultValue : 1;

		public int Factory(FusionCacheFactoryExecutionContext<int> ctx)
		{
			switch (_outcome)
			{
				case FactoryOutcome.SkipDistributedCacheWrite:
					ctx.Options.SkipDistributedCacheWrite = true;
					break;
				case FactoryOutcome.SkipDistributedOperations:
					ctx.Options.SkipDistributedCacheWrite = true;
					ctx.Options.SkipDistributedLocker = true;
					break;
				case FactoryOutcome.FailSafeAfterSerializationError:
					// With auto-clone the new value is serialized right after the factory, and a failure there activates fail-safe.
					// The caller's options stay without auto-clone, so the fail-safe value is returned without the serializer.
					ctx.Options.IsFailSafeEnabled = true;
					ctx.Options.EnableAutoClone = true;
					_serializer.SetAlwaysThrow();
					break;
			}

			return 1;
		}

		public void AssertLockReleasedOnce()
		{
			Assert.Single(_ownerLogger.Items, x => x.Message.Contains("[DL] DISTRIBUTED LOCK released"));
		}

		// Without a lock timeout the contender waits for the lock, so a lock that is still held shows up as a cancellation.
		public CancellationTokenSource CreateContenderDeadline()
		{
			var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
			deadline.CancelAfter(TimeSpan.FromSeconds(10));
			return deadline;
		}

		public void Dispose()
		{
			Owner.Dispose();
			Contender.Dispose();
			_locker.Dispose();
		}
	}
}
