using FusionCacheTests.Stuff;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;
using Xunit;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Chaos;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed.Memory;
using ZiggyCreatures.Caching.Fusion.Serialization.SystemTextJson;

namespace FusionCacheTests;

public class EagerRefreshTests
	: AbstractTests
{
	public EagerRefreshTests(ITestOutputHelper output)
		: base(output, null)
	{
	}

	public enum EagerRefreshOutcome
	{
		Refreshed,
		CallerCanceledDuringDistributedRead,
		DeserializationFailure,
		DistributedLockAcquisitionFailure,
		ValueTypeMismatch,
	}

	[Theory]
	[InlineData(EagerRefreshOutcome.Refreshed)]
	[InlineData(EagerRefreshOutcome.CallerCanceledDuringDistributedRead)]
	[InlineData(EagerRefreshOutcome.DeserializationFailure)]
	[InlineData(EagerRefreshOutcome.DistributedLockAcquisitionFailure)]
	[InlineData(EagerRefreshOutcome.ValueTypeMismatch)]
	public async Task EagerRefreshReleasesLocksAsync(EagerRefreshOutcome outcome)
	{
		var token = TestContext.Current.CancellationToken;
		using var scenario = new EagerRefreshScenario(outcome);

		await scenario.Cache.GetOrSetAsync<int>(EagerRefreshScenario.Key, _ => Task.FromResult(1), token: token);
		await Task.Delay(EagerRefreshScenario.EagerRefreshDelay, token);
		scenario.PrepareEagerRefresh();

		// CACHE HIT INSIDE THE EAGER REFRESH WINDOW
		if (outcome == EagerRefreshOutcome.ValueTypeMismatch)
			await Assert.ThrowsAsync<InvalidCastException>(async () => await scenario.Cache.GetOrSetAsync<long>(EagerRefreshScenario.Key, _ => Task.FromResult<long>(scenario.EagerRefreshFactory()), token: scenario.CallerToken));
		else
			Assert.Equal(1, await scenario.Cache.GetOrSetAsync<int>(EagerRefreshScenario.Key, _ => Task.FromResult(scenario.EagerRefreshFactory()), token: scenario.CallerToken));

		await scenario.DistributedCache.ReadReached.WaitAsync(EagerRefreshScenario.Timeout, token);
		scenario.CompleteDistributedRead();
		await scenario.EagerRefreshCompleted.WaitAsync(EagerRefreshScenario.Timeout, token);

		// A LATER MISS MUST REACH ITS FACTORY
		await scenario.Cache.RemoveAsync(EagerRefreshScenario.Key, token: token);
		using var refillCts = CancellationTokenSource.CreateLinkedTokenSource(token);
		refillCts.CancelAfter(EagerRefreshScenario.Timeout);
		Assert.Equal(3, await scenario.Cache.GetOrSetAsync<int>(EagerRefreshScenario.Key, _ => Task.FromResult(3), EagerRefreshScenario.SetupRefill, refillCts.Token));

		Assert.Equal(outcome == EagerRefreshOutcome.Refreshed, scenario.EagerRefreshFactoryCalled);
		scenario.AssertDistributedLockReleased();
	}

	[Theory]
	[InlineData(EagerRefreshOutcome.Refreshed)]
	[InlineData(EagerRefreshOutcome.CallerCanceledDuringDistributedRead)]
	[InlineData(EagerRefreshOutcome.DeserializationFailure)]
	[InlineData(EagerRefreshOutcome.DistributedLockAcquisitionFailure)]
	[InlineData(EagerRefreshOutcome.ValueTypeMismatch)]
	public void EagerRefreshReleasesLocks(EagerRefreshOutcome outcome)
	{
		var token = TestContext.Current.CancellationToken;
		using var scenario = new EagerRefreshScenario(outcome);

		scenario.Cache.GetOrSet<int>(EagerRefreshScenario.Key, _ => 1, token: token);
		Thread.Sleep(EagerRefreshScenario.EagerRefreshDelay);
		scenario.PrepareEagerRefresh();

		// CACHE HIT INSIDE THE EAGER REFRESH WINDOW
		if (outcome == EagerRefreshOutcome.ValueTypeMismatch)
			Assert.Throws<InvalidCastException>(() => { scenario.Cache.GetOrSet<long>(EagerRefreshScenario.Key, _ => scenario.EagerRefreshFactory(), token: scenario.CallerToken); });
		else
			Assert.Equal(1, scenario.Cache.GetOrSet<int>(EagerRefreshScenario.Key, _ => scenario.EagerRefreshFactory(), token: scenario.CallerToken));

		Assert.True(scenario.DistributedCache.WaitForReadReached(EagerRefreshScenario.Timeout));
		scenario.CompleteDistributedRead();
		Assert.True(((IAsyncResult)scenario.EagerRefreshCompleted).AsyncWaitHandle.WaitOne(EagerRefreshScenario.Timeout));

		// A LATER MISS MUST REACH ITS FACTORY
		scenario.Cache.Remove(EagerRefreshScenario.Key, token: token);
		using var refillCts = CancellationTokenSource.CreateLinkedTokenSource(token);
		refillCts.CancelAfter(EagerRefreshScenario.Timeout);
		Assert.Equal(3, scenario.Cache.GetOrSet<int>(EagerRefreshScenario.Key, _ => 3, EagerRefreshScenario.SetupRefill, refillCts.Token));

		Assert.Equal(outcome == EagerRefreshOutcome.Refreshed, scenario.EagerRefreshFactoryCalled);
		scenario.AssertDistributedLockReleased();
	}

	private sealed class EagerRefreshScenario
		: IDisposable
	{
		public const string Key = "foo";
		public static readonly TimeSpan EagerRefreshDelay = TimeSpan.FromMilliseconds(200);
		public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
		private const string LockName = Key + FusionCacheInternalStrings.DefaultDistributedLockerLockNameSuffix;

		private readonly EagerRefreshOutcome _outcome;
		private readonly MemoryDistributedCache _innerDistributedCache = new(Options.Create(new MemoryDistributedCacheOptions()));
		private readonly MemoryDistributedLocker _innerDistributedLocker = new(new MemoryDistributedLockerOptions());
		private readonly ChaosDistributedLocker _distributedLocker;
		private readonly CancellationTokenSource _callerCts = new();
		private readonly TaskCompletionSource _eagerRefreshCompleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
		private volatile bool _eagerRefreshFactoryCalled;

		public EagerRefreshScenario(EagerRefreshOutcome outcome)
		{
			_outcome = outcome;
			_distributedLocker = new ChaosDistributedLocker(_innerDistributedLocker);
			DistributedCache = new GatedDistributedCache(_innerDistributedCache, key => key == Key);

			// NO KEY MODIFIER, SO THAT THE DISTRIBUTED PAYLOAD CAN BE REPLACED BY KEY
			Cache = new FusionCache(new FusionCacheOptions { DistributedCacheKeyModifierMode = CacheKeyModifierMode.None });
			Cache.DefaultEntryOptions.Duration = TimeSpan.FromMinutes(1);
			Cache.DefaultEntryOptions.EagerRefreshThreshold = 0.001f;
			Cache.DefaultEntryOptions.ReThrowDistributedLockerExceptions = true;
			Cache.SetupDistributedCache(DistributedCache, new FusionCacheSystemTextJsonSerializer());
			// WITHOUT A DISTRIBUTED LOCKER, THE CANCELLATION CAN ONLY SURFACE IN THE DISTRIBUTED READ
			if (outcome != EagerRefreshOutcome.CallerCanceledDuringDistributedRead)
				Cache.SetupDistributedLocker(_distributedLocker);

			if (outcome == EagerRefreshOutcome.Refreshed)
				Cache.Events.BackgroundFactorySuccess += (_, _) => _eagerRefreshCompleted.TrySetResult();
			else
				_eagerRefreshCompleted.TrySetResult();
		}

		public FusionCache Cache { get; }
		public GatedDistributedCache DistributedCache { get; }
		public CancellationToken CallerToken => _callerCts.Token;
		public Task EagerRefreshCompleted => _eagerRefreshCompleted.Task;
		public bool EagerRefreshFactoryCalled => _eagerRefreshFactoryCalled;

		// THE DISTRIBUTED LOCKER KEEPS FAILING, AND THE MEMORY LOCK IS TAKEN BEFORE IT
		public static void SetupRefill(FusionCacheEntryOptions options)
		{
			options.SkipDistributedLocker = true;
		}

		public int EagerRefreshFactory()
		{
			_eagerRefreshFactoryCalled = true;
			return 2;
		}

		public void PrepareEagerRefresh()
		{
			if (_outcome == EagerRefreshOutcome.DeserializationFailure)
				_innerDistributedCache.Set(Key, [1, 2, 3], new DistributedCacheEntryOptions());

			if (_outcome == EagerRefreshOutcome.DistributedLockAcquisitionFailure)
				_distributedLocker.SetAlwaysThrow();

			DistributedCache.Enable();
		}

		// THE EAGER REFRESH HOLDS THE MEMORY LOCK AND HAS READ FROM THE DISTRIBUTED CACHE
		public void CompleteDistributedRead()
		{
			if (_outcome == EagerRefreshOutcome.CallerCanceledDuringDistributedRead)
				_callerCts.Cancel();

			DistributedCache.OpenGate();
		}

		// THE EAGER REFRESH RELEASES THE DISTRIBUTED LOCK AFTER THE MEMORY LOCK
		public void AssertDistributedLockReleased()
		{
			Assert.True(SpinWait.SpinUntil(() => _innerDistributedLocker.AcquireLock("contender", "contender", "contender", Key, LockName, TimeSpan.Zero, null, CancellationToken.None) is not null, Timeout));
		}

		public void Dispose()
		{
			DistributedCache.OpenGate();
			Cache.Dispose();
			_innerDistributedLocker.Dispose();
			_callerCts.Dispose();
		}
	}
}
