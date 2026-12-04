using FusionCacheTests.Stuff;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Chaos;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed.Memory;
using ZiggyCreatures.Caching.Fusion.Serialization;

namespace FusionCacheTests;

public class DistributedLockerTests
	: AbstractTests
{
	public DistributedLockerTests(ITestOutputHelper output)
		: base(output, null)
	{
	}

	private const string DistributedLockAcquireErrorMessage = "[DL] acquiring the DISTRIBUTED LOCK has thrown an exception";

	[Fact]
	public async Task CallerCancellationWhileAcquiringDistributedLockIsNotLoggedAsErrorAsync()
	{
		var logger = CreateListLogger<FusionCache>(LogLevel.Trace);
		using var callerCts = new CancellationTokenSource();
		var locker = new CallerCancelingDistributedLocker(callerCts);

		using var cache = new FusionCache(new FusionCacheOptions(), logger: logger);
		cache.SetupDistributedLocker(locker);

		// The caller's own token is canceled while parked waiting for the distributed lock
		// (eg: HttpContext.RequestAborted): this is a normal caller cancellation, not a locker error.
		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			await cache.GetOrSetAsync<int>(
				"foo",
				_ => Task.FromResult(42),
				new FusionCacheEntryOptions().SetDurationSec(10),
				token: callerCts.Token
			);
		});

		// The distributed lock path must actually have been exercised...
		Assert.True(locker.AcquireCalls > 0);
		// ...and the caller cancellation must NOT be logged as a distributed lock error.
		Assert.DoesNotContain(logger.Items, x => x.Message.Contains(DistributedLockAcquireErrorMessage));
	}

	[Fact]
	public void CallerCancellationWhileAcquiringDistributedLockIsNotLoggedAsError()
	{
		var logger = CreateListLogger<FusionCache>(LogLevel.Trace);
		using var callerCts = new CancellationTokenSource();
		var locker = new CallerCancelingDistributedLocker(callerCts);

		using var cache = new FusionCache(new FusionCacheOptions(), logger: logger);
		cache.SetupDistributedLocker(locker);

		// The caller's own token is canceled while parked waiting for the distributed lock
		// (eg: HttpContext.RequestAborted): this is a normal caller cancellation, not a locker error.
		Assert.ThrowsAny<OperationCanceledException>(() =>
		{
			cache.GetOrSet<int>(
				"foo",
				_ => 42,
				new FusionCacheEntryOptions().SetDurationSec(10),
				token: callerCts.Token
			);
		});

		// The distributed lock path must actually have been exercised...
		Assert.True(locker.AcquireCalls > 0);
		// ...and the caller cancellation must NOT be logged as a distributed lock error.
		Assert.DoesNotContain(logger.Items, x => x.Message.Contains(DistributedLockAcquireErrorMessage));
	}

	// A distributed locker that mimics Medallion.DistributedLock's BusyWaitHelper when the caller's
	// own CancellationToken is canceled while waiting to acquire the lock: it surfaces an
	// OperationCanceledException driven by that same token (a timeout would instead return null).
	private sealed class CallerCancelingDistributedLocker
		: IFusionCacheDistributedLocker
	{
		private readonly CancellationTokenSource _callerCts;

		public CallerCancelingDistributedLocker(CancellationTokenSource callerCts)
		{
			_callerCts = callerCts;
		}

		public int AcquireCalls;

		public object? AcquireLock(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, TimeSpan timeout, ILogger? logger, CancellationToken token)
		{
			Interlocked.Increment(ref AcquireCalls);
			_callerCts.Cancel();
			token.ThrowIfCancellationRequested();
			return null;
		}

		public async ValueTask<object?> AcquireLockAsync(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, TimeSpan timeout, ILogger? logger, CancellationToken token)
		{
			Interlocked.Increment(ref AcquireCalls);
			_callerCts.Cancel();
			await Task.Yield();
			token.ThrowIfCancellationRequested();
			return null;
		}

		public void ReleaseLock(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, object? lockObj, ILogger? logger, CancellationToken token)
		{
			// EMPTY
		}

		public ValueTask ReleaseLockAsync(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, object? lockObj, ILogger? logger, CancellationToken token)
		{
			return default;
		}

		public void Dispose()
		{
			// EMPTY
		}
	}

	public enum PublicationOutcome
	{
		Written,
		SoftFailure,
		SerializationFailure,
		CircuitBreakerOpen,
	}

	[Theory]
	[InlineData(PublicationOutcome.Written)]
	[InlineData(PublicationOutcome.SoftFailure)]
	[InlineData(PublicationOutcome.SerializationFailure)]
	[InlineData(PublicationOutcome.CircuitBreakerOpen)]
	public async Task PublicationReleasesDistributedLockAsync(PublicationOutcome outcome)
	{
		using var scenario = new LockedPublicationScenario(outcome);

		var call = async () => await scenario.Cache.GetOrSetAsync<int>(LockedPublicationScenario.Key, _ => Task.FromResult(scenario.Factory()), token: TestContext.Current.CancellationToken);

		if (scenario.CallerException is null)
			Assert.Equal(42, await call());
		else
			await Assert.ThrowsAsync(scenario.CallerException, call);

		scenario.AssertLockReleasedOnce();
	}

	[Theory]
	[InlineData(PublicationOutcome.Written)]
	[InlineData(PublicationOutcome.SoftFailure)]
	[InlineData(PublicationOutcome.SerializationFailure)]
	[InlineData(PublicationOutcome.CircuitBreakerOpen)]
	public void PublicationReleasesDistributedLock(PublicationOutcome outcome)
	{
		using var scenario = new LockedPublicationScenario(outcome);

		var call = () => scenario.Cache.GetOrSet<int>(LockedPublicationScenario.Key, _ => scenario.Factory(), token: TestContext.Current.CancellationToken);

		if (scenario.CallerException is null)
			Assert.Equal(42, call());
		else
			Assert.Throws(scenario.CallerException, () => { call(); });

		scenario.AssertLockReleasedOnce();
	}

	[Theory]
	[InlineData(PublicationOutcome.Written)]
	[InlineData(PublicationOutcome.SoftFailure)]
	[InlineData(PublicationOutcome.SerializationFailure)]
	public async Task TimedOutFactoryBackgroundCompletionReleasesDistributedLockAsync(PublicationOutcome outcome)
	{
		using var scenario = new LockedPublicationScenario(outcome, factoryTimesOut: true);
		var factoryGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

		await Assert.ThrowsAsync<SyntheticTimeoutException>(async () =>
		{
			await scenario.Cache.GetOrSetAsync<int>(
				LockedPublicationScenario.Key,
				async _ =>
				{
					await factoryGate.Task;
					return scenario.Factory();
				},
				token: TestContext.Current.CancellationToken
			);
		});

		factoryGate.SetResult();

		scenario.AssertLockReleasedOnce();
	}

	// A cache with a distributed cache and a distributed locker, where the publication that follows a successful factory has a chosen outcome.
	private sealed class LockedPublicationScenario
		: IFusionCacheSerializer, IDisposable
	{
		public const string Key = "foo";
		private const string LockName = Key + FusionCacheInternalStrings.DefaultDistributedLockerLockNameSuffix;

		private readonly IFusionCacheSerializer _serializer = TestsUtils.GetSerializer(SerializerType.SystemTextJson);
		private readonly ChaosDistributedCache _distributedCache = new(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())));
		private readonly MemoryDistributedLocker _locker = new(new MemoryDistributedLockerOptions());
		private readonly ReleaseCountingDistributedLocker _countingLocker;
		private readonly PublicationOutcome _outcome;
		private readonly bool _factoryTimesOut;
		private bool _lockHeldByFactory;
		private bool? _lockHeldByPublication;

		public LockedPublicationScenario(PublicationOutcome outcome, bool factoryTimesOut = false)
		{
			_outcome = outcome;
			_factoryTimesOut = factoryTimesOut;
			_countingLocker = new ReleaseCountingDistributedLocker(_locker);

			Cache = new FusionCache(new FusionCacheOptions
			{
				DistributedCacheCircuitBreakerDuration = outcome == PublicationOutcome.CircuitBreakerOpen ? TimeSpan.FromMinutes(1) : TimeSpan.Zero,
				DefaultEntryOptions = new FusionCacheEntryOptions
				{
					Duration = TimeSpan.FromMinutes(1),
					FactoryHardTimeout = factoryTimesOut ? TimeSpan.FromMilliseconds(100) : Timeout.InfiniteTimeSpan
				}
			});
			Cache.SetupDistributedCache(_distributedCache, this);
			Cache.SetupDistributedLocker(_countingLocker);

			if (outcome == PublicationOutcome.CircuitBreakerOpen)
			{
				// A failed write of another key, which takes no lock, opens the circuit breaker.
				_distributedCache.SetAlwaysThrow();
				Cache.Set("bar", 42, token: TestContext.Current.CancellationToken);
				_distributedCache.SetNeverThrow();
				_lockHeldByPublication = null;
			}
		}

		public FusionCache Cache { get; }

		// A serialization failure is never swallowed: a caller that waits for the publication observes it.
		public Type? CallerException => _outcome == PublicationOutcome.SerializationFailure ? typeof(FusionCacheSerializationException) : null;

		public int Factory()
		{
			_lockHeldByFactory = _locker.IsLockHeld(LockName);

			// The distributed cache fails only after the lock was acquired and the factory succeeded.
			if (_outcome == PublicationOutcome.SoftFailure)
				_distributedCache.SetAlwaysThrow();

			return 42;
		}

		public void AssertLockReleasedOnce()
		{
			// Only the background completion of a timed-out factory may still be running when the call returns.
			Assert.True(SpinWait.SpinUntil(CanAcquireLock, _factoryTimesOut ? TimeSpan.FromSeconds(5) : TimeSpan.Zero));
			Assert.True(_lockHeldByFactory);
			// An open circuit breaker skips the publication, possibly before the entry is serialized.
			Assert.True(_lockHeldByPublication ?? _outcome == PublicationOutcome.CircuitBreakerOpen);
			// The background completion has its own release, which would follow the first one at once.
			Assert.False(SpinWait.SpinUntil(() => _countingLocker.ReleaseCount > 1, _factoryTimesOut ? TimeSpan.FromMilliseconds(250) : TimeSpan.Zero));
		}

		// What another node does: try to take the same lock without waiting.
		private bool CanAcquireLock()
		{
			return _locker.AcquireLock("contender", "contender", "contender", Key, LockName, TimeSpan.Zero, null, CancellationToken.None) is not null;
		}

		// The entry is serialized inside the publication, right before the distributed cache write.
		public byte[] Serialize<T>(T? obj)
		{
			_lockHeldByPublication = _locker.IsLockHeld(LockName);

			if (_outcome == PublicationOutcome.SerializationFailure)
				throw new InvalidOperationException("Serialization failed");

			return _serializer.Serialize(obj);
		}

		public ValueTask<byte[]> SerializeAsync<T>(T? obj, CancellationToken token = default)
		{
			return new ValueTask<byte[]>(Serialize(obj));
		}

		public T? Deserialize<T>(byte[] data)
		{
			return _serializer.Deserialize<T>(data);
		}

		public ValueTask<T?> DeserializeAsync<T>(byte[] data, CancellationToken token = default)
		{
			return _serializer.DeserializeAsync<T>(data, token);
		}

		public void Dispose()
		{
			Cache.Dispose();
			_locker.Dispose();
		}
	}

	private sealed class ReleaseCountingDistributedLocker
		: IFusionCacheDistributedLocker
	{
		private readonly IFusionCacheDistributedLocker _locker;
		private int _releaseCount;

		public ReleaseCountingDistributedLocker(IFusionCacheDistributedLocker locker)
		{
			_locker = locker;
		}

		public int ReleaseCount => Volatile.Read(ref _releaseCount);

		public object? AcquireLock(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, TimeSpan timeout, ILogger? logger, CancellationToken token)
		{
			return _locker.AcquireLock(cacheName, cacheInstanceId, operationId, key, lockName, timeout, logger, token);
		}

		public ValueTask<object?> AcquireLockAsync(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, TimeSpan timeout, ILogger? logger, CancellationToken token)
		{
			return _locker.AcquireLockAsync(cacheName, cacheInstanceId, operationId, key, lockName, timeout, logger, token);
		}

		public void ReleaseLock(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, object? lockObj, ILogger? logger, CancellationToken token)
		{
			Interlocked.Increment(ref _releaseCount);
			_locker.ReleaseLock(cacheName, cacheInstanceId, operationId, key, lockName, lockObj, logger, token);
		}

		public ValueTask ReleaseLockAsync(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, object? lockObj, ILogger? logger, CancellationToken token)
		{
			Interlocked.Increment(ref _releaseCount);
			return _locker.ReleaseLockAsync(cacheName, cacheInstanceId, operationId, key, lockName, lockObj, logger, token);
		}

		public void Dispose()
		{
			// EMPTY: THE INNER LOCKER IS OWNED BY THE SCENARIO
		}
	}
}
