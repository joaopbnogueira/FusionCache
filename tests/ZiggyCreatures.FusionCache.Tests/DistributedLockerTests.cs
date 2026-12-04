using FusionCacheTests.Stuff;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Backplane.Memory;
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

	public enum CallerCancellation
	{
		None,
		InsideFailingFactory,
		BeforePublication,
		DuringPublication,
	}

	public static TheoryData<CallerCancellation, bool> CallerCancellationScenarios => new MatrixTheoryData<CallerCancellation, bool>(Enum.GetValues<CallerCancellation>(), [false, true]);

	[Theory]
	[MemberData(nameof(CallerCancellationScenarios))]
	public async Task CallerCancellationReleasesDistributedLockAsync(CallerCancellation cancellation, bool allowBackgroundDistributedCacheOperations)
	{
		using var scenario = new PublicationScenario(cancellation, allowBackgroundDistributedCacheOperations);

		var call = async () => await scenario.Cache.GetOrSetAsync<int>(PublicationScenario.Key, _ => Task.FromResult(scenario.Factory()), token: scenario.CallerToken);

		if (scenario.CallerObservesCancellation)
			await Assert.ThrowsAnyAsync<OperationCanceledException>(call);
		else
			Assert.Equal(42, await call());

		scenario.AssertLockReleased();
	}

	[Theory]
	[MemberData(nameof(CallerCancellationScenarios))]
	public void CallerCancellationReleasesDistributedLock(CallerCancellation cancellation, bool allowBackgroundDistributedCacheOperations)
	{
		using var scenario = new PublicationScenario(cancellation, allowBackgroundDistributedCacheOperations);

		var call = () => scenario.Cache.GetOrSet<int>(PublicationScenario.Key, _ => scenario.Factory(), token: scenario.CallerToken);

		if (scenario.CallerObservesCancellation)
			Assert.ThrowsAny<OperationCanceledException>(() => { call(); });
		else
			Assert.Equal(42, call());

		scenario.AssertLockReleased();
	}

	// A cache with a distributed cache, a backplane and a distributed locker, where the caller's token is canceled at a chosen point of a GetOrSet call.
	private sealed class PublicationScenario
		: IFusionCacheSerializer, IDisposable
	{
		public const string Key = "foo";
		private const string LockName = Key + FusionCacheInternalStrings.DefaultDistributedLockerLockNameSuffix;

		private readonly IFusionCacheSerializer _serializer = TestsUtils.GetSerializer(SerializerType.SystemTextJson);
		private readonly MemoryDistributedLocker _locker = new(new MemoryDistributedLockerOptions());
		private readonly CancellationTokenSource _callerCts = new();
		private readonly CallerCancellation _cancellation;
		private readonly bool _isBackground;
		private bool _lockHeldByFactory;
		private bool _lockHeldByDistributedSet;
		private int _distributedSetCount;
		private int _backplanePublishCount;

		public PublicationScenario(CallerCancellation cancellation, bool allowBackgroundDistributedCacheOperations)
		{
			_cancellation = cancellation;
			_isBackground = allowBackgroundDistributedCacheOperations;

			Cache = new FusionCache(new FusionCacheOptions
			{
				EnableSyncEventHandlersExecution = true,
				WaitForInitialBackplaneSubscribe = true,
				DefaultEntryOptions = new FusionCacheEntryOptions
				{
					Duration = TimeSpan.FromMinutes(1),
					AllowBackgroundDistributedCacheOperations = allowBackgroundDistributedCacheOperations,
					AllowBackgroundBackplaneOperations = false
				}
			});
			Cache.SetupDistributedCache(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())), this);
			Cache.SetupBackplane(new MemoryBackplane(new MemoryBackplaneOptions { ConnectionId = Guid.NewGuid().ToString("N") }));
			// The factory failure path releases with the caller's token: that control keeps a locker that ignores it.
			Cache.SetupDistributedLocker(cancellation == CallerCancellation.InsideFailingFactory ? _locker : new ReleaseTokenHonoringDistributedLocker(_locker));

			// The memory level is written after the factory succeeded and before the publication starts.
			Cache.Events.Memory.Set += (_, _) => CancelCallerWhen(CallerCancellation.BeforePublication);
			Cache.Events.Distributed.Set += (_, _) =>
			{
				_lockHeldByDistributedSet = _locker.IsLockHeld(LockName);
				Interlocked.Increment(ref _distributedSetCount);
			};
			Cache.Events.Backplane.MessagePublished += (_, _) => Interlocked.Increment(ref _backplanePublishCount);
		}

		public FusionCache Cache { get; }

		public CancellationToken CallerToken => _callerCts.Token;

		// A caller that does not wait for the publication only observes a cancellation that precedes it.
		public bool CallerObservesCancellation => _cancellation switch
		{
			CallerCancellation.None => false,
			CallerCancellation.DuringPublication => _isBackground == false,
			_ => true
		};

		public int Factory()
		{
			_lockHeldByFactory = _locker.IsLockHeld(LockName);
			CancelCallerWhen(CallerCancellation.InsideFailingFactory);
			CallerToken.ThrowIfCancellationRequested();
			return 42;
		}

		public void AssertLockReleased()
		{
			// A publication that started completes: distributed cache write, lock release, backplane notification.
			var publicationCount = _cancellation is CallerCancellation.None or CallerCancellation.DuringPublication ? 1 : 0;

			// Only a background publication may still be running when the call returns.
			var timeout = _isBackground ? TimeSpan.FromSeconds(5) : TimeSpan.Zero;

			Assert.True(_lockHeldByFactory);
			Assert.True(SpinWait.SpinUntil(() => _locker.IsLockHeld(LockName) == false && Volatile.Read(ref _backplanePublishCount) == publicationCount, timeout));
			Assert.Equal(publicationCount, Volatile.Read(ref _distributedSetCount));
			Assert.Equal(publicationCount == 1, _lockHeldByDistributedSet);
		}

		private void CancelCallerWhen(CallerCancellation cancellation)
		{
			if (_cancellation == cancellation)
				_callerCts.Cancel();
		}

		// The entry is serialized inside the publication, before the distributed cache write.
		public byte[] Serialize<T>(T? obj)
		{
			CancelCallerWhen(CallerCancellation.DuringPublication);
			return _serializer.Serialize(obj);
		}

		public ValueTask<byte[]> SerializeAsync<T>(T? obj, CancellationToken token = default)
		{
			CancelCallerWhen(CallerCancellation.DuringPublication);
			return _serializer.SerializeAsync(obj, token);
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
			_callerCts.Dispose();
		}
	}

	// A distributed locker that, like the ones that honor the token, does not release when the token is canceled.
	private sealed class ReleaseTokenHonoringDistributedLocker
		: IFusionCacheDistributedLocker
	{
		private readonly IFusionCacheDistributedLocker _locker;

		public ReleaseTokenHonoringDistributedLocker(IFusionCacheDistributedLocker locker)
		{
			_locker = locker;
		}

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
			token.ThrowIfCancellationRequested();
			_locker.ReleaseLock(cacheName, cacheInstanceId, operationId, key, lockName, lockObj, logger, token);
		}

		public ValueTask ReleaseLockAsync(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, object? lockObj, ILogger? logger, CancellationToken token)
		{
			token.ThrowIfCancellationRequested();
			return _locker.ReleaseLockAsync(cacheName, cacheInstanceId, operationId, key, lockName, lockObj, logger, token);
		}

		public void Dispose()
		{
			// EMPTY: THE INNER LOCKER IS OWNED BY THE SCENARIO
		}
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
}
