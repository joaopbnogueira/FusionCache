using FusionCacheTests.Stuff;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed.Memory;

namespace FusionCacheTests;

public class DistributedLockerReleaseTokenTests
{
	public enum CallerCancellation
	{
		// The factory fails: the lock is released while the exception propagates.
		InsideFailingFactory,
		// The factory fails and fail-safe returns the default value: the lock is released without an exception.
		AfterFailSafeActivation,
		// The factory succeeds: the lock is released after the distributed cache write.
		AfterDistributedCacheWrite,
	}

	[Theory]
	[InlineData(CallerCancellation.InsideFailingFactory)]
	[InlineData(CallerCancellation.AfterFailSafeActivation)]
	[InlineData(CallerCancellation.AfterDistributedCacheWrite)]
	public async Task DistributedLockIsReleasedWhenTheCallerTokenIsCanceledAsync(CallerCancellation cancellation)
	{
		using var scenario = new CanceledCallerScenario(cancellation);

		try
		{
			await scenario.Owner.GetOrSetAsync<int>(CanceledCallerScenario.Key, _ => Task.FromResult(scenario.Factory()), CanceledCallerScenario.FailSafeDefaultValue, token: scenario.CallerToken);
		}
		catch (OperationCanceledException)
		{
			// Whether the caller observes its own cancellation depends on where it happens.
		}

		using var deadline = scenario.CreateContenderDeadline();
		Assert.Equal(2, await scenario.Contender.GetOrSetAsync<int>(CanceledCallerScenario.Key, _ => Task.FromResult(2), token: deadline.Token));

		scenario.AssertLockReleasedAtFirstAttempt();
	}

	[Theory]
	[InlineData(CallerCancellation.InsideFailingFactory)]
	[InlineData(CallerCancellation.AfterFailSafeActivation)]
	[InlineData(CallerCancellation.AfterDistributedCacheWrite)]
	public void DistributedLockIsReleasedWhenTheCallerTokenIsCanceled(CallerCancellation cancellation)
	{
		using var scenario = new CanceledCallerScenario(cancellation);

		try
		{
			scenario.Owner.GetOrSet<int>(CanceledCallerScenario.Key, _ => scenario.Factory(), CanceledCallerScenario.FailSafeDefaultValue, token: scenario.CallerToken);
		}
		catch (OperationCanceledException)
		{
			// Whether the caller observes its own cancellation depends on where it happens.
		}

		using var deadline = scenario.CreateContenderDeadline();
		Assert.Equal(2, scenario.Contender.GetOrSet<int>(CanceledCallerScenario.Key, _ => 2, token: deadline.Token));

		scenario.AssertLockReleasedAtFirstAttempt();
	}

	// Two caches that share a distributed locker which honors the token on release: the owner's token is canceled at a chosen point of a GetOrSet call, then the contender must be able to take the same lock.
	private sealed class CanceledCallerScenario
		: ILogger<FusionCache>, IDisposable
	{
		public const string Key = "foo";
		public const int FailSafeDefaultValue = -1;

		// A cancellation during the write makes the write itself throw, so this log is the only point between the write and the lock release.
		private const string DistributedCacheWriteCompletedMessage = "[DC] after setting entry in distributed";

		private readonly MemoryDistributedLocker _locker = new(new MemoryDistributedLockerOptions());
		private readonly ReleaseTokenHonoringDistributedLocker _ownerLocker;
		private readonly CancellationTokenSource _callerCts = new();
		private readonly CallerCancellation _cancellation;

		public CanceledCallerScenario(CallerCancellation cancellation)
		{
			_cancellation = cancellation;
			_ownerLocker = new ReleaseTokenHonoringDistributedLocker(_locker);

			// Sync event handlers: the FailSafeActivate handler must cancel the caller's token before the lock release.
			Owner = new FusionCache(new FusionCacheOptions
			{
				EnableSyncEventHandlersExecution = true,
				DefaultEntryOptions = new FusionCacheEntryOptions
				{
					Duration = TimeSpan.FromMinutes(1),
					IsFailSafeEnabled = cancellation == CallerCancellation.AfterFailSafeActivation
				}
			}, logger: this);
			Owner.SetupDistributedCache(new MemoryDistributedCache(Options.Create(new MemoryDistributedCacheOptions())), TestsUtils.GetSerializer(SerializerType.SystemTextJson));
			Owner.SetupDistributedLocker(_ownerLocker);
			Owner.Events.FailSafeActivate += (_, _) => CancelCallerWhen(CallerCancellation.AfterFailSafeActivation);

			// No distributed cache: the contender has to take the lock and run its own factory.
			Contender = new FusionCache(new FusionCacheOptions());
			Contender.SetupDistributedLocker(_locker);
		}

		public FusionCache Owner { get; }

		public FusionCache Contender { get; }

		public CancellationToken CallerToken => _callerCts.Token;

		public int Factory()
		{
			CancelCallerWhen(CallerCancellation.InsideFailingFactory);
			CallerToken.ThrowIfCancellationRequested();

			if (_cancellation == CallerCancellation.AfterFailSafeActivation)
				throw new InvalidOperationException("Factory failed");

			return 1;
		}

		public bool IsEnabled(LogLevel logLevel)
		{
			return true;
		}

		public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
		{
			if (formatter(state, exception).Contains(DistributedCacheWriteCompletedMessage))
				CancelCallerWhen(CallerCancellation.AfterDistributedCacheWrite);
		}

		public IDisposable? BeginScope<TState>(TState state)
			where TState : notnull
		{
			return null;
		}

		// Call it after the contender took the lock: the sync distributed action runs on a pool thread, so the canceled owner call can return before the release.
		public void AssertLockReleasedAtFirstAttempt()
		{
			Assert.True(CallerToken.IsCancellationRequested);
			Assert.Equal(1, _ownerLocker.ReleaseCalls);
		}

		// Without a lock timeout the contender waits for the lock, so a lock that is still held shows up as a cancellation.
		public CancellationTokenSource CreateContenderDeadline()
		{
			var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
			deadline.CancelAfter(TimeSpan.FromSeconds(5));
			return deadline;
		}

		public void Dispose()
		{
			Owner.Dispose();
			Contender.Dispose();
			_locker.Dispose();
			_callerCts.Dispose();
		}

		private void CancelCallerWhen(CallerCancellation cancellation)
		{
			if (_cancellation == cancellation)
				_callerCts.Cancel();
		}
	}

	// A locker that passes the token to its unlock call, as a network locker can do.
	private sealed class ReleaseTokenHonoringDistributedLocker
		: IFusionCacheDistributedLocker
	{
		private readonly IFusionCacheDistributedLocker _locker;

		public int ReleaseCalls;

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
			Interlocked.Increment(ref ReleaseCalls);
			token.ThrowIfCancellationRequested();
			_locker.ReleaseLock(cacheName, cacheInstanceId, operationId, key, lockName, lockObj, logger, token);
		}

		public ValueTask ReleaseLockAsync(string cacheName, string cacheInstanceId, string operationId, string key, string lockName, object? lockObj, ILogger? logger, CancellationToken token)
		{
			Interlocked.Increment(ref ReleaseCalls);
			token.ThrowIfCancellationRequested();
			return _locker.ReleaseLockAsync(cacheName, cacheInstanceId, operationId, key, lockName, lockObj, logger, token);
		}

		public void Dispose()
		{
			// The scenario owns the inner locker.
		}
	}
}
