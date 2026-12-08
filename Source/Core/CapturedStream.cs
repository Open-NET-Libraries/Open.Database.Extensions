namespace Open.Database.Extensions;

// A stream that fills captures (see Capture.cs).
// Its GetAsyncEnumerator is the claim, so a second enumeration, or a run of
// the command by another route, gets the second-run message; while the
// enumerator is open the captures may not be awaited (the loop that reads the
// stream would wait on itself).
// A consumer that stops early does not cancel the read: the reader is closed,
// which reads the rest of the response, the output parameters included.
// The inner stream's dispose waits for its read, so the captures are
// complete when this dispose returns.
/// <summary>
/// The stream of a query that fills captures.
/// </summary>
/// <typeparam name="TItem">The type of the items.</typeparam>
/// <param name="inner">The stream that reads the rows, over the run.</param>
/// <param name="run">The run, claimed by
/// <see cref="GetAsyncEnumerator"/>.</param>
sealed class CapturedStream<TItem>(
	IAsyncEnumerable<TItem> inner,
	CaptureRun run)
	: IAsyncEnumerable<TItem>, IAsyncEnumerator<TItem>, IStallSignal
{
	IAsyncEnumerator<TItem>? _inner;
	Exception? _error;
	int _taken;
	int _disposed;
	bool _ended;

	public TItem Current
		=> _inner!.Current;

	// The inner stream's stall signal, so the Channel and Dataflow pumps
	// see it through the wrapper; none for a stream without a timeout.
	public CancellationToken Expired
		=> (inner as IStallSignal)?.Expired ?? default;

	// Called only after Expired fired, and it fires only for an inner stream that
	// is an IStallSignal: without one it is default, which never fires.
	public TimeoutException ToException()
		=> ((IStallSignal)inner).ToException();

	public IAsyncEnumerator<TItem> GetAsyncEnumerator(
		CancellationToken cancellationToken = default)
	{
		// A second enumeration gets the inner stream's own refusal.
		if (Interlocked.Exchange(ref _taken, 1) != 0)
			return inner.GetAsyncEnumerator(cancellationToken);

		run.Claim();
		run.Enumerating(cancellationToken);
		run.BeginStream();
		try
		{
			_inner = inner.GetAsyncEnumerator(cancellationToken);
		}
		catch (Exception ex)
		{
			run.EndStream();
			run.Settle(ex);
			throw;
		}

		return this;
	}

	public ValueTask<bool> MoveNextAsync()
	{
		ValueTask<bool> next;
		try
		{
			next = _inner!.MoveNextAsync();
		}
		catch (Exception ex)
		{
			_error ??= ex;
			throw;
		}

		if (!next.IsCompletedSuccessfully) return AwaitNext(next);

		bool more = next.Result;
		if (!more) _ended = true;

		return new(more);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	async ValueTask<bool> AwaitNext(ValueTask<bool> next)
	{
		try
		{
			bool more = await next.ConfigureAwait(false);
			if (!more) _ended = true;

			return more;
		}
		catch (Exception ex)
		{
			// The run completes the captures with its own failure; this is
			// for a read that never reached the command (see Settle).
			_error ??= ex;
			throw;
		}
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	public async ValueTask DisposeAsync()
	{
		if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

		if (!_ended && _error is null && !run.OwnerCanceled)
			run.ConsumerStopped = true;

		try
		{
			if (_inner is not null)
				await _inner.DisposeAsync().ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			_error ??= ex;
			throw;
		}
		finally
		{
			run.EndStream();
			run.Settle(_error);
		}
	}
}
