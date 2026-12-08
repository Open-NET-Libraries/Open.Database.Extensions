using System.Threading.Channels;

namespace Open.Database.Extensions.Core;

// A write loop that waits for room in a full target is not pulling, so it cannot learn of an expiry from MoveNextAsync.
/// <summary>
/// Lets a sibling package learn that a <c>Stream</c> read stopped because the consumer made no pull in time.
/// </summary>
/// <remarks>A write loop that waits for room checks the stream for this interface and waits with a token linked to <see cref="Expired"/>.</remarks>
internal interface IStallSignal
{
	/// <summary>
	/// Gets a token that is canceled when the stream stops because the consumer made no pull in time, and never otherwise.
	/// It is <see cref="CancellationToken.None"/> when the stream has no timeout.
	/// </summary>
	CancellationToken Expired { get; }

	/// <summary>
	/// Creates the exception the stream throws on the pull that follows an expiry.
	/// </summary>
	/// <returns>The <see cref="TimeoutException"/>.</returns>
	TimeoutException ToException();
}

/// <summary>
/// What a write loop does with the <see cref="IStallSignal"/> of the stream it reads.
/// </summary>
internal static class StallSignal
{
	// A token that ends a wait when the caller cancels or the stream expires;
	// null when no expiry can fire (the plain wait needs nothing created).
	public static CancellationTokenSource? Link(
		IStallSignal? signal,
		CancellationToken cancellationToken)
		=> signal?.Expired.CanBeCanceled is true
			? CancellationTokenSource.CreateLinkedTokenSource(
				cancellationToken,
				signal.Expired)
			: null;

	// A canceled wait that was the expiry, not the caller: the stream's own
	// exception is the one to throw.
	public static bool ExpiredWithoutCancel(
		IStallSignal signal,
		CancellationToken cancellationToken)
		=> signal.Expired.IsCancellationRequested
			&& !cancellationToken.IsCancellationRequested;
}

/// <summary>
/// The sizes of the stream buffer and the exceptions of a stream with a stall timeout (this one and <see cref="DirectStream{T}"/>), kept out of the generic <see cref="StallStream{T}"/> so they are one value for every row type.
/// </summary>
internal static class StallStream
{
	public static TimeoutException TimeoutFor(TimeSpan stall)
		=> new($"The consumer made no pull for {stall} while the reader and the connection were held; the read was stopped.");

	/// <summary>A stream is enumerated a second time.</summary>
	public const string EnumeratedTwiceMessage
		= "This stream can be enumerated only once. "
		+ "Call ToListAsync() or ToPooledBuffer() to read the rows more than once.";

	public static InvalidOperationException EnumeratedTwice()
		=> new(EnumeratedTwiceMessage);

	/// <summary>
	/// Gets the buffer size, in rows, unless the caller asks for another one.
	/// </summary>
	/// <remarks>
	/// A ceiling against a read that outruns its consumer without bound: it counts rows, not bytes.
	/// The read holds one more row while it waits for room, so it runs at most this many rows plus one ahead.
	/// A buffer this size lets the read ride out a slow consumer instead of waiting on every row.
	/// </remarks>
	public const int DefaultBufferSize = 1024;
}

// The producer reads ahead of the consumer until the channel holds the buffer size in rows, and then waits for room, holding one more row. That wait is the stall, and it is measured on the producer's own side:
// when it lasts stallTimeout the producer stops the read from inside its own handler, so the cleanup of the query runs on the thread that owns the reader.
// Only the channel, the expiry and disposal flags and the cancellation sources are shared between the two sides.
/// <summary>
/// The rows of a query, one at a time, read by a producer that holds the reader while the consumer pulls.
/// </summary>
/// <remarks>
/// The producer runs ahead of the consumer, which never touches the reader, by up to the buffer size it was given
/// (<see cref="StallStream.DefaultBufferSize"/> unless the caller set it) in the channel, plus the one row it holds while it waits for room.
/// </remarks>
internal sealed class StallStream<T> : IAsyncEnumerable<T>, IStallSignal
{
	readonly MappedQueryCore<T> _query;
	readonly TimeSpan _stall;
	readonly int _bufferSize;
	readonly bool _finite;
	readonly CancellationToken _caller;

	// Cancelled when the stream expires; the sibling packages read it.
	readonly CancellationTokenSource? _expiredSource;

	int _taken;
	int _expired;
	int _disposed;

	// The enumeration's own state, set when it starts.
	ChannelWriter<T>? _writer;
	CancellationTokenSource? _read;

	// Captured only: the consumer's stop, linked to _read. It ends the
	// hand-off waits instead of a cancel of _read, which would cancel the
	// command, and a cancelled command gives no output parameters.
	CancellationTokenSource? _stop;
	CancellationTokenSource? _wait;
	CancellationToken _enumeration;
	ReaderAbandon? _abandon;

	public StallStream(
		MappedQueryCore<T> query,
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken caller)
	{
		_query = query;
		_stall = stallTimeout;
		_bufferSize = bufferSize;
		_caller = caller;

		// An infinite timeout, or one over the longest a timer can count, starts no timer and no signal source.
		_finite = stallTimeout != Timeout.InfiniteTimeSpan
			&& stallTimeout.TotalMilliseconds <= int.MaxValue;

		if (_finite) _expiredSource = new CancellationTokenSource();
	}

	public CancellationToken Expired
		=> _expiredSource?.Token ?? default;

	public TimeoutException ToException()
		=> StallStream.TimeoutFor(_stall);

	public IAsyncEnumerator<T> GetAsyncEnumerator(
		CancellationToken cancellationToken = default)
	{
		if (Interlocked.Exchange(ref _taken, 1) != 0)
			throw StallStream.EnumeratedTwice();

		return Read(cancellationToken);
	}

	async IAsyncEnumerator<T> Read(CancellationToken cancellationToken)
	{
		// A token that is already canceled starts nothing: no producer, so no command and no connection.
		cancellationToken.ThrowIfCancellationRequested();
		_caller.ThrowIfCancellationRequested();

		var channel = Channel.CreateBounded<T>(
			new BoundedChannelOptions(_bufferSize)
			{
				SingleReader = true,
				SingleWriter = true,
				FullMode = BoundedChannelFullMode.Wait,
				AllowSynchronousContinuations = false,
			});

		// Here, not in the producer: a TransactionScope without async flow is seen only on the consumer's thread.
		_abandon = _query.NewAbandon();
		_enumeration = cancellationToken;
		_writer = channel.Writer;
		_read = CancellationTokenSource.CreateLinkedTokenSource(_caller, cancellationToken);
		if (_query.CapturedRun is not null)
		{
			_stop = CancellationTokenSource.CreateLinkedTokenSource(
				_read.Token);
		}

		if (_finite)
		{
			_wait = CancellationTokenSource.CreateLinkedTokenSource(
				HandOffToken);
		}

		Task producer = StartProducer(channel.Writer);
		try
		{
			ChannelReader<T> reader = channel.Reader;
			while (true)
			{
				// A cancel always wins over an expiry that arrives with it.
				cancellationToken.ThrowIfCancellationRequested();
				_caller.ThrowIfCancellationRequested();

				// Nothing more is delivered once the stream has expired:
				// the next pull is the one that reports it.
				if (Volatile.Read(ref _expired) != 0) throw ToException();

				if (reader.TryRead(out T? row))
				{
					yield return row;
					continue;
				}

				// False: the producer ended without a failure and every row was read.
				// A failure or a cancel is thrown here, after the rows that were delivered.
				if (!await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
					yield break;
			}
		}
		finally
		{
			Volatile.Write(ref _disposed, 1);
			try { (_stop ?? _read).Cancel(); }
			catch { }

			// The producer never faults: it catches everything and completes the channel with it.
			try { await producer.ConfigureAwait(false); }
			finally
			{
				_wait?.Dispose();
				_stop?.Dispose();
				_read.Dispose();
			}
		}
	}

	[SuppressMessage("Roslynator", AnalyzerIds.RCS1229)]
	Task StartProducer(ChannelWriter<T> writer)
	{
		// StartNew plus Unwrap, not Task.Run: it keeps TaskScheduler.Current, as the buffered reads do.
		try
		{
			return Task.Factory.StartNew(
				() => ProduceAsync(writer),
				CancellationToken.None,
				TaskCreationOptions.DenyChildAttach,
				TaskScheduler.Current)
				.Unwrap();
		}
		catch
		{
			_wait?.Dispose();
			_stop?.Dispose();
			_read!.Dispose();
			throw;
		}
	}

	async Task ProduceAsync(ChannelWriter<T> writer)
	{
		Exception? error = null;
		try
		{
			await _query
				.ReadAsync(PumpAsync, _abandon, _read!.Token)
				.ConfigureAwait(false);
		}
		catch (OperationCanceledException ex) when (_caller.IsCancellationRequested)
		{
			error = new OperationCanceledException(ex.Message, ex, _caller);
		}
		catch (OperationCanceledException ex) when (_enumeration.IsCancellationRequested)
		{
			error = new OperationCanceledException(ex.Message, ex, _enumeration);
		}
		catch (Exception) when (Volatile.Read(ref _expired) != 0)
		{
			// The wait ran out: that is the read's error, whatever the cleanup after it threw.
			error = ToException();
		}
		catch (OperationCanceledException) when (Volatile.Read(ref _disposed) != 0)
		{
			// The owner asked for this: not an error.
		}
		catch (Exception ex)
		{
			error = ex;
		}

		writer.TryComplete(error);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	async ValueTask PumpAsync(IAsyncEnumerable<T> rows, CancellationToken token)
	{
		await foreach (T row in rows.WithCancellation(token).ConfigureAwait(false))
			await HandOffAsync(row, token).ConfigureAwait(false);
	}

	// The token of the hand-off waits: the consumer's stop when captured,
	// else the read's own.
	CancellationToken HandOffToken
		=> (_stop ?? _read)!.Token;

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	async ValueTask HandOffAsync(T row, CancellationToken token)
	{
		ChannelWriter<T> writer = _writer!;

		// Captured: the consumer stopped, so nothing more is handed off.
		// The run delivers the captures once the reader is closed.
		if (_stop is { } stop)
		{
			stop.Token.ThrowIfCancellationRequested();
			token = stop.Token;
		}

		// Room in the channel: the consumer is keeping up and nothing waits.
		if (writer.TryWrite(row)) return;

		if (_wait is null)
		{
			await writer.WriteAsync(row, token).ConfigureAwait(false);
			return;
		}

		// A timer that fired after the previous wait ended and before it was disarmed: the consumer had pulled,
		// so the source is replaced and no expiry is reported.
		if (_wait.IsCancellationRequested)
		{
			token.ThrowIfCancellationRequested();
			_wait.Dispose();
			_wait = CancellationTokenSource.CreateLinkedTokenSource(
				HandOffToken);
		}

		// The wait is the stall. A cancel of the read ends it too, and is told apart from an expiry below.
		_wait.CancelAfter(_stall);
		try
		{
			await writer.WriteAsync(row, _wait.Token).ConfigureAwait(false);
		}
		catch (OperationCanceledException) when (!token.IsCancellationRequested)
		{
			throw Expire();
		}

		_wait.CancelAfter(Timeout.InfiniteTimeSpan);
	}

	TimeoutException Expire()
	{
		Volatile.Write(ref _expired, 1);

		// The token is canceled first; the exception then leaves the handler and the query's own cleanup runs on this side.
		// With CancelOnEarlyStop(), the exception also cancels the command (see ReaderAbandon).
		try { _read!.Cancel(); }
		catch { }

		try { _expiredSource!.Cancel(); }
		catch { }

		return ToException();
	}
}
