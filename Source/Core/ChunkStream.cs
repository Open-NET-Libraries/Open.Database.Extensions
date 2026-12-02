using System.Threading.Channels;

namespace Open.Database.Extensions.Core;

/// <summary>
/// The chunk stream behind <c>ToPooledBufferStream</c> (and, flattened,
/// behind <c>ToPooledStream</c>): one consumer, one chunk at a time.
/// </summary>
/// <remarks>
/// Reads the query into pooled chunks for one consumer. The connection is
/// closed when the read ends, however slowly the consumer reads.
/// Dispose the enumerator (<see langword="await"/> <see langword="foreach"/>
/// does, also on a <see langword="break"/>): it cancels the read and waits for
/// the provider call in progress to return before the arrays go back to the
/// pool. An enumerator that is abandoned without being disposed gives nothing
/// back, and its read continues to the end of the query.
/// A cancel of the caller's token is thrown at the consumer's next step, after
/// the chunks that were already delivered.
/// </remarks>
/// <typeparam name="T">The type of each row.</typeparam>
/// <param name="query">The query to read.</param>
/// <param name="config">Rents, seals and releases the pooled chunks.</param>
/// <param name="caller">The caller's cancellation token.</param>
// Who does what.
// The consumer runs the iterator.
// The first MoveNextAsync starts one ChunkProducer<T>
// on a thread of the ambient task scheduler (normally the thread pool); the
// producer is the only writer.
// The channel between them is unbounded and has one writer and one reader,
// so the producer never waits for the consumer: the query is read at full
// speed and the connection ODX opened is closed when the read ends, however
// slowly the consumer goes.
//
// Who owns each array.
// The producer owns the buffer it is filling.
// Publishing it (a channel write) hands it over; the channel owns it until
// the consumer takes it; the consumer owns it until the next step (or the
// end of the iterator), which releases it.
// An array therefore goes back to its pool exactly once, and only when
// nothing can write or read it any more.
//
// How it ends.
// The iterator's finally runs when the consumer finishes,
// fails, breaks out of its loop, or disposes the enumerator
// (await foreach does that for a
// break).
// It marks the target disposed first (so the producer treats the cancel it
// is about to receive as asked for, and does not report it), cancels the
// producer (the linked token reaches the query itself), waits for the
// producer (so nothing can write any more), and only then releases every
// array still in the channel.
//
// The wait has no timeout, on purpose (an await in a
// finally is legal; only a yield is
// not): correctness, meaning no array goes back while the producer might
// still write, comes before promptness.
// So a break or a dispose waits for the provider call in progress (the
// execute, or a read) to return.
// A provider that ignores the cancel token delays it by that call.
// After that the producer stops at the next chunk boundary at the latest:
// the read loop checks the token per row in the default read mode, the
// provider does in the async read mode, and the producer checks once per
// chunk (a stream's chunks are by default 16 to 4,096 rows).
//
// A pool whose Return throws surfaces at the release (the next step,
// or the dispose) and replaces what the consumer was already about to see;
// with clearing on, a chunk of 128 KB or more of rows (value rows included) goes through
// the background queue, where one that throws is swallowed instead.
// Every other chunk is still released; an array the pool refused to take is
// left to the garbage collector.
// A caller's own cancel is different: the producer reports it through the
// channel, so the consumer's next step throws it, after the chunks that
// were already delivered.
//
// An iterator that was never started starts nothing and owns nothing.
// So does one whose token was already cancelled at its first step: that is
// checked before the producer starts, so no command is run and no
// connection is opened.
//
// Invariants worth knowing.
//
// - The target must be disposed before the producer is cancelled:
//   the producer swallows a cancel only while its target says it is
//   disposed; otherwise a cancel that the stream caused would reach the
//   consumer as an error.
// - StreamTarget<T> refuses a publish only once it is disposed (an
//   unbounded channel with one writer always accepts), and the producer
//   then releases the refused chunk itself.
//   A captured read is not cancelled by the dispose (the cancel would lose
//   the output parameters): the refusal is what stops it, at the next chunk.
//   Every array the target took is in the channel or with the consumer;
//   nothing is returned until the producer has ended, and the drain (after
//   it) releases what the consumer did not take.
// - The producer's first step runs on a thread of the current scheduler (see
//   ChunkProducer<T>).
//
// Abandoning.
// A stream whose enumerator is abandoned without being disposed gives
// nothing back (there is no finalizer): the producer keeps reading the
// whole query into the unbounded channel, so the connection is held
// until that read ends, and the arrays stay reachable until the producer
// exits and the channel is garbage; they are then collected, not returned
// to the pool.
// Always dispose the enumerator (await
// foreach does).
internal sealed class ChunkStream<T>(
	MappedQueryCore<T> query,
	ChunkConfig<T> config,
	CancellationToken caller)
	: IAsyncEnumerable<ReadOnlyMemory<T>>
{
	int _taken;

	/// <summary>Starts the one enumeration this stream allows.</summary>
	/// <param name="cancellationToken">Stops the enumeration.</param>
	/// <returns>The enumerator over the chunks.</returns>
	/// <exception cref="InvalidOperationException">
	/// The stream was enumerated before.
	/// </exception>
	public IAsyncEnumerator<ReadOnlyMemory<T>> GetAsyncEnumerator(
		CancellationToken cancellationToken = default)
	{
		// The one-shot guard is here, not in the iterator: an iterator body runs
		// at the first step, and the second call must throw at the call.
		if (Interlocked.Exchange(ref _taken, 1) != 0)
		{
			throw new InvalidOperationException(
				"This stream can be enumerated only once."
				+ " Call ToPooledBuffer() to read it many times.");
		}

		return Read(cancellationToken);
	}

	/// <summary>The iterator: starts the producer and yields its chunks.</summary>
	/// <param name="cancellationToken">Stops the enumeration.</param>
	/// <returns>The enumerator over the chunks.</returns>
	/// <exception cref="OperationCanceledException">
	/// The token is already cancelled (nothing starts), or it is cancelled
	/// during the enumeration.
	/// </exception>
	async IAsyncEnumerator<ReadOnlyMemory<T>> Read(
		CancellationToken cancellationToken)
	{
		// A token that is already cancelled starts nothing: no
		// producer, so no command and no connection.
		cancellationToken.ThrowIfCancellationRequested();

		StreamTarget<T> target = new(config.Sizes);
		ChunkProducer<T> producer = new(
			query, target, config, caller);
		Task producerTask = producer.Start();
		try
		{
			ChannelReader<ArrayLease<T>> reader = target.Reader;
			do
			{
				// Drain what is ready without awaiting. The token is
				// checked AHEAD of TryRead: a throw after it would leak
				// the chunk's array, and a cancelled token stops the
				// enumeration even when chunks are ready.
				while (
					!cancellationToken.IsCancellationRequested
					&& reader.TryRead(out ArrayLease<T> chunk))
				{
					// The array goes back at the next step.
					try { yield return chunk.Memory; }
					finally { chunk.Release(); }
				}

				cancellationToken.ThrowIfCancellationRequested();
			}

			// False: the producer ended without a failure and every
			// chunk was read. A failure or a cancel is thrown here,
			// after the chunks that were delivered.
			while (await reader
				.WaitToReadAsync(cancellationToken)
				.ConfigureAwait(false));
		}
		finally
		{
			target.Dispose();
			producer.Cancel();

			// The producer never faults (it reports every failure to the
			// target, a release of a refused chunk included), but the
			// drain is in a finally anyway: every array goes back whatever
			// the wait does.
			try { await producerTask.ConfigureAwait(false); }
			finally { target.Drain(); }
		}
	}
}

/// <summary>
/// The stream's side of the producer: an unbounded channel with one writer
/// (the producer) and one reader (the consumer), and the flag the consumer
/// sets when it is done.
/// </summary>
/// <typeparam name="T">The type of each row.</typeparam>
/// <param name="sizes">The chunk sizes.</param>
internal sealed class StreamTarget<T>(ChunkSizes sizes) : IChunkTarget<T>
{
	readonly Channel<ArrayLease<T>> _channel
		= Channel.CreateUnbounded<ArrayLease<T>>(
			new UnboundedChannelOptions
			{
				SingleWriter = true,
				SingleReader = true,
			});

	int _disposed;

	public ChannelReader<ArrayLease<T>> Reader
		=> _channel.Reader;

	bool IChunkTarget<T>.IsDisposed
		=> Volatile.Read(ref _disposed) != 0;

	/// <summary>The rows of the first chunk, read once, when the stream is made.</summary>
	// The chunks hold this many rows, twice that, and so on up to the stream's
	// maximum (16, 32 ... 4,096 by default), then the maximum again.
	readonly int _first = sizes.FirstRows;
	/// <summary>The doublings before the maximum is reached, read once.</summary>
	readonly int _lastDoubling = sizes.LastStreamDoubling;

	int IChunkTarget<T>.CapacityOf(int index)
		=> _first << Math.Min(index, _lastDoubling);

	// Refused once disposed: a captured read, which the dispose does not
	// cancel, stops at the next chunk.
	bool IChunkTarget<T>.Publish(ArrayLease<T> chunk)
		=> Volatile.Read(ref _disposed) == 0
			&& _channel.Writer.TryWrite(chunk);

	void IChunkTarget<T>.Finish(Exception? error)
		=> _channel.Writer.TryComplete(error);

	public void Dispose()
		=> Volatile.Write(ref _disposed, 1);

	/// <summary>Releases every chunk the consumer did not take.</summary>
	/// <remarks>
	/// Only after the producer ended: nothing can write any more.
	/// <include file="Internals.docs.xml" path="docs/members[@name='release-all']/*" />
	/// </remarks>
	public void Drain()
	{
		// A release that throws (a pool whose Return throws) does not stop
		// the others: every chunk is released, and the first exception is
		// thrown after the last.
		Exception? first = null;
		while (_channel.Reader.TryRead(out ArrayLease<T> chunk))
		{
			try { chunk.Release(); }
			catch (Exception ex) { first ??= ex; }
		}

		if (first is not null)
			System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(first).Throw();
	}
}
