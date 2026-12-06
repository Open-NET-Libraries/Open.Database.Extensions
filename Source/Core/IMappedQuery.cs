namespace Open.Database.Extensions;

/// <summary>
/// A query whose rows can be read into a channel or a dataflow block, or one at a time.
/// </summary>
/// <remarks>
/// <see cref="MappedQuery{T}"/>, <see cref="MappedQueryWithSkip{T}"/>, <see cref="MappedQueryWithTake{T}"/> and <see cref="MappedCommand{T}"/> implement it.
/// The Channel and Dataflow packages take it as their source.
/// </remarks>
/// <typeparam name="T">The type of a mapped row.</typeparam>
public interface IMappedQuery<T>
{
	/// <summary>
	/// Reads the rows into pooled chunks, one chunk at a time, while the consumer reads; the connection is released when the read ends.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <returns>The chunks, in order. A chunk is valid until the enumeration moves on, so copy what you keep. The enumeration can be taken once.</returns>
	IAsyncEnumerable<ReadOnlyMemory<T>> ToPooledBufferStream(
		CancellationToken cancellationToken = default);

	/// <summary>
	/// Reads the rows one at a time off the open reader, lazily, as you pull them: on your own thread, with nothing read ahead.
	/// </summary>
	/// <remarks>
	/// Reads each row as you pull it, on your thread, with nothing read ahead; the connection is held until you pull past the last row.
	/// To read all rows use <see cref="MappedQuery{T}.ToListAsync(CancellationToken)"/> or <see cref="MappedQuery{T}.ToArrayAsync(CancellationToken)"/>: they release the connection before the task completes.
	/// If you go <paramref name="stallTimeout"/> without pulling the next row, the read stops, the command is cancelled,
	/// the connection this library opened is closed, and your next pull throws <see cref="TimeoutException"/>.
	/// <include file="Mapped.docs.xml" path="docs/members[@name='stream-your-thread']/*" />
	/// Which to use: <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/streaming-safely.html">Streaming, safely</see>.
	/// </remarks>
	/// <param name="stallTimeout">
	/// The longest you may go without pulling the next row. Required; there is no default.
	/// <see cref="Timeout.InfiniteTimeSpan"/> (or a span over <see cref="int.MaxValue"/> milliseconds, about 24.8 days) accepts an unbounded hold.
	/// </param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read-throws']/*" />
	/// <returns>The rows. The enumeration can be taken once.</returns>
	IAsyncEnumerable<T> Stream(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default);

	/// <summary>
	/// Reads the rows lazily through a bounded channel that buffers up to 1,024 rows (the read holds one more while it waits for room), stopping the read when you stop pulling once the buffer is full.
	/// </summary>
	/// <remarks>
	/// Reads ahead into a buffer of up to 1,024 rows on a producer task; the connection is held until the read ends, or, once the buffer is full, until <paramref name="stallTimeout"/> passes without a pull.
	/// The buffer counts rows, not bytes, so wide rows (blobs) cost memory for each stream running at once.
	/// Breaking out early never throws for rows or result sets you did not reach.
	/// If the buffer is full and you go <paramref name="stallTimeout"/> without pulling the next row, the read stops, the command is cancelled,
	/// the connection this library opened is closed, and your next pull throws <see cref="TimeoutException"/>.
	/// Rows still waiting in the buffer when the stall trips are discarded, not delivered.
	/// <include file="Mapped.docs.xml" path="docs/members[@name='stream-your-thread']/*" />
	/// Which to use: <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/streaming-safely.html">Streaming, safely</see>.
	/// </remarks>
	/// <param name="stallTimeout">
	/// The longest you may go without pulling the next row once the buffer is full. Required; there is no default.
	/// <see cref="Timeout.InfiniteTimeSpan"/> (or a span over <see cref="int.MaxValue"/> milliseconds, about 24.8 days) accepts an unbounded hold.
	/// </param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read-throws']/*" />
	/// <returns>The rows. The enumeration can be taken once.</returns>
	IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default);

	/// <summary>
	/// Reads the rows lazily through a bounded channel that buffers up to <paramref name="bufferSize"/> rows (it counts rows, not bytes); a size of 0 reads as <c>Stream</c> does, with no channel.
	/// </summary>
	/// <param name="stallTimeout">The longest you may go without pulling the next row once the buffer is full. Required; there is no default.</param>
	/// <param name="bufferSize">The most rows the read runs ahead of your loop, besides the one it holds while it waits for room; 0 reads as <c>Stream</c> does (no channel, nothing ahead), and a negative size throws.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read-throws']/*" />
	/// <returns>The rows. The enumeration can be taken once.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="bufferSize"/> is negative.</exception>
	IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken cancellationToken = default);
}
