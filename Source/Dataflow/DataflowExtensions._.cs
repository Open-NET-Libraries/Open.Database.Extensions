namespace Open.Database.Extensions;

/// <summary>
/// Extensions that read the rows of a mapped query into a Dataflow block.
/// </summary>
public static partial class DataflowExtensions
{
	#region Produce

	/// <summary>
	/// Reads the query into a new unbounded block and returns it.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The read starts at the call, on a background task.
	/// The query is read at full speed into pooled chunks and the
	/// connection is closed when the read ends, however slowly you
	/// receive from the block; the rows you have not received yet wait in memory.
	/// </para>
	/// <para>
	/// The block is always finished:
	/// completed after the last row, or faulted with the exception that
	/// ended the read, a cancel included.
	/// A faulted block drops the rows it holds that were not received yet.
	/// </para>
	/// <para>
	/// To put the rows into a pipeline you built, use
	/// <see cref="ToTargetBlock{T}(IMappedQuery{T}, ITargetBlock{T}, CancellationToken)"/>.
	/// </para>
	/// <para>
	/// <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html#dataflow">Dataflow</see>.
	/// </para>
	/// </remarks>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <returns>The new block.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> is <see langword="null"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	/// <seealso cref="AsSourceBlock{T}(IMappedQuery{T}, DataflowBlockOptions, CancellationToken)"/>
	public static IReceivableSourceBlock<T> AsSourceBlock<T>(
		this IMappedQuery<T> source,
		CancellationToken cancellationToken = default)
		=> Produce(source, null, cancellationToken);

	/// <summary>
	/// Reads the query into a new block made from <paramref name="options"/> and returns it.
	/// </summary>
	/// <inheritdoc cref="AsSourceBlock{T}(IMappedQuery{T}, CancellationToken)" path="/remarks"/>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="options">
	/// The options of the new block: its task scheduler, its bound and the rest.
	/// A bound limits the block, not memory: the query is still read at full
	/// speed, and the rows the block has no room for wait in an internal queue.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <returns>The new block.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	public static IReceivableSourceBlock<T> AsSourceBlock<T>(
		this IMappedQuery<T> source,
		DataflowBlockOptions options,
		CancellationToken cancellationToken = default)
	{
		if (options is null) throw new ArgumentNullException(nameof(options));
		Contract.EndContractBlock();

		return Produce(source, options, cancellationToken);
	}

	// The produce shape: the package makes the block, starts at the call,
	// and always finishes it.
	// Not async: the guards, and a default struct (which Core refuses in
	// ToPooledBufferStream), throw at the call.
	static BufferBlock<T> Produce<T>(
		IMappedQuery<T> source,
		DataflowBlockOptions? options,
		CancellationToken cancellationToken)
	{
		if (source is null) throw new ArgumentNullException(nameof(source));
		Contract.EndContractBlock();

		cancellationToken.ThrowIfCancellationRequested();
		IAsyncEnumerable<ReadOnlyMemory<T>> chunks
			= source.ToPooledBufferStream(cancellationToken);

		BufferBlock<T> block = options is null
			? new()
			: new(options);

		// A failure reaches the block through Fault: the task's own fault is
		// read so that it is never reported as unobserved.
		_ = BlockPump
			.Run<T, ChunkSource<T>>(
				new(chunks),
				block,
				complete: true,
				cancellationToken)
			.AsTask()
			.ContinueWith(
				static task => task.Exception,
				CancellationToken.None,
				TaskContinuationOptions.OnlyOnFaulted
				| TaskContinuationOptions.ExecuteSynchronously,
				TaskScheduler.Default);

		return block;
	}

	#endregion

	#region Target

	/// <summary>
	/// Reads the query and sends each row to a block you own,
	/// leaving the block open.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The returned <c>ValueTask&lt;long&gt;</c> completes with the number of
	/// rows the block accepted after the last result set was read through.
	/// A failure or a cancel is thrown by the await, and the block
	/// is left as it was.
	/// </para>
	/// <para>
	/// The block stays open, so several passes can share one.
	/// Pass <c>complete: true</c> to complete it when the pass ends.
	/// </para>
	/// <para>
	/// The rows are sent in order as they are read, and the connection is
	/// closed when the read ends.
	/// <c>SendAsync</c> waits while a bounded block is full; the rows wait in
	/// memory meanwhile, so the block does not limit memory.
	/// A block that is already finished ends the pass before the command runs.
	/// A block that declines a row (completed or faulted) ends the pass
	/// without an exception and returns the rows accepted so far.
	/// <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html#dataflow">Dataflow</see>.
	/// </para>
	/// </remarks>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="target">The block to send to.</param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows the block accepted.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="target"/> is <see langword="null"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	public static ValueTask<long> ToTargetBlock<T>(
		this IMappedQuery<T> source,
		ITargetBlock<T> target,
		CancellationToken cancellationToken = default)
		=> ToTargetBlock(
			source,
			target,
			false,
			cancellationToken);

	/// <summary>
	/// Reads the query and sends each row to a block you own,
	/// completing the block when the pass ends if <paramref name="complete"/> is
	/// <see langword="true"/>.
	/// </summary>
	/// <remarks>
	/// With <c>complete: false</c> it is
	/// <see cref="ToTargetBlock{T}(IMappedQuery{T}, ITargetBlock{T}, CancellationToken)"/>.
	/// With <c>complete: true</c> the block is completed when the
	/// pass ends, or faulted with the exception that ended it, a cancel included.
	/// </remarks>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="target">The block to send to.</param>
	/// <param name="complete">
	/// <see langword="true"/> to complete the block when the pass ends,
	/// or to fault it with the exception that ended the pass, a cancel included.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows the block accepted.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="target"/> is <see langword="null"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	public static ValueTask<long> ToTargetBlock<T>(
		this IMappedQuery<T> source,
		ITargetBlock<T> target,
		bool complete,
		CancellationToken cancellationToken = default)
	{
		// Not async: every guard throws at the call, before the
		// target is touched and before a stream is made.
		if (source is null) throw new ArgumentNullException(nameof(source));
		if (target is null) throw new ArgumentNullException(nameof(target));
		Contract.EndContractBlock();

		cancellationToken.ThrowIfCancellationRequested();
		return BlockPump.Run<T, ChunkSource<T>>(
			new(source.ToPooledBufferStream(cancellationToken)),
			target,
			complete,
			cancellationToken);
	}

	#endregion

	#region Streaming

	/// <summary>
	/// Reads the query one row at a time and sends each row to a block
	/// you own, leaving the block open.
	/// </summary>
	/// <remarks>
	/// <para>
	/// Pulls <see cref="IMappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/> with a buffer of one row: the reader and the connection are held for each row,
	/// and while the block is full they stay held until it takes the row or <paramref name="stallTimeout"/> expires;
	/// with <see cref="Timeout.InfiniteTimeSpan"/> nothing ends that wait.
	/// To close the connection as soon as the rows are read, use
	/// <see cref="ToTargetBlock{T}(IMappedQuery{T}, ITargetBlock{T}, CancellationToken)"/>;
	/// otherwise it behaves the same, apart from the stall timeout.
	/// For when to use this and what <paramref name="stallTimeout"/> does, see <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/streaming-safely.html">Streaming, safely</see>.
	/// </para>
	/// </remarks>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="target">The block to send to.</param>
	/// <param name="stallTimeout">
	/// The longest the block may take no row while the reader is held.
	/// Required; passed to <see cref="IMappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/> with a buffer of one row.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows the block accepted.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="target"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="stallTimeout"/> is zero or negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	/// <exception cref="TimeoutException">The block took no row for <paramref name="stallTimeout"/>.</exception>
	public static ValueTask<long> ToTargetBlockHoldingConnection<T>(
		this IMappedQuery<T> source,
		ITargetBlock<T> target,
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> ToTargetBlockHoldingConnection(
			source,
			target,
			stallTimeout,
			false,
			cancellationToken);

	/// <summary>
	/// Reads the query one row at a time and sends each row to a block
	/// you own, completing the block when the pass ends if
	/// <paramref name="complete"/> is <see langword="true"/>.
	/// </summary>
	/// <remarks>
	/// <para>
	/// Pulls <see cref="IMappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/> with a buffer of one row: the reader and the connection are held for each row,
	/// and while the block is full they stay held until it takes the row or <paramref name="stallTimeout"/> expires;
	/// with <see cref="Timeout.InfiniteTimeSpan"/> nothing ends that wait.
	/// To close the connection as soon as the rows are read, use
	/// <see cref="ToTargetBlock{T}(IMappedQuery{T}, ITargetBlock{T}, bool, CancellationToken)"/>;
	/// otherwise it behaves the same, apart from the stall timeout.
	/// For when to use this and what <paramref name="stallTimeout"/> does, see <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/streaming-safely.html">Streaming, safely</see>.
	/// </para>
	/// </remarks>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="target">The block to send to.</param>
	/// <param name="stallTimeout">
	/// The longest the block may take no row while the reader is held.
	/// Required; passed to <see cref="IMappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/> with a buffer of one row.
	/// </param>
	/// <param name="complete">
	/// <see langword="true"/> to complete the block when the pass ends,
	/// or to fault it with the exception that ended the pass, a cancel included.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows the block accepted.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="target"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="stallTimeout"/> is zero or negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	/// <exception cref="TimeoutException">The block took no row for <paramref name="stallTimeout"/>.</exception>
	public static ValueTask<long> ToTargetBlockHoldingConnection<T>(
		this IMappedQuery<T> source,
		ITargetBlock<T> target,
		TimeSpan stallTimeout,
		bool complete,
		CancellationToken cancellationToken = default)
	{
		// Not async: the guards throw at the call, before the target is
		// touched. Stream checks the timeout and refuses a default struct.
		if (source is null) throw new ArgumentNullException(nameof(source));
		if (target is null) throw new ArgumentNullException(nameof(target));
		Contract.EndContractBlock();

		cancellationToken.ThrowIfCancellationRequested();
		return BlockPump.Run<T, RowSource<T>>(
			new(source.StreamBuffered(stallTimeout, 1, cancellationToken)),
			target,
			complete,
			cancellationToken);
	}

	#endregion
}
