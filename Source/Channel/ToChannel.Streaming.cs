namespace Open.Database.Extensions;

public static partial class ChannelDbExtensions
{
	#region Channel

	/// <summary>
	/// Reads the query one row at a time and writes each row to a channel
	/// you own, leaving the channel open.
	/// </summary>
	/// <remarks>
	/// Holds the reader and the connection open for each row: while the channel is full,
	/// the next row is not pulled and the connection stays open until
	/// <paramref name="stallTimeout"/> expires (never, with <see cref="Timeout.InfiniteTimeSpan"/>).
	/// Use <see cref="ToChannel{T}(IMappedQuery{T}, Channel{T}, CancellationToken)"/>,
	/// which frees the connection first, unless the rows must be pulled one at a time;
	/// otherwise it behaves as that member.
	/// See <see cref="IMappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/> (with a buffer of one row) for the stall rules.
	/// </remarks>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="channel">The channel to write to.</param>
	/// <param name="stallTimeout">
	/// The longest the channel may make no room while the reader is held. Required; passed to <c>Stream</c>.
	/// The wait for room before the command runs is not timed.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows written to the channel.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="channel"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="stallTimeout"/> is zero or negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is already canceled.</exception>
	/// <exception cref="TimeoutException">The channel made no room for <paramref name="stallTimeout"/>.</exception>
	public static ValueTask<long> ToChannelHoldingConnection<T>(
		this IMappedQuery<T> source,
		Channel<T> channel,
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> ToChannelHoldingConnection(
			source,
			channel,
			stallTimeout,
			false,
			cancellationToken);

	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/summary"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/remarks"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/typeparam"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/returns"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/exception"/>
	/// <param name="complete">
	/// <see langword="true"/> to complete the channel when the pass ends,
	/// with the exception that ended it if there was one.
	/// </param>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="channel">The channel to write to.</param>
	/// <param name="stallTimeout">The longest the channel may make no room while the reader is held. Required; passed to <c>Stream</c>.
	/// The wait for room before the command runs is not timed.</param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	public static ValueTask<long> ToChannelHoldingConnection<T>(
		this IMappedQuery<T> source,
		Channel<T> channel,
		TimeSpan stallTimeout,
		bool complete,
		CancellationToken cancellationToken = default)
	{
		if (channel is null) throw new ArgumentNullException(nameof(channel));
		Contract.EndContractBlock();

		return ToChannelHoldingConnection(
			source,
			channel.Writer,
			stallTimeout,
			complete,
			cancellationToken);
	}

	#endregion

	#region ChannelWriter

	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/summary"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/remarks"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/typeparam"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/returns"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, CancellationToken)" path="/exception"/>
	/// <param name="writer">The writer to write to.</param>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="stallTimeout">The longest the writer may make no room while the reader is held. Required; passed to <c>Stream</c>.
	/// The wait for room before the command runs is not timed.</param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	public static ValueTask<long> ToChannelHoldingConnection<T>(
		this IMappedQuery<T> source,
		ChannelWriter<T> writer,
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> ToChannelHoldingConnection(
			source,
			writer,
			stallTimeout,
			false,
			cancellationToken);

	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, bool, CancellationToken)" path="/summary"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, bool, CancellationToken)" path="/remarks"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, bool, CancellationToken)" path="/typeparam"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, bool, CancellationToken)" path="/returns"/>
	/// <inheritdoc cref="ToChannelHoldingConnection{T}(IMappedQuery{T}, Channel{T}, TimeSpan, bool, CancellationToken)" path="/exception"/>
	/// <param name="writer">The writer to write to.</param>
	/// <param name="source">The mapped query to read.</param>
	/// <param name="stallTimeout">The longest the writer may make no room while the reader is held. Required; passed to <c>Stream</c>.
	/// The wait for room before the command runs is not timed.</param>
	/// <param name="complete">
	/// <see langword="true"/> to complete the writer when the pass ends,
	/// with the exception that ended it if there was one.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	public static ValueTask<long> ToChannelHoldingConnection<T>(
		this IMappedQuery<T> source,
		ChannelWriter<T> writer,
		TimeSpan stallTimeout,
		bool complete,
		CancellationToken cancellationToken = default)
	{
		// Not async: the guards throw at the call, before the target is
		// touched. Stream checks the timeout and refuses a default struct.
		if (source is null) throw new ArgumentNullException(nameof(source));
		if (writer is null) throw new ArgumentNullException(nameof(writer));
		Contract.EndContractBlock();

		cancellationToken.ThrowIfCancellationRequested();
		return ChannelPump.Run<T, RowSource<T>>(
			new(source.StreamBuffered(stallTimeout, 1, cancellationToken)),
			writer,
			complete,
			cancellationToken);
	}

	#endregion
}
