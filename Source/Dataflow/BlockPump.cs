using Open.Database.Extensions.Core;
using System.Diagnostics;
#if NET6_0_OR_GREATER
using System.Runtime.CompilerServices;
#endif

namespace Open.Database.Extensions;

// One frame for every member of the package: the guards run at the
// call (the members are not async), then this frame checks the target,
// runs the source, and completes or faults the target.
// A source is the only part that differs: where the rows come from.
internal static class BlockPump
{
	/// <summary>
	/// Writes the rows of a source to a block.
	/// </summary>
	/// <typeparam name="T">The type of each row.</typeparam>
	/// <typeparam name="TSource">The source that supplies the rows.</typeparam>
	/// <param name="source">Where the rows come from.</param>
	/// <param name="target">Where the rows are sent.</param>
	/// <param name="complete">
	/// <see langword="true"/> to complete the target when the pass ends,
	/// or to fault it with the exception that ended the pass.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows the target accepted.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<long> Run<T, TSource>(
		TSource source,
		ITargetBlock<T> target,
		bool complete,
		CancellationToken cancellationToken)
		where TSource : struct, IPumpSource<T>
	{
		Debug.Assert(target is not null);

		// A cancel is an exception too: it faults the target with it,
		// so a consumer can tell a cancel from a clean end.
		Exception? error = null;
		try
		{
			// Reached at the call: the source takes the stream's enumerator
			// before its first await, then checks the block (Open).
			return await source
				.WriteAsync(target, cancellationToken)
				.ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			error = ex;
			throw;
		}
		finally
		{
			if (complete)
			{
				if (error is null) target.Complete();
				else target.Fault(error);
			}
		}
	}

	/// <summary>
	/// Takes the enumerator of a source's stream, then checks the block.
	/// </summary>
	/// <remarks>
	/// The enumerator is taken first, synchronously, so a stream that fills
	/// captures claims them at the call; it starts nothing until the first
	/// pull. A block has no way to ask for room: only a row can tell. A block
	/// that is already finished is the one thing known now, and no command
	/// is run for it.
	/// </remarks>
	/// <returns>
	/// The enumerator, or <see langword="null"/> when the block is already
	/// finished (the enumerator is disposed: nothing read).
	/// </returns>
	// Not async: an open block gets the enumerator with no frame and nothing
	// allocated. Only a finished block goes on, to dispose the enumerator.
	public static ValueTask<IAsyncEnumerator<TItem>?> Open<T, TItem>(
		IAsyncEnumerable<TItem> stream,
		ITargetBlock<T> target,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerator<TItem> rows
			= stream.GetAsyncEnumerator(cancellationToken);
		return target.Completion.IsCompleted
			? AsyncEnumerators.CloseAsync(rows)
			: new(rows);
	}
}

/// <summary>
/// Where the rows of one pass come from.
/// </summary>
internal interface IPumpSource<T>
{
	/// <summary>
	/// Sends every row to the target.
	/// </summary>
	/// <returns>The number of rows the target accepted.</returns>
	ValueTask<long> WriteAsync(
		ITargetBlock<T> target,
		CancellationToken cancellationToken);
}

/// <summary>
/// The buffered source: Core's chunk stream, read at full speed.
/// </summary>
/// <remarks>
/// The connection is closed when the read ends, however slowly the
/// target takes the rows. A full target stalls only this loop:
/// the rows wait in the stream's queue.
/// </remarks>
internal readonly struct ChunkSource<T>(
	IAsyncEnumerable<ReadOnlyMemory<T>> chunks)
	: IPumpSource<T>
{
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public async ValueTask<long> WriteAsync(
		ITargetBlock<T> target,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerator<ReadOnlyMemory<T>>? chunked
			= await BlockPump.Open(chunks, target, cancellationToken)
				.ConfigureAwait(false);
		if (chunked is null) return 0;

		await using var _ = chunked.ConfigureAwait(false);

		long count = 0;
		while (await chunked.MoveNextAsync()
			.ConfigureAwait(false))
		{
			ReadOnlyMemory<T> chunk = chunked.Current;
			for (int i = 0; i < chunk.Length; ++i)
			{
				// SendAsync waits while a bounded target is full;
				// false means the target declined for good.
				// Leaving the loop disposes the stream, which cancels
				// the query and releases every chunk (a query with a
				// capture stops at its next chunk instead, and fills
				// the capture).
				T row = chunk.Span[i];
				if (!await target.SendAsync(row, cancellationToken)
					.ConfigureAwait(false))
				{
					return count;
				}

				++count;
			}
		}

		return count;
	}
}

// The stall timeout is Core's: this source only learns of an expiry while it waits for the target,
// because a loop that is not pulling cannot see it in MoveNextAsync.
/// <summary>
/// The streaming source: Core's <c>StreamBuffered</c> with a channel of one row.
/// </summary>
/// <remarks>
/// The next row is pulled only after the current one was accepted, so a
/// full target holds the reader and the connection open.
/// </remarks>
internal readonly struct RowSource<T>(IAsyncEnumerable<T> rows)
	: IPumpSource<T>
{
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public async ValueTask<long> WriteAsync(
		ITargetBlock<T> target,
		CancellationToken cancellationToken)
	{
		// Finite timeouts only: the plain path has no signal that can fire,
		// so it waits on the caller's token and creates nothing.
		var signal = rows as IStallSignal;
		using CancellationTokenSource? link
			= StallSignal.Link(signal, cancellationToken);
		CancellationToken wait = link?.Token ?? cancellationToken;

		IAsyncEnumerator<T>? pulled
			= await BlockPump.Open(rows, target, cancellationToken)
				.ConfigureAwait(false);
		if (pulled is null) return 0;

		await using var _ = pulled.ConfigureAwait(false);

		long count = 0;
		while (await pulled.MoveNextAsync()
			.ConfigureAwait(false))
		{
			T row = pulled.Current;
			bool accepted = link is null
				? await target.SendAsync(row, cancellationToken)
					.ConfigureAwait(false)
				: await SendAsync(
						target,
						row,
						signal!,
						wait,
						cancellationToken)
					.ConfigureAwait(false);

			if (!accepted) return count;
			++count;
		}

		return count;
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<bool> SendAsync(
		ITargetBlock<T> target,
		T row,
		IStallSignal signal,
		CancellationToken wait,
		CancellationToken cancellationToken)
	{
		try
		{
			return await target
				.SendAsync(row, wait)
				.ConfigureAwait(false);
		}

		// The stream expired while the target had no room, and
		// the caller did not cancel: Core's own exception, Core's text.
		catch (OperationCanceledException)
			when (StallSignal.ExpiredWithoutCancel(signal, cancellationToken))
		{
			throw signal.ToException();
		}
	}
}
