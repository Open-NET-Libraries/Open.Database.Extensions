using Open.Database.Extensions.Core;
using System.Diagnostics;
#if NET6_0_OR_GREATER
using System.Runtime.CompilerServices;
#endif

namespace Open.Database.Extensions;

// One frame for every member of the package: the guards run at the
// call (the members are not async), then this frame waits for room,
// runs the source, counts and completes.
// A source is the only part that differs: where the rows come from.
internal static class ChannelPump
{
	/// <summary>
	/// Writes the rows of a source to a channel.
	/// </summary>
	/// <param name="source">Where the rows come from.</param>
	/// <param name="writer">Where the rows are written.</param>
	/// <param name="complete">
	/// <see langword="true"/> to complete the writer when the pass ends,
	/// with the exception that ended it if there was one.
	/// </param>
	/// <include file="../Core/Mapped.docs.xml" path="docs/members[@name='token-pass']/*" />
	/// <returns>The number of rows handed to the writer.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<long> Run<T, TSource>(
		TSource source,
		ChannelWriter<T> writer,
		bool complete,
		CancellationToken cancellationToken)
		where TSource : struct, IPumpSource<T>
	{
		Debug.Assert(writer is not null);

		// A cancel is an exception too: it completes the writer with
		// it, so a consumer can tell a cancel from a clean end.
		Exception? error = null;
		try
		{
			// Reached at the call: the source takes the stream's enumerator
			// before its first await, then waits for room (ChannelPump.Open).
			return await source
				.WriteAsync(writer, cancellationToken)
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
				writer.TryComplete(error);
		}
	}

	/// <summary>
	/// Takes the enumerator of a source's stream, then waits for room.
	/// </summary>
	/// <remarks>
	/// The enumerator is taken first, synchronously, so a stream that fills
	/// captures claims them at the call; it starts nothing until the first
	/// pull. The wait comes before that pull, so a full target never gets
	/// a command run or a connection opened for it.
	/// </remarks>
	/// <returns>
	/// The enumerator, or <see langword="null"/> when the writer was closed
	/// before the first row (the enumerator is disposed: nothing read).
	/// </returns>
	// Not async: with room now, it returns the enumerator with no frame and
	// nothing allocated. Only a wait, a closed writer or a failure goes on.
	public static ValueTask<IAsyncEnumerator<TItem>?> Open<T, TItem>(
		IAsyncEnumerable<TItem> stream,
		ChannelWriter<T> writer,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerator<TItem> rows
			= stream.GetAsyncEnumerator(cancellationToken);
		ValueTask<bool> wait;
		try
		{
			wait = writer.WaitToWriteAsync(cancellationToken);
		}
		catch (Exception ex)
		{
			return OpenAsync(rows, new(Task.FromException<bool>(ex)));
		}

		if (!wait.IsCompletedSuccessfully) return OpenAsync(rows, wait);

		return wait.Result
			? new(rows)
			: AsyncEnumerators.CloseAsync(rows);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<IAsyncEnumerator<TItem>?> OpenAsync<TItem>(
		IAsyncEnumerator<TItem> rows,
		ValueTask<bool> wait)
	{
		bool room;
		try
		{
			room = await wait.ConfigureAwait(false);
		}
		catch
		{
			try
			{
				await rows.DisposeAsync()
					.ConfigureAwait(false);
			}
			catch
			{
				// The wait's exception is the one the pass reports (a cancel
				// stays a cancel): a failed dispose must not replace it.
			}

			throw;
		}

		return room
			? rows
			: await AsyncEnumerators.CloseAsync(rows)
				.ConfigureAwait(false);
	}

	/// <summary>
	/// Writes rows from a position of a chunk until the writer has no room.
	/// </summary>
	/// <returns>The position of the first row not written.</returns>
	// The only code that holds a span: nothing can await while it lives.
	public static int TryWriteFrom<T>(
		ChannelWriter<T> writer,
		ReadOnlyMemory<T> chunk,
		int start)
	{
		ReadOnlySpan<T> rows = chunk.Span;
		int i = start;
		while (i < rows.Length && writer.TryWrite(rows[i]))
			++i;

		return i;
	}
}

/// <summary>
/// Where the rows of one pass come from.
/// </summary>
internal interface IPumpSource<T>
{
	/// <summary>
	/// Writes every row to the writer.
	/// </summary>
	/// <returns>The number of rows handed to the writer.</returns>
	ValueTask<long> WriteAsync(
		ChannelWriter<T> writer,
		CancellationToken cancellationToken);
}

/// <summary>
/// The buffered source: Core's chunk stream, read at full speed.
/// </summary>
/// <remarks>
/// The connection is closed when the read ends, however slowly the
/// writer takes the rows. A full target stalls only this loop:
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
		ChannelWriter<T> writer,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerator<ReadOnlyMemory<T>>? chunked
			= await ChannelPump.Open(chunks, writer, cancellationToken)
				.ConfigureAwait(false);
		if (chunked is null) return 0;

		await using var _ = chunked.ConfigureAwait(false);

		long count = 0;
		while (await chunked.MoveNextAsync()
			.ConfigureAwait(false))
		{
			ReadOnlyMemory<T> chunk = chunked.Current;
			int i = 0;
			while (true)
			{
				int next = ChannelPump.TryWriteFrom(writer, chunk, i);
				count += next - i;
				i = next;
				if (i == chunk.Length) break;

				// Full, or closed: wait for room, then write the same
				// row. Leaving the loop disposes the stream, which
				// cancels the query and releases every chunk (a query
				// with a capture stops at its next chunk instead, and
				// fills the capture).
				if (!await writer.WaitToWriteAsync(cancellationToken)
					.ConfigureAwait(false))
				{
					return count;
				}
			}
		}

		return count;
	}
}

/// <summary>
/// The streaming source: Core's <c>StreamBuffered</c> with a channel of one row.
/// </summary>
/// <remarks>
/// The next row is pulled only after the current one was written, so a
/// full target holds the reader and the connection open.
/// </remarks>
internal readonly struct RowSource<T>(IAsyncEnumerable<T> rows)
	: IPumpSource<T>
{
	// The stall timeout is Core's: this source only learns of an expiry
	// while it waits for room, because a loop that is not pulling cannot
	// see it in MoveNextAsync.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public async ValueTask<long> WriteAsync(
		ChannelWriter<T> writer,
		CancellationToken cancellationToken)
	{
		// Finite timeouts only: the plain path has no signal that can fire,
		// so it waits on the caller's token and creates nothing.
		var signal = rows as IStallSignal;
		using CancellationTokenSource? link
			= StallSignal.Link(signal, cancellationToken);
		CancellationToken wait = link?.Token ?? cancellationToken;

		IAsyncEnumerator<T>? pulled
			= await ChannelPump.Open(rows, writer, cancellationToken)
				.ConfigureAwait(false);
		if (pulled is null) return 0;

		await using var _ = pulled.ConfigureAwait(false);

		long count = 0;
		while (await pulled.MoveNextAsync()
			.ConfigureAwait(false))
		{
			T row = pulled.Current;
			while (!writer.TryWrite(row))
			{
				// Without a link there is no signal that can fire:
				// the plain wait, nothing created.
				bool room = link is null
					? await writer.WaitToWriteAsync(cancellationToken)
						.ConfigureAwait(false)
					: await WaitAsync(
							writer,
							signal!,
							wait,
							cancellationToken)
						.ConfigureAwait(false);

				if (!room) return count;
			}

			++count;
		}

		return count;
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<bool> WaitAsync(
		ChannelWriter<T> writer,
		IStallSignal signal,
		CancellationToken wait,
		CancellationToken cancellationToken)
	{
		try
		{
			return await writer
				.WaitToWriteAsync(wait)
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
