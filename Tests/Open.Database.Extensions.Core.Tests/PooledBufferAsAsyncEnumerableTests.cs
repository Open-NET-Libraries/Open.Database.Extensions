using static Open.Database.Extensions.Tests.ChannelWait;

#nullable enable

namespace Open.Database.Extensions.Tests;

// PooledBuffer<T>.AsAsyncEnumerable: the one way to loop over a buffer's rows; the buffer is not itself a stream,
// so ConfigureAwait means one thing on each. Every test has a time limit, and so has every wait.
[ExcludeFromCodeCoverage]
public static class PooledBufferAsAsyncEnumerableTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	const int Limit = 60_000;

	// The first array holds 16 rows and is handed over when row 17 arrives: a read held at row 21 has given a loop 16.
	const int HeldRow = 21;

	sealed class CountingContext : SynchronizationContext
	{
		int _posts;
		public int Posts => Volatile.Read(ref _posts);

		public override void Post(SendOrPostCallback d, object? state)
		{
			Interlocked.Increment(ref _posts);
			ThreadPool.QueueUserWorkItem(_ => d(state));
		}
	}

	static (PooledBuffer<ChannelRow> Buffer, ChannelTestReader Reader, CountingPool<ChannelRow> Pool) Start(
		int rows,
		int? holdAtRow = null)
	{
		ChannelTestReader reader = new(rows);
		if (holdAtRow is { } held) reader.Hold(held);
		CountingPool<ChannelRow> pool = new();
		var buffer
			= new FakeDbCommand(new FakeDbConnection(), () => reader)
				.Map<ChannelRow>()
				.UsePool(pool, clearOnReturn: true)
				.ToPooledBuffer(Ct);

		return (buffer, reader, pool);
	}

	static async Task<List<int>> ReadAll(IAsyncEnumerable<ChannelRow> source, CancellationToken token)
	{
		List<int> ids = [];
		await foreach (ChannelRow row in source.WithCancellation(token))
			ids.Add(row.Id);

		return ids;
	}

	// Starts the call on a thread that has the context: its first await that waits is made there.
	[SuppressMessage("Roslynator", "RCS1229:Use async/await when necessary")]
	static Task Under(SynchronizationContext context, Func<Task> call)
	{
		SynchronizationContext? prior = SynchronizationContext.Current;
		SynchronizationContext.SetSynchronizationContext(context);
		try { return call(); }
		finally { SynchronizationContext.SetSynchronizationContext(prior); }
	}

	[Fact]
	public static void TheBuffer_IsNotItselfAStream()
		=> Assert.False(typeof(IAsyncEnumerable<ChannelRow>).IsAssignableFrom(typeof(PooledBuffer<ChannelRow>)));

	[Theory(Timeout = Limit)]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ALoop_ResumesOnTheContext_OnlyWhenAsked(bool continueOnCapturedContext)
	{
		var (buffer, reader, _) = Start(100, holdAtRow: HeldRow);
		await using var _disposal = buffer.ConfigureAwait(false);
		try
		{
			CountingContext context = new();
			List<int> ids = [];
			Task loop = Under(context, Loop);
			Assert.False(loop.IsCompleted);

			reader.Release();
			await loop.Within();

			Assert.Equal(Ids(100), ids);
			Assert.Equal(continueOnCapturedContext, context.Posts > 0);

			async Task Loop()
			{
				await foreach (ChannelRow row in buffer.AsAsyncEnumerable(Ct).ConfigureAwait(continueOnCapturedContext))
					ids.Add(row.Id);
			}
		}
		finally
		{
			reader.Release();
		}
	}

	[Theory(Timeout = Limit)]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ADisposal_ResumesOnTheContext_OnlyWhenAsked(bool continueOnCapturedContext)
	{
		var (buffer, reader, pool) = Start(100, holdAtRow: HeldRow);
		try
		{
			Assert.True(reader.WaitReached(TimeSpan.FromSeconds(30)));
			CountingContext context = new();

			// The read is held, so the disposal has to wait for it.
			Task disposal = Under(context, Dispose);
			Assert.False(disposal.IsCompleted);

			reader.Release();
			await disposal.Within();

			Assert.Equal(continueOnCapturedContext, context.Posts > 0);
			Assert.Equal(0, pool.Outstanding);

			async Task Dispose()
			{
				await using var _ = buffer.ConfigureAwait(continueOnCapturedContext);
			}
		}
		finally
		{
			reader.Release();
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task AwaitUsing_DisposesAtTheEndOfTheScope_AfterTheLoops()
	{
		var (buffer, _, pool) = Start(100);
		List<int> ids;
		{
			await using var _disposal = buffer.ConfigureAwait(false);
			ids = await ReadAll(buffer.AsAsyncEnumerable(Ct), Ct).Within();

			// The loop is over and the scope is not: nothing is disposed or given back.
			Assert.Equal(100, (await buffer.Items.Within()).Count);
			Assert.Equal(0, pool.Returns);
		}

		Assert.Equal(Ids(100), ids);
#pragma warning disable RCS1021 // Convert lambda expression body to expression body
		Assert.Throws<ObjectDisposedException>(() => { _ = buffer.Items; });
#pragma warning restore RCS1021 // Convert lambda expression body to expression body
		Assert.Equal(pool.Rents, pool.Returns);
		Assert.Equal(0, pool.Outstanding);
		Assert.Equal(0, pool.Unmatched);
	}

	[Theory(Timeout = Limit)]
	[InlineData(true, false)]
	[InlineData(false, true)]
	[InlineData(true, true)]
	public static async Task EitherToken_EndsAWaitingLoop_NotTheRead(bool toTheMethod, bool toTheLoop)
	{
		var (buffer, reader, _) = Start(100, holdAtRow: HeldRow);
		await using var _disposal = buffer.ConfigureAwait(false);
		try
		{
			using CancellationTokenSource method = new();
			using CancellationTokenSource loop = new();
			Task<List<int>> read = ReadAll(
				buffer.AsAsyncEnumerable(toTheMethod ? method.Token : default),
				toTheLoop ? loop.Token : default);
			Assert.False(read.IsCompleted);

			(toTheMethod ? method : loop).Cancel();
			var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read.Within());

			// With one token the exception carries it; with two it carries the link between them.
			if (toTheMethod != toTheLoop)
				Assert.Equal((toTheMethod ? method : loop).Token, canceled.CancellationToken);

			reader.Release();
			Assert.Equal(100, (await buffer.Items.Within()).Count);
		}
		finally
		{
			reader.Release();
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task OneStream_CanBeLoopedOver_AgainAndAtOnce()
	{
		var (buffer, reader, _) = Start(100, holdAtRow: HeldRow);
		await using var _disposal = buffer.ConfigureAwait(false);
		try
		{
			IAsyncEnumerable<ChannelRow> rows = buffer.AsAsyncEnumerable(Ct);
			Task<List<int>> first = ReadAll(rows, Ct);
			Task<List<int>> beside = ReadAll(rows, Ct);
			reader.Release();

			Assert.Equal(Ids(100), await first.Within());
			Assert.Equal(Ids(100), await beside.Within());
			Assert.Equal(Ids(100), await ReadAll(rows, Ct).Within());
			Assert.Equal(101, reader.SyncReads);
		}
		finally
		{
			reader.Release();
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task ToArrayAsync_OnTheStream_CopiesTheRows_WhichOutliveTheBuffer()
	{
		var (buffer, _, pool) = Start(100);
		ChannelRow[] copy = await buffer.AsAsyncEnumerable(Ct).ToArrayAsync(Ct);

		await buffer.DisposeAsync();

		Assert.Equal(0, pool.Outstanding);
		Assert.Equal(Ids(100), copy.Select(static row => row.Id));
	}

	[Fact(Timeout = Limit)]
	public static async Task AfterDispose_TheMethodThrows_AndSoDoesAStreamTakenBefore()
	{
		var (buffer, _, _) = Start(100);
		await buffer.Items.Within();
		IAsyncEnumerable<ChannelRow> before = buffer.AsAsyncEnumerable(Ct);

		await buffer.DisposeAsync();

#pragma warning disable RCS1021 // Convert lambda expression body to expression body
		Assert.Throws<ObjectDisposedException>(() => { _ = buffer.AsAsyncEnumerable(Ct); });
#pragma warning restore RCS1021 // Convert lambda expression body to expression body
		await Assert.ThrowsAsync<ObjectDisposedException>(() => ReadAll(before, Ct).Within());
	}
}
