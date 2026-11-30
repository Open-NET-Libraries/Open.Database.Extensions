using static Open.Database.Extensions.Tests.ChannelWait;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The order of operations around a loop over a PooledBuffer<T>: the connection, the pooled arrays, and disposal.
// (The order of the rows, and of a failure after them, is in PooledBufferEnumerationTests.)
// Every test has a time limit.
[ExcludeFromCodeCoverage]
public static class PooledBufferOrderTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// Every test has a time limit: a lost wake-up fails it instead of hanging the run.
	const int Limit = 60_000;

	// The first array holds 16 rows and is handed over when row 17 arrives: a read held at row 21 has given a loop 16.
	const int HeldRow = 21;
	const int HandedOver = 16;

	sealed record Run(
		PooledBuffer<ChannelRow> Buffer,
		ChannelTestReader Reader,
		FakeDbConnection Connection,
		CountingPool<ChannelRow> Pool) : IAsyncDisposable
	{
		public ValueTask DisposeAsync()
		{
			Reader.Release();
			return Buffer.DisposeAsync();
		}
	}

	static Run Start(
		int rows,
		int? holdAtRow = null,
		int? failAtRow = null)
	{
		ChannelTestReader reader = new(rows, failAtRow: failAtRow);
		if (holdAtRow is { } held) reader.Hold(held);
		FakeDbConnection connection = new();
		CountingPool<ChannelRow> pool = new();
		PooledBuffer<ChannelRow> buffer
			= new FakeDbCommand(connection, () => reader)
				.Map<ChannelRow>()
				.UsePool(pool, clearOnReturn: true)
				.ToPooledBuffer(Ct);

		return new(buffer, reader, connection, pool);
	}

	static async Task<bool> Next(IAsyncEnumerator<ChannelRow> rows)
		=> await rows.MoveNextAsync().AsTask().Within();

	[Theory(Timeout = Limit)]
	[InlineData(0)]
	[InlineData(16)]
	[InlineData(100)]
	public static async Task TheConnectionIsClosed_BeforeALoopEnds(int count)
	{
		await using Run run = Start(count);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		while (await Next(rows)) { }

		Assert.Equal(ConnectionState.Closed, run.Connection.State);
		Assert.Equal(["open", "close"], run.Connection.Log);
		Assert.Equal(1, run.Reader.Disposes);
	}

	[Fact(Timeout = Limit)]
	public static async Task TheConnectionIsClosed_BeforeALoopThrowsTheReadsFailure()
	{
		await using Run run = Start(100, failAtRow: HeldRow);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);

		await Assert.ThrowsAsync<InvalidOperationException>(async () =>
		{
			while (await Next(rows)) { }
		});

		Assert.Equal(["open", "close"], run.Connection.Log);
		Assert.Equal(1, run.Reader.Disposes);
	}

	[Fact(Timeout = Limit)]
	public static async Task TheConnectionIsClosed_WhileASlowLoopIsStillAtItsFirstRow()
	{
		await using Run run = Start(100);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		Assert.True(await Next(rows));

		await run.Buffer.Items.Within();

		Assert.Equal(["open", "close"], run.Connection.Log);
		Assert.Equal(1, rows.Current.Id);
	}

	[Fact(Timeout = Limit)]
	public static async Task NoArrayGoesBack_UntilTheDispose_HoweverManyLoopsEnd()
	{
		await using Run run = Start(100);
		for (int pass = 0; pass < 2; ++pass)
		{
			int count = 0;
			await foreach (ChannelRow _ in run.Buffer.AsAsyncEnumerable(Ct).WithCancellation(Ct))
				++count;

			Assert.Equal(100, count);
		}

		Assert.Equal(0, run.Pool.Returns);
		Assert.True(run.Pool.Rents > 0);

		await run.Buffer.DisposeAsync();

		Assert.Equal(run.Pool.Rents, run.Pool.Returns);
		Assert.Equal(0, run.Pool.Outstanding);
		Assert.Equal(0, run.Pool.Unmatched);
	}

	[Fact(Timeout = Limit)]
	public static async Task DisposeAsync_DuringARead_GivesNoArrayBack_UntilTheReadHasStopped()
	{
		await using Run run = Start(100, holdAtRow: HeldRow);
		Assert.True(run.Reader.WaitReached(TimeSpan.FromSeconds(30)));
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		for (int i = 0; i < HandedOver; ++i)
			Assert.True(await Next(rows));

		Task<bool> waiting = rows.MoveNextAsync().AsTask();
		Task disposal = run.Buffer.DisposeAsync().AsTask();

		// The loop is woken at once; the arrays stay while the read may still write.
		await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting.Within());
		Assert.False(disposal.IsCompleted);
		Assert.Equal(0, run.Pool.Returns);

		run.Reader.Release();
		await disposal.Within();

		Assert.Equal(run.Pool.Rents, run.Pool.Returns);
		Assert.Equal(0, run.Pool.Outstanding);
		Assert.Equal(0, run.Pool.Unmatched);
		Assert.Equal(["open", "close"], run.Connection.Log);
	}

	[Fact(Timeout = Limit)]
	public static async Task Dispose_AfterTheRead_GivesEveryArrayBackAtOnce()
	{
		await using Run run = Start(100);
		await run.Buffer.Items.Within();

		run.Buffer.Dispose();

		Assert.Equal(run.Pool.Rents, run.Pool.Returns);
		Assert.Equal(0, run.Pool.Outstanding);
	}

	[Theory(Timeout = Limit)]
	[InlineData(1)]
	[InlineData(16)]
	[InlineData(50)]
	[InlineData(100)]
	public static async Task DisposeInTheBodyOfALoop_ThrowsAtTheNextStep_TheLastRowIncluded(int disposeAt)
	{
		await using Run run = Start(100);
		await run.Buffer.Items.Within();
		List<int> ids = [];

		await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
		{
			await foreach (ChannelRow row in run.Buffer.AsAsyncEnumerable(Ct).WithCancellation(Ct))
			{
				ids.Add(row.Id);
				if (row.Id == disposeAt) run.Buffer.Dispose();
			}
		});

		Assert.Equal(Ids(disposeAt), ids);
		Assert.Equal(0, run.Pool.Outstanding);
	}

	[Fact(Timeout = Limit)]
	public static async Task ALoopThatEndsNormally_HasGivenEveryRow_AndItemsHasTheSame()
	{
		await using Run run = Start(5_000);
		List<int> ids = [];
		await foreach (ChannelRow row in run.Buffer.AsAsyncEnumerable(Ct).WithCancellation(Ct))
			ids.Add(row.Id);

		Assert.Equal(Ids(5_000), ids);
		Assert.Equal(ids, (await run.Buffer.Items.Within()).Select(static row => row.Id));
	}
}
