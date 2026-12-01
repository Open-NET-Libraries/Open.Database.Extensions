using static Open.Database.Extensions.Tests.ChannelWait;
using static Open.Database.Extensions.Tests.ReaderFixtures;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The rows of a PooledBuffer<T> as a stream (AsAsyncEnumerable): rows while the read runs (an array at a time), again and again until the buffer is disposed.
// The arrays hold 16, 32, 64 ... rows, and an array is handed over when the row after its last one arrives, or when the read ends:
// a read held at row 21 has handed over exactly the first 16.
// Every test has a time limit.
[ExcludeFromCodeCoverage]
public static class PooledBufferEnumerationTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// Every test has a time limit: a lost wake-up fails it instead of hanging the run.
	const int Limit = 60_000;

	const int HeldRow = 21;
	const int HandedOver = 16;

	// A buffer over a reader that a test can hold. Disposing lets a held read go first,
	// so a failed assert does not sit out the reader's own time limit.
	sealed class Run(PooledBuffer<ChannelRow> buffer, ChannelTestReader reader) : IAsyncDisposable
	{
		public PooledBuffer<ChannelRow> Buffer { get; } = buffer;

		public ChannelTestReader Reader { get; } = reader;

		public ValueTask DisposeAsync()
		{
			Reader.Release();
			return Buffer.DisposeAsync();
		}
	}

	static Run Start(
		int rows,
		int? holdAtRow = null,
		int? failAtRow = null,
		CancellationToken? token = null)
	{
		ChannelTestReader reader = new(rows, failAtRow: failAtRow);
		if (holdAtRow is { } held) reader.Hold(held);
		var buffer
			= new FakeDbCommand(new FakeDbConnection(), () => reader)
				.Map<ChannelRow>()
				.ToPooledBuffer(token ?? Ct);

		return new(buffer, reader);
	}

	static Task<bool> Next<T>(IAsyncEnumerator<T> rows)
		=> rows.MoveNextAsync().AsTask();

	static async Task Take(IAsyncEnumerator<ChannelRow> rows, int from, int to)
	{
		for (int id = from; id <= to; ++id)
		{
			Assert.True(await Next(rows).Within());
			Assert.Equal(id, rows.Current.Id);
		}
	}

	static async Task<List<int>> ReadAll(IAsyncEnumerable<ChannelRow> source)
	{
		List<int> ids = [];
		await foreach (ChannelRow row in source.WithCancellation(Ct))
			ids.Add(row.Id);

		return ids;
	}

	[Fact(Timeout = Limit)]
	public static async Task Loop_GetsRows_WhileTheReadStillRuns()
	{
		await using Run run = Start(100, holdAtRow: HeldRow);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		await Take(rows, 1, HandedOver);

		Task<bool> next = Next(rows);
		Assert.False(next.IsCompleted);
		Assert.False(run.Buffer.Items.IsCompleted);

		run.Reader.Release();
		Assert.True(await next.Within());
		Assert.Equal(HandedOver + 1, rows.Current.Id);
		await Take(rows, HandedOver + 2, 100);
		Assert.False(await Next(rows).Within());
	}

	[Fact(Timeout = Limit)]
	public static async Task ALoopThatWaits_IsWokenByTheHandOver_NotOnlyByTheEnd()
	{
		// The read is held before its first row, then again at row 21, so only the hand-over of the first array can wake the loop.
		using ManualResetEventSlim first = new();
		using ManualResetEventSlim second = new();
		var reader = TrackedRows(100, read =>
		{
			ManualResetEventSlim? gate = read == 1 ? first : read == HeldRow ? second : null;
			if (gate?.Wait(TimeSpan.FromSeconds(30), CancellationToken.None) == false)
				throw new TimeoutException("the held read was never released");
		});

		await using var buffer
			= new FakeDbCommand(new FakeDbConnection(), () => reader)
				.Map<ChannelRow>()
				.ToPooledBuffer(Ct);

		try
		{
			await using IAsyncEnumerator<ChannelRow> rows = buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
			Task<bool> next = Next(rows);
			Assert.False(next.IsCompleted);

			first.Set();
			Assert.True(await next.Within());
			Assert.Equal(1, rows.Current.Id);
			Assert.False(buffer.Items.IsCompleted);
		}
		finally
		{
			first.Set();
			second.Set();
		}
	}

	// The arrays hold 16, 32 and 64 rows. A read held at a row has handed over only the arrays that an earlier row did not fit in.
	[Theory(Timeout = Limit)]
	[InlineData(17, 0)]
	[InlineData(18, 16)]
	[InlineData(49, 16)]
	[InlineData(50, 48)]
	public static async Task AHeldRead_HasHandedOverWholeArraysOnly(int heldRow, int readable)
	{
		await using Run run = Start(100, holdAtRow: heldRow);
		Assert.True(run.Reader.WaitReached(TimeSpan.FromSeconds(30)));
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		await Take(rows, 1, readable);

		Task<bool> next = Next(rows);
		Assert.False(next.IsCompleted);

		run.Reader.Release();
		Assert.True(await next.Within());
		Assert.Equal(readable + 1, rows.Current.Id);
	}

	[Theory(Timeout = Limit)]
	[InlineData(1)]
	[InlineData(16)]
	[InlineData(17)]
	[InlineData(48)]
	[InlineData(49)]
	public static async Task ALoop_GivesEveryRow_AtTheArrayBoundaries(int count)
	{
		await using Run run = Start(count);
		Assert.Equal(Ids(count), await ReadAll(run.Buffer.AsAsyncEnumerable(Ct)).Within());
		Assert.Equal(Ids(count), await ReadAll(run.Buffer.AsAsyncEnumerable(Ct)).Within());
	}

	[Fact(Timeout = Limit)]
	public static async Task EveryLoop_StartsAtTheFirstRow_DuringTheReadAndAfterIt()
	{
		await using Run run = Start(100, holdAtRow: HeldRow);
		Task<List<int>> early = ReadAll(run.Buffer.AsAsyncEnumerable(Ct));
		Task<List<int>> second = ReadAll(run.Buffer.AsAsyncEnumerable(Ct));
		run.Reader.Release();

		Assert.Equal(Ids(100), await early.Within());
		Assert.Equal(Ids(100), await second.Within());
		await run.Buffer.Items.Within();
		Assert.Equal(Ids(100), await ReadAll(run.Buffer.AsAsyncEnumerable(Ct)).Within());

		// One read of the database for all three loops: a read per row, and the last one that found none.
		Assert.Equal(101, run.Reader.SyncReads);
	}

	[Fact(Timeout = Limit)]
	public static async Task ManyLoops_BesideTheProducer_AllSeeEveryRowInOrder()
	{
		const int count = 5_000;
		for (int round = 0; round < 2; ++round)
		{
			await using Run run = Start(count);
			Task<List<int>>[] loops = [.. Enumerable.Range(0, 4)
				.Select(_ => Task.Run(() => ReadAll(run.Buffer.AsAsyncEnumerable(Ct)), Ct))];

			foreach (Task<List<int>> loop in loops)
				Assert.Equal(Ids(count), await loop.Within());
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task FailedRead_GivesItsRows_ThenItsException_ToEveryLoop()
	{
		await using Run run = Start(100, failAtRow: HeldRow);
		var expected = await Assert.ThrowsAsync<InvalidOperationException>(
			() => run.Buffer.Items.Within());
		Assert.Equal("a row failed", expected.Message);

		for (int pass = 0; pass < 2; ++pass)
		{
			List<int> ids = [];
			var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
			{
				await foreach (ChannelRow row in run.Buffer.AsAsyncEnumerable(Ct).WithCancellation(Ct))
					ids.Add(row.Id);
			});

			Assert.Same(expected, actual);
			Assert.Equal(Ids(HeldRow - 1), ids);
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task AFailure_ReachesAWaitingLoop_AfterItsRows()
	{
		await using Run run = Start(100, holdAtRow: HeldRow, failAtRow: HeldRow);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		await Take(rows, 1, HandedOver);

		Task<bool> next = Next(rows);
		Assert.False(next.IsCompleted);

		run.Reader.Release();
		Assert.True(await next.Within());
		Assert.Equal(HandedOver + 1, rows.Current.Id);
		await Take(rows, HandedOver + 2, HeldRow - 1);

		var actual = await Assert.ThrowsAsync<InvalidOperationException>(
			() => Next(rows).Within());
		var expected = await Assert.ThrowsAsync<InvalidOperationException>(
			() => run.Buffer.Items.Within());
		Assert.Same(expected, actual);
	}

	[Fact(Timeout = Limit)]
	public static async Task CanceledRead_EndsTheLoop_WithTheCallersToken()
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		await using Run run = Start(100, holdAtRow: HeldRow, token: cts.Token);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		await Take(rows, 1, HandedOver);

		cts.Cancel();
		run.Reader.Release();

		var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			while (await Next(rows).Within()) { }
		});

		Assert.Equal(cts.Token, canceled.CancellationToken);
	}

	[Fact(Timeout = Limit)]
	public static async Task CancelingALoop_WhileItWaits_DoesNotStopTheRead()
	{
		await using Run run = Start(100, holdAtRow: HeldRow);
		using CancellationTokenSource cts = new();
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(cts.Token).GetAsyncEnumerator(cts.Token);
		await Take(rows, 1, HandedOver);

		Task<bool> next = Next(rows);
		cts.Cancel();
		await Assert.ThrowsAnyAsync<OperationCanceledException>(() => next.Within());

		run.Reader.Release();
		Assert.Equal(100, (await run.Buffer.Items.Within()).Count);
	}

	[Fact(Timeout = Limit)]
	public static async Task LeavingALoopEarly_DoesNotStopTheRead()
	{
		await using Run run = Start(100, holdAtRow: HeldRow);
		await using (IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct))
			await Take(rows, 1, 3);

		run.Reader.Release();
		Assert.Equal(100, (await run.Buffer.Items.Within()).Count);
	}

	[Fact(Timeout = Limit)]
	public static async Task Dispose_EndsAWaitingLoop()
	{
		await using Run run = Start(100, holdAtRow: HeldRow);
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		await Take(rows, 1, HandedOver);
		Task<bool> next = Next(rows);

		run.Buffer.Dispose();

		await Assert.ThrowsAsync<ObjectDisposedException>(() => next.Within());
	}

	[Fact(Timeout = Limit)]
	public static async Task AfterDispose_ARunningLoopAndANewOne_Throw()
	{
		await using Run run = Start(100);
		await run.Buffer.Items.Within();
		await using IAsyncEnumerator<ChannelRow> rows = run.Buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
		await Take(rows, 1, 3);

		await run.Buffer.DisposeAsync();

		await Assert.ThrowsAsync<ObjectDisposedException>(() => Next(rows).Within());
#pragma warning disable RCS1021 // Convert lambda expression body to expression body
		Assert.Throws<ObjectDisposedException>(() => { _ = run.Buffer.AsAsyncEnumerable(Ct); });
#pragma warning restore RCS1021 // Convert lambda expression body to expression body
	}

	[Fact(Timeout = Limit)]
	public static async Task EmptyResult_AndFrom_CanBeLoopedOver()
	{
		await using Run empty = Start(0);
		Assert.Empty(await ReadAll(empty.Buffer.AsAsyncEnumerable(Ct)).Within());

		await using var from
			= PooledBuffer<ChannelRow>.From([new(1), new(2), new(3)]);

		Assert.Equal(Ids(3), await ReadAll(from.AsAsyncEnumerable(Ct)).Within());
		Assert.Equal(Ids(3), await ReadAll(from.AsAsyncEnumerable(Ct)).Within());

		await using var none = PooledBuffer<ChannelRow>.From([]);
		Assert.Empty(await ReadAll(none.AsAsyncEnumerable(Ct)).Within());
	}
}
