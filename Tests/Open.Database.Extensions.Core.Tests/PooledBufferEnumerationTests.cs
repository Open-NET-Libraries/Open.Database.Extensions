using static Open.Database.Extensions.Tests.ChannelWait;
using static Open.Database.Extensions.Tests.ReaderFixtures;

#nullable enable

namespace Open.Database.Extensions.Tests;

// PooledBuffer<T> as IAsyncEnumerable<T>: rows while the read runs (an array at a time), again and again until the buffer is disposed.
// The arrays hold 16, 32, 64 ... rows, and an array is handed over when the row after its last one arrives, or when the read ends:
// a read held at row 21 has handed over exactly the first 16.
// Every wait is bounded.
[ExcludeFromCodeCoverage]
public static class PooledBufferEnumerationTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	const int HeldRow = 21;
	const int HandedOver = 16;

	static (PooledBuffer<ChannelRow> Buffer, ChannelTestReader Reader) Start(
		int rows,
		int? holdAtRow = null,
		int? failAtRow = null,
		CancellationToken? token = null)
	{
		ChannelTestReader reader = new(rows, failAtRow: failAtRow);
		if (holdAtRow is { } held) reader.Hold(held);
		PooledBuffer<ChannelRow> buffer
			= new FakeDbCommand(new FakeDbConnection(), () => reader)
				.Map<ChannelRow>()
				.ToPooledBuffer(token ?? Ct);

		return (buffer, reader);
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

	[Fact]
	public static async Task Loop_GetsRows_WhileTheReadStillRuns()
	{
		var (buffer, reader) = Start(100, holdAtRow: HeldRow);
		await using (buffer)
		{
			await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct);
			await Take(rows, 1, HandedOver);

			Task<bool> next = Next(rows);
			Assert.False(next.IsCompleted);
			Assert.False(buffer.Items.IsCompleted);

			reader.Release();
			Assert.True(await next.Within());
			Assert.Equal(HandedOver + 1, rows.Current.Id);
			await Take(rows, HandedOver + 2, 100);
			Assert.False(await Next(rows).Within());
		}
	}

	[Fact]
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

		await using PooledBuffer<ChannelRow> buffer
			= new FakeDbCommand(new FakeDbConnection(), () => reader)
				.Map<ChannelRow>()
				.ToPooledBuffer(Ct);

		try
		{
			await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct);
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
	[Theory]
	[InlineData(17, 0)]
	[InlineData(18, 16)]
	[InlineData(49, 16)]
	[InlineData(50, 48)]
	public static async Task AHeldRead_HasHandedOverWholeArraysOnly(int heldRow, int readable)
	{
		var (buffer, reader) = Start(100, holdAtRow: heldRow);
		await using (buffer)
		{
			Assert.True(reader.WaitReached(TimeSpan.FromSeconds(30)));
			await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct);
			await Take(rows, 1, readable);

			Task<bool> next = Next(rows);
			Assert.False(next.IsCompleted);

			reader.Release();
			Assert.True(await next.Within());
			Assert.Equal(readable + 1, rows.Current.Id);
		}
	}

	[Theory]
	[InlineData(1)]
	[InlineData(16)]
	[InlineData(17)]
	[InlineData(48)]
	[InlineData(49)]
	public static async Task ALoop_GivesEveryRow_AtTheArrayBoundaries(int count)
	{
		var (buffer, _) = Start(count);
		await using (buffer)
		{
			Assert.Equal(Ids(count), await ReadAll(buffer).Within());
			Assert.Equal(Ids(count), await ReadAll(buffer).Within());
		}
	}

	[Fact]
	public static async Task EveryLoop_StartsAtTheFirstRow_DuringTheReadAndAfterIt()
	{
		var (buffer, reader) = Start(100, holdAtRow: HeldRow);
		await using (buffer)
		{
			Task<List<int>> early = ReadAll(buffer);
			Task<List<int>> second = ReadAll(buffer);
			reader.Release();

			Assert.Equal(Ids(100), await early.Within());
			Assert.Equal(Ids(100), await second.Within());
			await buffer.Items.Within();
			Assert.Equal(Ids(100), await ReadAll(buffer).Within());
			Assert.Equal(100, reader.SyncReads - 1);
		}
	}

	[Fact]
	public static async Task ManyLoops_BesideTheProducer_AllSeeEveryRowInOrder()
	{
		const int count = 50_000;
		for (int round = 0; round < 20; ++round)
		{
			var (buffer, _) = Start(count);
			await using (buffer)
			{
				Task<List<int>>[] loops = [.. Enumerable.Range(0, 4)
					.Select(_ => Task.Run(() => ReadAll(buffer), Ct))];

				foreach (Task<List<int>> loop in loops)
					Assert.Equal(Ids(count), await loop.Within());
			}
		}
	}

	[Fact]
	public static async Task FailedRead_GivesItsRows_ThenItsException_ToEveryLoop()
	{
		var (buffer, _) = Start(100, failAtRow: HeldRow);
		await using (buffer)
		{
			var expected = await Assert.ThrowsAsync<InvalidOperationException>(
				() => buffer.Items.Within());
			Assert.Equal("a row failed", expected.Message);

			for (int pass = 0; pass < 2; ++pass)
			{
				List<int> ids = [];
				var actual = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
				{
					await foreach (ChannelRow row in buffer.WithCancellation(Ct))
						ids.Add(row.Id);
				});

				Assert.Same(expected, actual);
				Assert.Equal(Ids(HeldRow - 1), ids);
			}
		}
	}

	[Fact]
	public static async Task CanceledRead_EndsTheLoop_WithTheCallersToken()
	{
		using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		var (buffer, reader) = Start(100, holdAtRow: HeldRow, token: cts.Token);
		await using (buffer)
		{
			await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct);
			await Take(rows, 1, HandedOver);

			cts.Cancel();
			reader.Release();

			var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
			{
				while (await Next(rows).Within()) { }
			});

			Assert.Equal(cts.Token, canceled.CancellationToken);
		}
	}

	[Fact]
	public static async Task CancelingALoop_WhileItWaits_DoesNotStopTheRead()
	{
		var (buffer, reader) = Start(100, holdAtRow: HeldRow);
		await using (buffer)
		{
			using CancellationTokenSource cts = new();
			await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(cts.Token);
			await Take(rows, 1, HandedOver);

			Task<bool> next = Next(rows);
			cts.Cancel();
			await Assert.ThrowsAnyAsync<OperationCanceledException>(() => next.Within());

			reader.Release();
			Assert.Equal(100, (await buffer.Items.Within()).Count);
		}
	}

	[Fact]
	public static async Task LeavingALoopEarly_DoesNotStopTheRead()
	{
		var (buffer, reader) = Start(100, holdAtRow: HeldRow);
		await using (buffer)
		{
			await using (IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct))
				await Take(rows, 1, 3);

			reader.Release();
			Assert.Equal(100, (await buffer.Items.Within()).Count);
		}
	}

	[Fact]
	public static async Task Dispose_EndsAWaitingLoop()
	{
		var (buffer, reader) = Start(100, holdAtRow: HeldRow);
		await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct);
		await Take(rows, 1, HandedOver);
		Task<bool> next = Next(rows);

		buffer.Dispose();

		await Assert.ThrowsAsync<ObjectDisposedException>(() => next.Within());
		reader.Release();
		await buffer.DisposeAsync();
	}

	[Fact]
	public static async Task AfterDispose_ARunningLoopAndANewOne_Throw()
	{
		var (buffer, _) = Start(100);
		await buffer.Items.Within();
		await using IAsyncEnumerator<ChannelRow> rows = buffer.GetAsyncEnumerator(Ct);
		await Take(rows, 1, 3);

		await buffer.DisposeAsync();

		await Assert.ThrowsAsync<ObjectDisposedException>(() => Next(rows).Within());
		Assert.Throws<ObjectDisposedException>(() => buffer.GetAsyncEnumerator(Ct));
	}

	[Fact]
	public static async Task EmptyResult_AndFrom_CanBeLoopedOver()
	{
		var (empty, _) = Start(0);
		await using (empty)
			Assert.Empty(await ReadAll(empty).Within());

		await using PooledBuffer<ChannelRow> from
			= PooledBuffer<ChannelRow>.From([new(1), new(2), new(3)]);

		Assert.Equal(Ids(3), await ReadAll(from).Within());
		Assert.Equal(Ids(3), await ReadAll(from).Within());

		await using PooledBuffer<ChannelRow> none = PooledBuffer<ChannelRow>.From([]);
		Assert.Empty(await ReadAll(none).Within());
	}
}
