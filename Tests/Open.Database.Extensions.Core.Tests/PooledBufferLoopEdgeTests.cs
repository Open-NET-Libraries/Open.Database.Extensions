using System.Data.Common;
using static Open.Database.Extensions.Tests.ChannelWait;
using static Open.Database.Extensions.Tests.ReaderFixtures;

#nullable enable

namespace Open.Database.Extensions.Tests;

// Loops over a PooledBuffer<T> at the edges: the loop's token with nothing to wait for, a loop that is slow,
// a read that fails, and loops that race the read or the dispose.
// Every test has a time limit.
[ExcludeFromCodeCoverage]
public static class PooledBufferLoopEdgeTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// Every test has a time limit: a lost wake-up fails it instead of hanging the run.
	const int Limit = 60_000;

	// The arrays hold 16, 32, 64 ... rows, so these are the rows whose arrival hands an array over.
	static readonly int[] HandOvers = [17, 49, 113, 241, 497];

	static PooledBuffer<ChannelRow> Read(
		DbDataReader reader,
		CancellationToken? token = null)
		=> new FakeDbCommand(new FakeDbConnection(), () => reader)
			.Map<ChannelRow>()
			.ToPooledBuffer(token ?? Ct);

	static async Task<(List<int> Ids, Exception? Error)> Collect(
		PooledBuffer<ChannelRow> source)
	{
		List<int> ids = [];
		try
		{
			await foreach (ChannelRow row in source.AsAsyncEnumerable(Ct))
				ids.Add(row.Id);

			return (ids, null);
		}
		catch (Exception ex)
		{
			return (ids, ex);
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task ALoopWhoseBodyBlocks_DoesNotStopTheRead()
	{
		ChannelTestReader reader = new(100);
		reader.Hold(21);
		await using PooledBuffer<ChannelRow> buffer = Read(reader);
		using ManualResetEventSlim body = new();
		using ManualResetEventSlim inBody = new();
		try
		{
			await using IAsyncEnumerator<ChannelRow> rows = buffer.AsAsyncEnumerable(Ct).GetAsyncEnumerator(Ct);
			for (int i = 0; i < 16; ++i)
				Assert.True(await rows.MoveNextAsync().AsTask().Within());

			// The loop is waiting now, so the hand-over of the next array is what wakes it.
			Task<bool> next = rows.MoveNextAsync().AsTask();
			Assert.False(next.IsCompleted);
			Task blocked = BlockAfter(next);

			reader.Release();
			Assert.True(inBody.Wait(TimeSpan.FromSeconds(30), Ct));
			Assert.Equal(100, (await buffer.Items.Within()).Count);
			Assert.False(blocked.IsCompleted);

			body.Set();
			await blocked.Within();
		}
		finally
		{
			reader.Release();
			body.Set();
		}

		// The body of the loop: it runs where the wake-up resumes the loop, and holds that thread.
		async Task BlockAfter(Task<bool> step)
		{
			await step.ConfigureAwait(false);
			inBody.Set();
			body.Wait(TimeSpan.FromSeconds(45), CancellationToken.None);
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task ACanceledLoopToken_IsSeen_ThoughNothingHasToBeWaitedFor()
	{
		await using PooledBuffer<ChannelRow> buffer = Read(new ChannelTestReader(100));
		await buffer.Items.Within();
		using CancellationTokenSource canceled = new();
		canceled.Cancel();

		await using IAsyncEnumerator<ChannelRow> rows = buffer.AsAsyncEnumerable(canceled.Token).GetAsyncEnumerator(canceled.Token);
		var thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			() => rows.MoveNextAsync().AsTask().Within());

		Assert.Equal(canceled.Token, thrown.CancellationToken);
		Assert.Equal(Ids(100), (await Collect(buffer)).Ids);
	}

	[Fact(Timeout = Limit)]
	public static async Task ATokenCanceledInALoop_IsSeenBeforeTheNextArray()
	{
		await using PooledBuffer<ChannelRow> buffer = Read(new ChannelTestReader(100));
		await buffer.Items.Within();
		using CancellationTokenSource cts = new();
		List<int> ids = [];

		var thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			await foreach (ChannelRow row in buffer.AsAsyncEnumerable(cts.Token).WithCancellation(cts.Token))
			{
				ids.Add(row.Id);
				if (row.Id == 1) cts.Cancel();
			}
		});

		// The first array (16 rows) is finished; the token is seen before the next.
		Assert.Equal(Ids(16), ids);
		Assert.Equal(cts.Token, thrown.CancellationToken);
	}

	[Fact(Timeout = Limit)]
	public static async Task AReadThatFailsAtItsFirstRow_GivesEveryLoopTheFailure_AndNoRow()
	{
		await using PooledBuffer<ChannelRow> buffer = Read(new ChannelTestReader(100, failAtRow: 1));

		for (int pass = 0; pass < 2; ++pass)
		{
			var (ids, error) = await Collect(buffer).Within();
			Assert.Empty(ids);
			Assert.Equal("a row failed", Assert.IsType<InvalidOperationException>(error).Message);
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task AReadCanceledBeforeItStarted_GivesEveryLoopTheCancel()
	{
		using CancellationTokenSource canceled = new();
		canceled.Cancel();
		await using PooledBuffer<ChannelRow> buffer = Read(new ChannelTestReader(100), canceled.Token);

		var (ids, error) = await Collect(buffer).Within();

		Assert.Empty(ids);
		Assert.Equal(canceled.Token, Assert.IsType<OperationCanceledException>(error, exactMatch: false).CancellationToken);
	}

	[Fact(Timeout = Limit)]
	public static async Task EveryLoop_ThrowsTheReadsOwnStack_WithoutTheEarlierLoops()
	{
		await using PooledBuffer<ChannelRow> buffer = Read(new ChannelTestReader(100, failAtRow: 21));

		string first = (await Collect(buffer).Within()).Error!.StackTrace!;
		string second = (await Collect(buffer).Within()).Error!.StackTrace!;
		string third = (await Collect(buffer).Within()).Error!.StackTrace!;

		Assert.Contains(nameof(ChannelTestReader), first, StringComparison.Ordinal);
		Assert.Contains(nameof(ChannelTestReader), third, StringComparison.Ordinal);
		Assert.Equal(second.Length, third.Length);
		Assert.True(third.Length <= first.Length, "a later loop carries frames of an earlier one");
	}

	[Fact(Timeout = Limit)]
	public static async Task ARowsFromSpanBuffer_CanBeLoopedOver_WithItsOwnPool()
	{
		CountingPool<ChannelRow> pool = new();
		PooledBuffer<ChannelRow> buffer = PooledBuffer<ChannelRow>.From([new(1), new(2), new(3)], pool, clearOnReturn: true);
		await using (buffer.ConfigureAwait(false))
		{
			Assert.Equal(Ids(3), (await Collect(buffer).Within()).Ids);
			Assert.Equal(1, pool.Outstanding);
		}

		Assert.Equal(0, pool.Outstanding);
		Assert.Equal(0, pool.Unmatched);
	}

	// A reader that lets the loops run just before each hand-over, so they are waiting when it happens.
	static TrackedReader Paced(int rows, int? failAtRow = null)
		=> TrackedRows(rows, read =>
		{
			if (Array.IndexOf(HandOvers, read) >= 0) Thread.Sleep(1);
			if (read == failAtRow) throw new InvalidOperationException("a row failed");
		});

	[Fact(Timeout = Limit)]
	public static async Task LoopsThatWaitAtEveryHandOver_AreAllWoken_AndSeeEveryRow()
	{
		for (int round = 0; round < 20; ++round)
		{
			await using PooledBuffer<ChannelRow> buffer = Read(Paced(600));
			Task<(List<int> Ids, Exception? Error)>[] loops = [.. Enumerable.Range(0, 4)
				.Select(_ => Task.Run(() => Collect(buffer), Ct))];

			foreach (var loop in loops)
			{
				var (ids, error) = await loop.Within();
				Assert.Null(error);
				Assert.Equal(Ids(600), ids);
			}
		}
	}

	[Fact(Timeout = Limit)]
	public static async Task LoopsRacingAFailure_GetEveryRowBeforeIt_ThenTheFailure()
	{
		const int failAt = 300;
		for (int round = 0; round < 20; ++round)
		{
			await using PooledBuffer<ChannelRow> buffer = Read(Paced(600, failAt));
			Task<(List<int> Ids, Exception? Error)>[] loops = [.. Enumerable.Range(0, 4)
				.Select(_ => Task.Run(() => Collect(buffer), Ct))];

			foreach (var loop in loops)
			{
				var (ids, error) = await loop.Within();
				Assert.Equal("a row failed", Assert.IsType<InvalidOperationException>(error).Message);
				Assert.Equal(Ids(failAt - 1), ids);
			}
		}
	}

	// A dispose on another thread while a row is being taken is not safe, and is documented so. What must hold
	// even then: a loop never ends normally with rows missing, and it throws only that the buffer is disposed.
	[Fact(Timeout = Limit)]
	public static async Task ALoopRacingADispose_NeverEndsShort()
	{
		for (int round = 0; round < 200; ++round)
		{
			PooledBuffer<ChannelRow> buffer = Read(Paced(120));
			Task<(List<int> Ids, Exception? Error)> loop = Task.Run(() => Collect(buffer), Ct);
			Task dispose = Task.Run(
				() =>
				{
					Thread.SpinWait(round * 50);
					buffer.Dispose();
				},
				Ct);

			await dispose.Within();
			var (ids, error) = await loop.Within();

			if (error is null) Assert.Equal(Ids(120), ids);
			else Assert.IsType<ObjectDisposedException>(error);
		}
	}
}
