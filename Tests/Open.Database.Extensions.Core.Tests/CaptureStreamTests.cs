using System.Threading.Tasks.Dataflow;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The captures on the stream paths (Stream, StreamBuffered, the pooled
// streams and buffer), on the Channel and Dataflow members, and on the edges:
// a failed run, a stall, a cancel mid-read, a command that re-implements its
// reader. Every armed capture completes, and none hangs.
[ExcludeFromCodeCoverage]
public static class CaptureStreamTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	public sealed record Row(int Id);

	static void Contains(Exception ex, params string[] phrases)
	{
		foreach (string phrase in phrases) Assert.Contains(phrase, ex.Message);
	}

	static MappedQuery<Row> Query(
		CaptureConnection c,
		out DbCapture<int> total)
		=> c.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out total);

	// ---- a run that fails ------------------------------------------------

	[Fact]
	public static async Task AFailedRun_FaultsIt_WithTheSameException()
	{
		var fault = new InvalidOperationException("the provider failed");
		var c = new CaptureConnection(("total", 9)) { Fault = fault };
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		Assert.Same(
			fault,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await query.ToListAsync(Token)));
		Assert.Same(
			fault,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total));
	}

	[Fact]
	public static async Task AFailedStream_FaultsIt()
	{
		var fault = new InvalidOperationException("the provider failed");
		var c = new CaptureConnection(("total", 9)) { Fault = fault };
		IAsyncEnumerable<Row> rows = Query(c, out DbCapture<int> total)
			.ToPooledStream(Token);

		await Assert.ThrowsAsync<InvalidOperationException>(async () =>
		{
			await foreach (Row _ in rows) { }
		});
		Assert.Same(
			fault,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total));
	}

	// ---- the streams -----------------------------------------------------

	[Theory]
	[InlineData(0)]
	[InlineData(2)]
	public static async Task AStall_FaultsIt_WithTheTimeout(int bufferSize)
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 50 };
		IAsyncEnumerable<Row> rows = Query(c, out DbCapture<int> total)
			.StreamBuffered(TimeSpan.FromMilliseconds(50), bufferSize, Token);

		await Assert.ThrowsAsync<TimeoutException>(async () =>
		{
			await foreach (Row _ in rows)
			{
				await Task.Delay(400, Token);
			}
		});
		await Assert.ThrowsAsync<TimeoutException>(async () => await total);
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	public static async Task ACancelWhileItRuns_CancelsIt(string kind)
	{
		var c = new CaptureConnection(("total", 9))
		{
			Gate = new(TaskCreationOptions.RunContinuationsAsynchronously),
		};
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);
		var forever = Timeout.InfiniteTimeSpan;

		// The command waits at its gate; the enumeration's token cancels it.
		await (kind switch
		{
			"Stream" => CancelFirst(query.Stream(forever, Token)),
			"StreamBuffered" => CancelFirst(
				query.StreamBuffered(forever, 4, Token)),
			"ToPooledStream" => CancelFirst(query.ToPooledStream(Token)),
			_ => CancelFirst(query.ToPooledBufferStream(Token)),
		});

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await total);
		Assert.Equal(0, c.Executed);

		static async Task CancelFirst<TItem>(IAsyncEnumerable<TItem> items)
		{
			using var stop = new CancellationTokenSource();
			IAsyncEnumerator<TItem> e = items.GetAsyncEnumerator(stop.Token);
			try
			{
				Task<bool> first = e.MoveNextAsync()
					.AsTask();
				await stop.CancelAsync();
				await Assert.ThrowsAnyAsync<OperationCanceledException>(
					() => first);
			}
			finally
			{
				await e.DisposeAsync();
			}
		}
	}

	[Fact]
	public static async Task ASecondEnumeration_IsRefused_AndLeavesTheFirstRun()
	{
		var c = new CaptureConnection(("total", 9));
		IAsyncEnumerable<Row> rows = Query(c, out DbCapture<int> total)
			.Stream(Timeout.InfiniteTimeSpan, Token);

		int count = 0;
		await foreach (Row _ in rows)
		{
			++count;
		}

		Contains(
			Assert.Throws<InvalidOperationException>(
				() => rows.GetAsyncEnumerator(Token)),
			"can be enumerated only once");
		Assert.Equal(3, count);
		Assert.Equal(9, await total);
	}

	[Fact]
	public static async Task APooledBufferDisposedMidRead_StillDelivers()
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 200_000 };
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		// Disposed once the first chunk has arrived: the read has started.
		PooledBuffer<Row> buffer = query.ToPooledBuffer(Token);
		await using (IAsyncEnumerator<Row> e = buffer.AsAsyncEnumerable(Token)
			.GetAsyncEnumerator(Token))
		{
			Assert.True(await e.MoveNextAsync());
		}

		buffer.Dispose();

		// Stopped at a chunk, or read to the end: the outputs either way.
		Assert.Equal(9, await total);
		Assert.Equal(1, c.Executed);
	}

	// The buffer's read starts on the ambient scheduler: one that refuses
	// the start leaves nothing running, and the capture faults with the
	// call's exception instead of waiting.
	[Fact]
	public static void APooledBuffer_WhoseSchedulerRefusesTheStart_FaultsIt()
	{
		var c = new CaptureConnection(("total", 9));
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		Exception? thrown = null;
		var call = new Task(() => thrown = Record.Exception(
			() => query.ToPooledBuffer(Token)));
		call.RunSynchronously(new RefusingScheduler());

		Assert.IsType<TaskSchedulerException>(thrown);
		Task<int> task = total.AsTask();
		Assert.True(task.IsFaulted);
		Assert.Same(thrown, task.Exception!.InnerException);
		Assert.Equal(0, c.Executed);
	}

	// Runs a task inline, and refuses to queue one.
	sealed class RefusingScheduler : TaskScheduler
	{
		protected override void QueueTask(Task task)
			=> throw new InvalidOperationException(
				"This scheduler queues nothing.");

		protected override bool TryExecuteTaskInline(
			Task task,
			bool taskWasPreviouslyQueued)
			=> TryExecuteTask(task);

		protected override IEnumerable<Task> GetScheduledTasks()
			=> [];
	}

	[Fact]
	public static async Task APooledBuffer_WithACanceledToken_CancelsIt()
	{
		var c = new CaptureConnection(("total", 9));
		using var canceled = new CancellationTokenSource();
		await canceled.CancelAsync();
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		using (PooledBuffer<Row> buffer = query.ToPooledBuffer(canceled.Token))
		{
			await Assert.ThrowsAnyAsync<OperationCanceledException>(
				async () => await buffer.Items);
		}

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await total);
		Assert.Equal(0, c.Executed);
	}

	// ---- Channel and Dataflow --------------------------------------------

	public static TheoryData<string> Entries
		=> new(
			"ToChannelReader",
			"ToChannel",
			"ToBoundedChannelReader",
			"ToBoundedChannel",
			"ToChannel(target)",
			"ToChannelHoldingConnection",
			"AsSourceBlock",
			"ToTargetBlock",
			"ToTargetBlockHoldingConnection");

	// Every member claims the capture at its call, before its first await,
	// and the capture completes with the pass.
	[Theory]
	[MemberData(nameof(Entries))]
	public static async Task EveryChannelAndBlockMember_ArmsAtTheCall(
		string entry)
	{
		var c = new CaptureConnection(("total", 9))
		{
			Gate = new(TaskCreationOptions.RunContinuationsAsynchronously),
		};
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		Func<Task<long>> drain = Start(query, entry);

		// Armed, not complete: AsTask would throw "has not started" if not.
		Task<int> pending = total.AsTask();
		Assert.False(pending.IsCompleted);

		c.Gate.SetResult();
		Assert.Equal(3, await drain());
		Assert.Equal(9, await total);
		Assert.Equal(1, c.Executed);
	}

	// Starts the member and returns what drains it, with the row count.
	static Func<Task<long>> Start(MappedQuery<Row> query, string entry)
	{
		var forever = Timeout.InfiniteTimeSpan;
		switch (entry)
		{
			case "ToChannelReader":
				return Drain(query.ToChannelReader(Token));
			case "ToChannel":
				return Drain(query.ToChannel(Token).Reader);
			case "ToBoundedChannelReader":
				return Drain(query.ToBoundedChannelReader(1, Token));
			case "ToBoundedChannel":
				return Drain(query.ToBoundedChannel(1, Token).Reader);
			case "ToChannel(target)":
			{
				var channel = Channel.CreateUnbounded<Row>();
				ValueTask<long> pass = query.ToChannel(channel, true, Token);
				return async () =>
				{
					long count = await pass;
					await Drain(channel.Reader)();
					return count;
				};
			}
			case "ToChannelHoldingConnection":
			{
				var channel = Channel.CreateUnbounded<Row>();
				ValueTask<long> pass = query.ToChannelHoldingConnection(
					channel,
					forever,
					Token);
				return async () => await pass;
			}
			case "AsSourceBlock":
			{
				IReceivableSourceBlock<Row> block = query.AsSourceBlock(Token);
				return async () =>
				{
					long count = 0;
					while (await block.OutputAvailableAsync(Token))
					{
						while (block.TryReceive(out _)) ++count;
					}

					await block.Completion;
					return count;
				};
			}
			case "ToTargetBlock":
			{
				var block = new BufferBlock<Row>();
				ValueTask<long> pass = query.ToTargetBlock(block, Token);
				return async () => await pass;
			}
			default:
			{
				var block = new BufferBlock<Row>();
				ValueTask<long> pass = query.ToTargetBlockHoldingConnection(
					block,
					forever,
					Token);
				return async () => await pass;
			}
		}

		static Func<Task<long>> Drain(ChannelReader<Row> reader)
			=> async () =>
			{
				long count = 0;
				await foreach (Row _ in reader.ReadAllAsync(Token)) ++count;
				return count;
			};
	}

	[Fact]
	public static async Task AClosedChannel_RunsNothing_AndSaysSo()
	{
		var c = new CaptureConnection(("total", 9));
		var channel = Channel.CreateUnbounded<Row>();
		channel.Writer.Complete();

		long count = await Query(c, out DbCapture<int> total)
			.ToChannel(channel, Token);

		Assert.Equal(0, count);
		Assert.Equal(0, c.Executed);
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total),
			"the query never ran",
			"its target closed");
	}

	[Fact]
	public static async Task AFinishedBlock_RunsNothing_AndSaysSo()
	{
		var c = new CaptureConnection(("total", 9));
		var block = new BufferBlock<Row>();
		block.Complete();

		// A block finishes after Complete, on its own scheduler.
		await block.Completion;

		long count = await Query(c, out DbCapture<int> total)
			.ToTargetBlock(block, Token);

		Assert.Equal(0, count);
		Assert.Equal(0, c.Executed);
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total),
			"the query never ran");
	}

	[Fact]
	public static async Task AFullChannel_HoldsTheRun_WithTheCaptureArmed()
	{
		var c = new CaptureConnection(("total", 9));
		var channel = Channel.CreateBounded<Row>(1);
		Assert.True(channel.Writer.TryWrite(new Row(0)));

		ValueTask<long> pass = Query(c, out DbCapture<int> total)
			.ToChannel(channel, true, Token);

		Assert.False(total.AsTask().IsCompleted);
		Assert.Equal(0, c.Executed);

		int read = 0;
		await foreach (Row _ in channel.Reader.ReadAllAsync(Token)) ++read;

		Assert.Equal(3, await pass);
		Assert.Equal(4, read);
		Assert.Equal(9, await total);
	}

	// A cancel while the feed waits for room: nothing ran, and the capture
	// is canceled with the call.
	[Fact]
	public static async Task AFullChannel_CanceledWhileItWaits_CancelsIt()
	{
		var c = new CaptureConnection(("total", 9));
		var channel = Channel.CreateBounded<Row>(1);
		Assert.True(channel.Writer.TryWrite(new Row(0)));
		using var stop = new CancellationTokenSource();

		ValueTask<long> pass = Query(c, out DbCapture<int> total)
			.ToChannel(channel, true, stop.Token);
		await stop.CancelAsync();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await pass);
		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await total);
		Assert.Equal(0, c.Executed);
	}

	// The cancel of the wait is what the pass reports, even when disposing
	// the unread stream fails too.
	[Fact]
	public static async Task ACanceledWait_IsNotReplacedByAFailedDispose()
	{
		var channel = Channel.CreateBounded<Row>(1);
		Assert.True(channel.Writer.TryWrite(new Row(0)));
		using var stop = new CancellationTokenSource();
		var source = new DisposeFails();

		ValueTask<long> pass = source.ToChannel(channel, true, stop.Token);
		await stop.CancelAsync();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await pass);
	}

	// A source whose one stream has no rows and fails to dispose.
	sealed class DisposeFails
		: IMappedQuery<Row>,
			IAsyncEnumerable<ReadOnlyMemory<Row>>,
			IAsyncEnumerator<ReadOnlyMemory<Row>>
	{
		public ReadOnlyMemory<Row> Current
			=> default;

		public IAsyncEnumerable<ReadOnlyMemory<Row>> ToPooledBufferStream(
			CancellationToken cancellationToken = default)
			=> this;

		public IAsyncEnumerator<ReadOnlyMemory<Row>> GetAsyncEnumerator(
			CancellationToken cancellationToken = default)
			=> this;

		public ValueTask<bool> MoveNextAsync()
			=> new(false);

		public ValueTask DisposeAsync()
			=> ValueTask.FromException(
				new InvalidOperationException("The dispose failed."));

		public IAsyncEnumerable<Row> Stream(
			TimeSpan stallTimeout,
			CancellationToken cancellationToken = default)
			=> throw new NotSupportedException();

		public IAsyncEnumerable<Row> StreamBuffered(
			TimeSpan stallTimeout,
			CancellationToken cancellationToken = default)
			=> throw new NotSupportedException();

		public IAsyncEnumerable<Row> StreamBuffered(
			TimeSpan stallTimeout,
			int bufferSize,
			CancellationToken cancellationToken = default)
			=> throw new NotSupportedException();
	}

	// A target that closes after the first row: the feed stops and disposes
	// the stream, and the captured run stops at its next chunk and delivers.
	[Theory]
	[InlineData(true)]
	[InlineData(false)]
	public static async Task ATargetClosedAfterTheFirstRow_StillDelivers(
		bool channel)
	{
		const int rows = 200_000;
		var c = new CaptureConnection(("total", 9)) { Rows = rows };
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);
		long count;

		if (channel)
		{
			var target = Channel.CreateBounded<Row>(1);
			ValueTask<long> pass = query.ToChannel(target, false, Token);
			await target.Reader.ReadAsync(Token);
			target.Writer.Complete();
			count = await pass;
		}
		else
		{
			var target = new BufferBlock<Row>(new() { BoundedCapacity = 1 });
			ValueTask<long> pass = query.ToTargetBlock(target, false, Token);
			await target.ReceiveAsync(Token);
			target.Complete();
			count = await pass;
		}

		Assert.InRange(count, 1, rows - 1);
		Assert.Equal(9, await total);
	}

	// The stall signal is seen through the capture's wrapper: the channel
	// made no room in time, and the capture has the same timeout.
	[Fact]
	public static async Task AFullChannel_PastTheStallTimeout_FaultsIt()
	{
		// More rows than the channel and the stream hold: the read stalls.
		var c = new CaptureConnection(("total", 9)) { Rows = 50 };
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		await Assert.ThrowsAsync<TimeoutException>(
			async () => await query.ToChannelHoldingConnection(
				Channel.CreateBounded<Row>(1),
				TimeSpan.FromMilliseconds(100),
				Token));
		await Assert.ThrowsAsync<TimeoutException>(async () => await total);
	}

	// A canceled token throws at the call, before the stream exists: nothing
	// is armed, and awaiting the capture throws instead of waiting.
	[Fact]
	public static async Task ACanceledToken_ThrowsAtTheCall_AndArmsNothing()
	{
		var c = new CaptureConnection(("total", 9));
		using var canceled = new CancellationTokenSource();
		await canceled.CancelAsync();

		MappedQuery<Row> toChannel = Query(c, out DbCapture<int> first);
		MappedQuery<Row> toBlock = Query(c, out DbCapture<int> second);

		Assert.Throws<OperationCanceledException>(
			() => toChannel.ToChannelReader(canceled.Token));
		Assert.Throws<OperationCanceledException>(
			() => toBlock.AsSourceBlock(canceled.Token));

		foreach (DbCapture<int> capture in (DbCapture<int>[])[first, second])
		{
			Contains(
				Assert.Throws<InvalidOperationException>(
					() => { _ = capture.AsTask(); }),
				"has not started");
		}

		Assert.Equal(0, c.Executed);
	}

	// ---- a command that re-implements its reader -------------------------

	// Its own reader function never adds the outputs: a captured run takes
	// the command's own reader path, so the capture is claimed and filled.
	sealed class OwnReaderCommand(CaptureConnection connection)
		: ExpressiveCommand(
			() => connection,
			CommandType.StoredProcedure,
			"p"),
		IExecuteReader
	{
		public int OwnReads { get; private set; }

		async ValueTask<TResult>
			IExecuteReader.ExecuteReaderAsync<TState, TResult>(
			TState state,
			Func<IDataReader, TState, ValueTask<TResult>> transform,
			CommandBehavior behavior,
			CancellationToken cancellationToken)
		{
			OwnReads++;
			using var table = new DataTable();
			table.Columns.Add("Id", typeof(int));
			table.Rows.Add(1);
			await using DataTableReader reader = table.CreateDataReader();
			return await transform(reader, state);
		}
	}

	[Fact]
	public static async Task ACommandThatReimplementsItsReader_StillFillsIt()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);

		List<Row> rows = await command.CaptureOutput<int>(
				"total",
				out DbCapture<int> total)
			.Map<Row>()
			.ToListAsync(Token);

		Assert.Equal(3, rows.Count);
		Assert.Equal(9, await total);
		Assert.Equal(0, command.OwnReads);

		// Without a capture, its own reader runs as before.
		var plain = new OwnReaderCommand(c);
		Assert.Single(await plain.Map<Row>()
			.ToListAsync(Token));
		Assert.Equal(1, plain.OwnReads);
	}

	[Fact]
	public static async Task ACommandThatReimplementsItsReader_OnAQueryCapture()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);

		List<Row> rows = await command.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.ToListAsync(Token);

		Assert.Equal(3, rows.Count);
		Assert.Equal(9, await total);
		Assert.Equal(0, command.OwnReads);
	}

	// The synchronous path is refused before its own reader is asked.
	[Fact]
	public static void ACommandThatReimplementsItsReader_RefusesSync()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);
		MappedQuery<Row> query = command.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		Contains(
			Assert.Throws<InvalidOperationException>(() => query.ToList()),
			"captures only work with async terminals");
		Assert.Equal(0, command.OwnReads);
		Assert.Equal(0, c.Executed);
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => { _ = total.AsTask(); }),
			"has not started");
	}

	// ---- an argument guard -----------------------------------------------

	// The guard throws before anything is armed (decision 9): the capture
	// was never started, so awaiting it throws instead of waiting forever.
	[Fact]
	public static async Task ANullTransform_ThrowsBeforeArming()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);
		var reader = (IExecuteReader)command;

		await Assert.ThrowsAsync<ArgumentNullException>(
			async () => await reader.ExecuteReaderAsync<int, int>(
				0,
				null!,
				CommandBehavior.Default,
				Token));

		Contains(
			Assert.Throws<InvalidOperationException>(() => total.GetAwaiter()),
			"has not started");
		Assert.Equal(0, c.Executed);
	}
}
