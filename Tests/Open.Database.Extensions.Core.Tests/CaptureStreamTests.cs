using System.Threading.Tasks.Dataflow;
using Open.Database.Extensions.Core;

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
			.CaptureOutput(out total, "total");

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

		var thrown = await Assert.ThrowsAsync<TimeoutException>(async () =>
		{
			await foreach (Row _ in rows)
			{
				await Task.Delay(400, Token);
			}
		});

		// The capture faults with the loop's own exception: same type and
		// message.
		var captured = await Assert.ThrowsAsync<TimeoutException>(
			async () => await total);
		Assert.Equal(thrown.Message, captured.Message);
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
			StallStream.EnumeratedTwiceMessage);
		Assert.Equal(3, count);
		Assert.Equal(9, await total);
	}

	[Fact]
	public static async Task APooledBufferDisposedMidRead_StillDelivers()
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 200_000 };
		MappedQuery<Row> query = Query(c, out DbCapture<int> total);

		// Disposed once the first chunk has arrived: the read has started.
		var buffer = query.ToPooledBuffer(Token);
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
			(Action)(() => query.ToPooledBuffer(Token))));
		call.RunSynchronously(new RefusingScheduler());

		Assert.IsType<TaskSchedulerException>(thrown);
		Task<int> task = total.AsTask();
		Assert.True(task.IsFaulted);
		Assert.Same(thrown, task.Exception.InnerException);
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

		await using (var buffer = query.ToPooledBuffer(canceled.Token))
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

	// A cancel while the source waits for room: nothing ran, and the capture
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

	// A target that closes after the first row: the source stops and disposes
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
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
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

	// A captured run reads through the library's reader, so a command type
	// that replaces it is refused, never bypassed.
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

	sealed class PlainCommand(CaptureConnection connection)
		: ExpressiveCommand(
			() => connection,
			CommandType.StoredProcedure,
			"p");

	sealed class PlainDbCommand(CaptureConnection connection)
		: ExpressiveDbCommand(
			() => connection,
			CommandType.StoredProcedure,
			"p");

	const string Replaced = "re-implementing IExecuteReader";

	static MappedQuery<Row> OnCommand(
		OwnReaderCommand command,
		out DbCapture<int> total)
		=> command.CaptureOutput(out total, "total")
			.Map<Row>();

	[Fact]
	public static void AQueryCapture_OnAReimplementingCommand_IsRefusedAtTheCall()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);
		MappedQuery<Row> query = command.Map<Row>();

		var ex = Assert.Throws<NotSupportedException>(
			() => query.CaptureOutput(out DbCapture<int> _, "total"));
		Contains(
			ex,
			nameof(OwnReaderCommand),
			Replaced,
			"read the outputs with ExecuteOutputAsync");
		Assert.Throws<NotSupportedException>(
			() => query.CaptureReturn<int>(out _));
		Assert.Throws<NotSupportedException>(
			() => query.Skip(1).CaptureOutput(out DbCapture<int> _, "total"));
		Assert.Equal(0, command.OwnReads);
		Assert.Equal(0, c.Executed);
	}

	public static TheoryData<string> RefusedTerminals
		=> new(
			"ToListAsync", "AnyAsync", "SingleResult", "AsObjectArrays",
			"Stream", "ToPooledBuffer",
			"ToChannelReader", "AsSourceBlock", "ToTargetBlock");

	// The command's capture reaches the one choke of the mapped query, at the
	// first read of each terminal, and refuses there.
	[Theory]
	[MemberData(nameof(RefusedTerminals))]
	public static async Task ACommandCapture_OnAReimplementingCommand_IsRefusedAtTheRun(
		string terminal)
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);
		DbCapture<int> total;
		var forever = Timeout.InfiniteTimeSpan;

		Func<Task> run;
		switch (terminal)
		{
			case "ToListAsync":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					run = async () => await query.ToListAsync(Token);
					break;
				}
			case "Stream":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					run = async () =>
					{
						await foreach (Row _ in query.Stream(forever, Token)) { }
					};
					break;
				}
			case "ToPooledBuffer":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					run = async () =>
					{
						await using var buffer = query.ToPooledBuffer(Token);
						await foreach (Row _ in buffer.AsAsyncEnumerable(Token)) { }
					};
					break;
				}
			case "ToChannelReader":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					var reader = query.ToChannelReader(Token);
					run = async () =>
					{
						await foreach (Row _ in reader.ReadAllAsync(Token)) { }
					};
					break;
				}
			case "AsSourceBlock":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					IReceivableSourceBlock<Row> block = query.AsSourceBlock(Token);
					run = async () => await block.Completion;
					break;
				}
			case "ToTargetBlock":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					var block = new BufferBlock<Row>();
					run = async () => await query.ToTargetBlock(block, Token);
					break;
				}
			case "AnyAsync":
				{
					MappedQuery<Row> query = OnCommand(command, out total);
					run = async () => await query.AnyAsync(Token);
					break;
				}
			case "AsObjectArrays":
				{
					command.CaptureOutput(out total, "total");
					run = async () =>
						await command.AsObjectArrays().ToListAsync(Token);
					break;
				}
			default:
				{
					command.CaptureOutput(out total, "total");
					run = async () => await command.SingleResult()
						.Map<Row>()
						.ToListAsync(Token);
					break;
				}
		}

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(run);
		Contains(
			ex,
			nameof(OwnReaderCommand),
			Replaced,
			"read the outputs with ExecuteOutputAsync");

		// Never pending: the capture completed with the same refusal.
		Assert.True(total.AsTask().IsFaulted);
		Assert.Same(
			ex,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total));
		Assert.Equal(0, command.OwnReads);
		Assert.Equal(0, c.Executed);
	}

	// CancelOnEarlyStop is refused before the reader is asked, so its own
	// message holds; the run is still refused.
	[Fact]
	public static async Task ACommandCapture_WithCancelOnEarlyStop_KeepsItsOwnMessage()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);
		MappedQuery<Row> query = OnCommand(command, out DbCapture<int> total)
			.CancelOnEarlyStop();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await query.ToListAsync(Token));
		Contains(ex, "cannot be used with CancelOnEarlyStop()");
		Assert.Same(
			ex,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total));
		Assert.Equal(0, command.OwnReads);
		Assert.Equal(0, c.Executed);
	}

	// The synchronous refusal comes first, so it keeps its message.
	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static void ACommandCapture_OnAReimplementingCommand_RefusesSync()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);
		MappedQuery<Row> query = OnCommand(command, out DbCapture<int> total);

		Contains(
			Assert.Throws<InvalidOperationException>(() => query.ToList()),
			CaptureMessages.OnlyAsyncTerminals);
		Assert.Equal(0, command.OwnReads);
		Assert.Equal(0, c.Executed);
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => { _ = total.AsTask(); }),
			"has not started");
	}

	// Without a capture, its own reader runs as before.
	[Fact]
	public static async Task AReimplementingCommand_WithoutACapture_RunsItsOwnReader()
	{
		var c = new CaptureConnection(("total", 9));
		var plain = new OwnReaderCommand(c);

		Assert.Single(await plain.Map<Row>()
			.ToListAsync(Token));
		Assert.Equal(1, plain.OwnReads);
	}

	// The way out the docs give a re-implementing command: it reads the
	// outputs through the library, not through its own reader.
	[Fact]
	public static async Task AReimplementingCommand_ReadsItsOutputs_WithExecuteOutputAsync()
	{
		var c = new CaptureConnection(("total", 9));
		var command = new OwnReaderCommand(c);

		Assert.Equal(
			9,
			await command.ExecuteOutputAsync<int>("total", Token));
		Assert.Equal(0, command.OwnReads);
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task APlainSubclass_FillsItsCapture_OnBothForms()
	{
		var c = new CaptureConnection(("total", 9));

		List<Row> onCommand = await new PlainCommand(c)
			.CaptureOutput(out DbCapture<int> first, "total")
			.Map<Row>()
			.ToListAsync(Token);
		Assert.Equal(3, onCommand.Count);
		Assert.Equal(9, await first);

		List<Row> onQuery = await new PlainCommand(c)
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> second, "total")
			.ToListAsync(Token);
		Assert.Equal(3, onQuery.Count);
		Assert.Equal(9, await second);

		List<Row> onDbCommand = await new PlainDbCommand(c)
			.CaptureOutput(out DbCapture<int> third, "total")
			.Map<Row>()
			.ToListAsync(Token);
		Assert.Equal(3, onDbCommand.Count);
		Assert.Equal(9, await third);

		List<Row> onDbQuery = await new PlainDbCommand(c)
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> fourth, "total")
			.ToListAsync(Token);
		Assert.Equal(3, onDbQuery.Count);
		Assert.Equal(9, await fourth);

		// One lookup per type, however many captured runs.
		Assert.Equal(1, ReaderReplacement.LookupCount(typeof(PlainCommand)));
		Assert.Equal(1, ReaderReplacement.LookupCount(typeof(PlainDbCommand)));
	}

	// The library's own command types are decided without a lookup.
	[Fact]
	public static async Task ALibraryCommand_WithACapture_NeedsNoLookup()
	{
		var c = new CaptureConnection(("total", 9));

		await new ExpressiveCommand(() => c, CommandType.StoredProcedure, "p")
			.CaptureOutput(out DbCapture<int> first, "total")
			.Map<Row>()
			.ToListAsync(Token);
		Assert.Equal(9, await first);

		await new ExpressiveDbCommand(() => c, CommandType.StoredProcedure, "p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> second, "total")
			.ToListAsync(Token);
		Assert.Equal(9, await second);

		Assert.Equal(
			0,
			ReaderReplacement.LookupCount(typeof(ExpressiveCommand)));
		Assert.Equal(
			0,
			ReaderReplacement.LookupCount(typeof(ExpressiveDbCommand)));
	}

	// ---- an argument guard -----------------------------------------------

	// The guard throws before anything is armed (decision 9): the capture
	// was never started, so awaiting it throws instead of waiting forever.
	[Fact]
	public static async Task ANullTransform_ThrowsBeforeArming()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> total, "total");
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
