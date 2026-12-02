using Open.Database.Extensions.Benchmarks;
using System.ComponentModel.DataAnnotations.Schema;
using System.Data.Common;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The captures (CaptureOutput, CaptureOutputDecimal, CaptureReturn) on a
// command and on a mapped query, over a provider that records its
// parameters, fills the outputs when it executes, and can hold an execution
// at a gate: where each capture goes, what it reads, what throws at the call,
// and how it completes.
[ExcludeFromCodeCoverage]
public static class CaptureTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	// ---- the models ------------------------------------------------------

	public sealed record Row(int Id);

	public sealed record PageInfo(int Total, int Pages);

	public sealed record Touched(int Count, int ReturnValue);

	public sealed record Money(
		[property: Column(TypeName = "decimal(10,2)")] decimal Total);

	// ---- the provider ----------------------------------------------------

	sealed class CaptureConnection(
		params (string Name, object? Value)[] outputs)
		: DbConnection
	{
		public CaptureCommand? Last { get; private set; }

		public int Executed { get; set; }

		public int Rows { get; set; } = 3;

		// When set, an async execution waits for it before it runs.
		public TaskCompletionSource? Gate { get; set; }

		public (string Name, object? Value)[] Outputs { get; } = outputs;

		[AllowNull]
		public override string ConnectionString { get; set; } = "capture";
		public override string Database => "capture";
		public override string DataSource => "capture";
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Close() { }
		public override void Open() { }

		protected override DbTransaction BeginDbTransaction(
			IsolationLevel isolationLevel)
			=> throw new NotSupportedException();

		protected override DbCommand CreateDbCommand()
			=> Last = new CaptureCommand(this);
	}

	sealed class CaptureCommand(CaptureConnection connection) : DbCommand
	{
		readonly BenchParameterCollection _parameters = [];

		public IReadOnlyList<DbParameter> All
			=> [.. _parameters.Cast<DbParameter>()];

		public DbParameter Named(string name)
			=> All.Single(p => p.ParameterName == name);

		[AllowNull]
		public override string CommandText { get; set; } = "";
		public override int CommandTimeout { get; set; }
		public override CommandType CommandType { get; set; }
		public override bool DesignTimeVisible { get; set; }
		public override UpdateRowSource UpdatedRowSource { get; set; }

		protected override DbConnection? DbConnection
		{
			get => connection;
			set { }
		}

		protected override DbParameterCollection DbParameterCollection
			=> _parameters;

		protected override DbTransaction? DbTransaction { get; set; }
		public override void Cancel() { }
		public override void Prepare() { }

		protected override DbParameter CreateDbParameter()
			=> new CaptureParameter();

		public override int ExecuteNonQuery()
		{
			Run();
			return 1;
		}

		public override object? ExecuteScalar()
		{
			Run();
			return 1;
		}

		protected override DbDataReader ExecuteDbDataReader(
			CommandBehavior behavior)
		{
			Run();
			var table = new DataTable();
			table.Columns.Add("Id", typeof(int));
			for (int i = 1; i <= connection.Rows; i++) table.Rows.Add(i);
			return table.CreateDataReader();
		}

		protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(
			CommandBehavior behavior,
			CancellationToken cancellationToken)
		{
			if (connection.Gate is { } gate) await gate.Task;
			return ExecuteDbDataReader(behavior);
		}

		public override async Task<int> ExecuteNonQueryAsync(
			CancellationToken cancellationToken)
		{
			if (connection.Gate is { } gate) await gate.Task;
			return ExecuteNonQuery();
		}

		// Sets every output (and the return value, under "") from the values
		// the connection was given, by name.
		void Run()
		{
			connection.Executed++;
			foreach (DbParameter p in All)
			{
				if (p.Direction == ParameterDirection.Input) continue;

				string key = p.Direction == ParameterDirection.ReturnValue
					? ""
					: p.ParameterName;
				foreach ((string name, object? value) in connection.Outputs)
				{
					if (name == key) p.Value = value;
				}
			}
		}
	}

	sealed class CaptureParameter : DbParameter
	{
		public override DbType DbType { get; set; }

		public override ParameterDirection Direction { get; set; }
			= ParameterDirection.Input;

		public override bool IsNullable { get; set; }
		[AllowNull]
		public override string ParameterName { get; set; } = "";
		public override int Size { get; set; }
		public override byte Precision { get; set; }
		public override byte Scale { get; set; }
		[AllowNull]
		public override string SourceColumn { get; set; } = "";
		public override bool SourceColumnNullMapping { get; set; }
		public override object? Value { get; set; }
		public override void ResetDbType() { }
	}

	static void Contains(Exception ex, params string[] phrases)
	{
		foreach (string phrase in phrases) Assert.Contains(phrase, ex.Message);
	}

	// ---- the command -----------------------------------------------------

	[Fact]
	public static async Task OnACommand_TheNextTerminalFillsIt()
	{
		var c = new CaptureConnection(("total", 42));

		int rows = await c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1, rows);
		Assert.Equal(42, await total);
		DbParameter p = c.Last!.Named("total");
		Assert.Equal(ParameterDirection.Output, p.Direction);
		Assert.Equal(DbType.Int32, p.DbType);
	}

	[Fact]
	public static async Task AModel_AndTheReturnCode_OnOneCommand()
	{
		var c = new CaptureConnection(("Total", 7), ("Pages", 2), ("", 3));

		await c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<PageInfo> page)
			.CaptureReturn(out DbCapture<int> code)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(new PageInfo(7, 2), await page);
		Assert.Equal(3, await code);
	}

	[Fact]
	public static async Task NamedCaptures_AndADecimal_OnOneCommand()
	{
		var c = new CaptureConnection(("count", 7L), ("amount", 12.5m));

		await c
			.StoredProcedure("p")
			.CaptureOutput<int>("count", out DbCapture<int> count)
			.CaptureOutputDecimal("amount", 10, 2, out DbCapture<decimal?> amount)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(7, await count);
		Assert.Equal(12.5m, await amount);
		DbParameter p = c.Last!.Named("amount");
		Assert.Equal((10, 2), (p.Precision, p.Scale));
	}

	[Fact]
	public static async Task AModelWithADecimalColumn_ReadsIt()
	{
		var c = new CaptureConnection(("Total", 3.25m));

		await c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<Money> money)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(3.25m, (await money).Total);
		DbParameter p = c.Last!.Named("Total");
		Assert.Equal((10, 2), (p.Precision, p.Scale));
	}

	[Fact]
	public static async Task TheShapedForm_LetsTDecideNull()
	{
		var c = new CaptureConnection(("a", DBNull.Value), ("b", DBNull.Value));

		await c
			.StoredProcedure("p")
			.CaptureOutput<decimal?>("a", 19, 4, out DbCapture<decimal?> a)
			.CaptureOutput<decimal>("b", 19, 4, out DbCapture<decimal> b)
			.ExecuteNonQueryAsync(Token);

		Assert.Null(await a);

		// A conversion failure is the capture's, never the terminal's.
		await Assert.ThrowsAsync<ValueMappingException>(async () => await b);
	}

	[Fact]
	public static async Task AddParam_AfterACapture_KeepsIt()
	{
		var c = new CaptureConnection(("total", 5));

		await c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.AddParam("other", 1)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(5, await total);
		Assert.Equal(2, c.Last!.All.Count);
	}

	[Fact]
	public static async Task ACommandWithACapture_RunsOnce()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);

		await command.ExecuteNonQueryAsync(Token);
		Assert.Equal(5, await total);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteNonQueryAsync(Token));
		Contains(ex,
			"already used by an earlier run of this command",
			"with a new capture");
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static void ASynchronousTerminal_Throws_AndArmsNothing()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);

		var ex = Assert.Throws<InvalidOperationException>(
			() => command.ExecuteNonQuery());
		Contains(ex,
			"captures only work with async terminals",
			"ExecuteNonQueryAsync instead of ExecuteNonQuery");
		Assert.Equal(0, c.Executed);

		// Not armed: awaiting it would wait forever, so it throws.
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => { _ = total.AsTask(); }),
			"has not started");
	}

	[Fact]
	public static async Task ExecuteAsyncWithAFunction_IsRefused_AndFaultsIt()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteAsync(
				static _ => ValueTask.CompletedTask));
		Contains(ex, "cannot be filled by ExecuteAsync(command => ...)");
		Assert.Same(
			ex,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total));
	}

	[Fact]
	public static async Task ExecuteOutputAsync_BesideACapture_IsRefused()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteOutputAsync<int>("other", Token));
		Contains(ex,
			"reads its output parameters twice",
			"ExecuteOutputAsync(\"other\")");
		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await total);
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_BesideCaptureReturn_IsRefused()
	{
		var c = new CaptureConnection(("", 1));
		var command = c
			.StoredProcedure("p")
			.CaptureReturn(out DbCapture<int> code);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteReturnAsync(Token));
		Contains(ex, "reads its return code twice");
		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await code);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_BesideANamedCapture_Runs()
	{
		var c = new CaptureConnection(("", 4), ("total", 5));

		int code = await c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.ExecuteReturnAsync<int>(Token);

		Assert.Equal(4, code);
		Assert.Equal(5, await total);
	}

	// ---- one owner per output --------------------------------------------

	[Fact]
	public static void EachOutput_HasOneOwner_CheckedAtTheCall()
	{
		var c = new CaptureConnection();

		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureOutput(out DbCapture<PageInfo> _)
				.CaptureOutput(out DbCapture<PageInfo> _)),
			"reads its output parameters twice",
			"one model capture, or named captures only");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureOutput<int>("total", out DbCapture<int> _)
				.CaptureOutput(out DbCapture<PageInfo> _)),
			"reads its output parameters twice");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureOutput<int>("@Total", out DbCapture<int> _)
				.CaptureOutput<long>("total", out DbCapture<long> _)),
			"reads output parameter @Total twice",
			"Capture each parameter once");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureReturn(out DbCapture<int> _)
				.CaptureOutput(out DbCapture<Touched> _)),
			"reads its return code twice",
			"the ReturnValue member of Touched");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureReturn(out DbCapture<int> _)
				.CaptureReturn(out DbCapture<long> _)),
			"reads its return code twice");
	}

	[Fact]
	public static void TheReturnCode_NeedsAStoredProcedure_AndAnInteger()
	{
		var c = new CaptureConnection();

		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.Command("select 1")
				.CaptureReturn(out DbCapture<int> _)),
			"CaptureReturn<Int32> needs a stored procedure",
			"StoredProcedure(…)");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.Command("select 1")
				.CaptureOutput(out DbCapture<Touched> _)),
			"the ReturnValue member of Touched, which needs a stored procedure");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureReturn(out DbCapture<PageInfo> _)),
			"CaptureReturn<PageInfo> cannot hold it");
	}

	[Fact]
	public static void TheArguments_AreCheckedAtTheCall()
	{
		var c = new CaptureConnection();

		Assert.Throws<ArgumentNullException>(() => c
			.StoredProcedure("p")
			.CaptureOutput<int>(null!, out DbCapture<int> _));
		Assert.Throws<ArgumentException>(() => c
			.StoredProcedure("p")
			.CaptureOutput<int>("@", out DbCapture<int> _));
		Assert.Throws<ArgumentOutOfRangeException>(() => c
			.StoredProcedure("p")
			.CaptureOutputDecimal("a", 0, 0, out DbCapture<decimal?> _));
		Assert.Throws<InvalidOperationException>(() => c
			.StoredProcedure("p")
			.CaptureOutput<int>("a", 10, 2, out DbCapture<int> _));
		Assert.Throws<InvalidOperationException>(() => c
			.StoredProcedure("p")
			.CaptureOutput<decimal>("a", out DbCapture<decimal> _));
		Assert.Throws<InvalidOperationException>(() => c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> _));
	}

	// ---- the mapped query ------------------------------------------------

	[Fact]
	public static async Task OnAQuery_TheTerminalFillsIt_BeforeItsTaskCompletes()
	{
		var c = new CaptureConnection(("total", 9));

		List<Row> rows = await c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.ToListAsync(Token);

		Assert.Equal(3, rows.Count);
		Assert.True(total.GetAwaiter().IsCompleted);
		Assert.Equal(9, await total);
	}

	[Fact]
	public static async Task TheSkipAndTakeViews_CarryIt()
	{
		var c = new CaptureConnection(("total", 9), ("", 1));

		List<Row> skipped = await c
			.StoredProcedure("p")
			.Map<Row>()
			.Skip(1)
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.CaptureReturn(out DbCapture<int> code)
			.ToListAsync(Token);
		List<Row> taken = await c
			.StoredProcedure("p")
			.Map<Row>()
			.Take(1)
			.CaptureOutput(out DbCapture<PageInfo> page)
			.ToListAsync(Token);

		Assert.Equal(2, skipped.Count);
		Assert.Equal(9, await total);
		Assert.Equal(1, await code);
		Assert.Single(taken);

		// Never set by the provider: not delivered, for the whole set.
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await page),
			"were never delivered");
	}

	[Fact]
	public static async Task Map_SharesTheCommandsCapture_TheFirstRunTakesIt()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);
		MappedQuery<Row> query = command.Map<Row>();

		Assert.Equal(3, (await query.ToListAsync(Token)).Count);
		Assert.Equal(9, await total);

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await command.ExecuteNonQueryAsync(Token)),
			"already used by an earlier run of this command");
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task AQueryWithACapture_RunsOnce()
	{
		var c = new CaptureConnection(("total", 9));
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> _);

		await query.ToListAsync(Token);
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await query.ToArrayAsync(Token)),
			"already used by an earlier run of this query",
			"build the query again, with a new capture");
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task EveryBuilder_CarriesIt_AndItIsPartOfTheEquality()
	{
		var c = new CaptureConnection(("total", 9));
		MappedQuery<Row> plain = c.StoredProcedure("p").Map<Row>();
		MappedQuery<Row> captured = plain
			.CaptureOutput<int>("total", out DbCapture<int> total);
		MappedQuery<Row> copy = captured;

		Assert.NotEqual(plain, captured);
		Assert.Equal(captured, copy);
		Assert.Equal(captured.GetHashCode(), copy.GetHashCode());

		List<Row> rows = await captured
			.SingleResult()
			.AsyncReads()
			.SequentialAccess()
			.Skip(1)
			.ToListAsync(Token);

		Assert.Equal(2, rows.Count);
		Assert.Equal(9, await total);
	}

	[Fact]
	public static async Task ASynchronousTerminal_OnAQuery_Throws_AndArmsNothing()
	{
		var c = new CaptureConnection(("total", 9));
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		Contains(
			Assert.Throws<InvalidOperationException>(() => query.ToList()),
			"This query has CaptureOutput<Int32>(\"total\")",
			"ToListAsync instead of ToList");
		Assert.Throws<InvalidOperationException>(() => { _ = total.AsTask(); });

		// Still unused: the async terminal runs it.
		Assert.Equal(3, (await query.ToListAsync(Token)).Count);
		Assert.Equal(9, await total);
	}

	[Fact]
	public static async Task CancelOnEarlyStop_IsRefused_AndFaultsIt()
	{
		var c = new CaptureConnection(("total", 9));
		var query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.CancelOnEarlyStop();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await query.ToListAsync(Token));
		Contains(ex,
			"cannot be used with CancelOnEarlyStop()",
			"Remove CancelOnEarlyStop(), or remove the capture");
		Assert.Same(
			ex,
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total));
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static void AQuery_ThatIsNotFromAnExpressiveCommand_RefusesIt()
	{
		var c = new CaptureConnection();
		FakeExecuteReader source = new(["Id"], [1]);

		Contains(
			Assert.Throws<NotSupportedException>(() => DbQuery
				.Text("select")
				.Using(c)
				.Map<Row>()
				.CaptureOutput<int>("total", out DbCapture<int> _)),
			"a query from a DbQuery definition gets captures in a later");
		Contains(
			Assert.Throws<NotSupportedException>(() => source
				.Map<Row>()
				.CaptureOutput<int>("total", out DbCapture<int> _)),
			"this query reads from FakeExecuteReader, which cannot");
	}

	// ---- awaiting --------------------------------------------------------

	[Fact]
	public static async Task ItIsArmedAtTheCall_SoItCanBeAwaitedBeforeTheTerminal()
	{
		var c = new CaptureConnection(("total", 9))
		{
			Gate = new(TaskCreationOptions.RunContinuationsAsynchronously),
		};
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		ValueTask<List<Row>> pending = query.ToListAsync(Token);
		Task<int> task = total.AsTask();
		Assert.False(task.IsCompleted);
		Assert.Same(task, total.AsTask());

		// Pending: GetResult throws instead of blocking.
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => total.GetAwaiter().GetResult()),
			"is not complete yet");

		c.Gate.SetResult();
		Assert.Equal(9, await total);
		Assert.Equal(3, (await pending).Count);
	}

	[Fact]
	public static void BeforeTheTerminal_EveryMemberThrows()
	{
		var c = new CaptureConnection();
		_ = c.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total);

		Contains(
			Assert.Throws<InvalidOperationException>(() => total.GetAwaiter()),
			"CaptureOutput<Int32>(\"total\") has not started",
			"Call the query's terminal first");
		Assert.Throws<InvalidOperationException>(
			() => total.ConfigureAwait(false));
		Assert.Throws<InvalidOperationException>(() => { _ = total.AsTask(); });
	}

	[Fact]
	public static void ADefaultValue_EveryMemberThrows()
	{
		DbCapture<int> none = default;

		Contains(
			Assert.Throws<InvalidOperationException>(() => none.GetAwaiter()),
			"This DbCapture<Int32> was never assigned");
		Assert.Throws<InvalidOperationException>(
			() => none.ConfigureAwait(false));
		Assert.Throws<InvalidOperationException>(() => { _ = none.AsTask(); });
	}

	[Fact]
	public static async Task ACanceledToken_CancelsIt()
	{
		var c = new CaptureConnection(("total", 9));
		using var canceled = new CancellationTokenSource();
		canceled.Cancel();
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await query.ToListAsync(canceled.Token));
		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await total);
		Assert.True(total.AsTask().IsCanceled);
	}

	[Fact]
	public static async Task ConfigureAwait_ReadsIt()
	{
		var c = new CaptureConnection(("total", 9));

		await c
			.StoredProcedure("p")
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(9, await total.ConfigureAwait(false));
	}

	[Fact]
	public static async Task TwoRacingTerminals_OneRuns_TheOtherThrows()
	{
		for (int round = 0; round < 20; round++)
		{
			var c = new CaptureConnection(("total", 9));
			MappedQuery<Row> query = c
				.StoredProcedure("p")
				.Map<Row>()
				.CaptureOutput<int>("total", out DbCapture<int> total);
			using var barrier = new Barrier(2);

			Task<int> Run()
				=> Task.Run(async () =>
				{
					barrier.SignalAndWait(Token);
					try
					{
						return (await query.ToListAsync(Token)).Count;
					}
					catch (InvalidOperationException ex)
						when (ex.Message.Contains(
							"already used",
							StringComparison.Ordinal))
					{
						return -1;
					}
				}, Token);

			int[] results = await Task.WhenAll(Run(), Run());

			Assert.Equal(new[] { -1, 3 }, results.Order());
			Assert.Equal(1, c.Executed);
			Assert.Equal(9, await total);
		}
	}

	[Fact]
	public static async Task ACaptureFaultedWithTheTerminal_IsNotReportedUnobserved()
	{
		// The terminal throws the same exception, so a capture that is never
		// awaited is not reported again when it is collected.
		const string marker = "cannot be used with CancelOnEarlyStop()";
		int unobserved = 0;
		void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
		{
			if (e.Exception.ToString().Contains(
				marker,
				StringComparison.Ordinal))
			{
				Interlocked.Increment(ref unobserved);
			}
		}

		TaskScheduler.UnobservedTaskException += OnUnobserved;
		try
		{
			await FaultWithoutAwaiting();
			GC.Collect();
			GC.WaitForPendingFinalizers();
			GC.Collect();
		}
		finally
		{
			TaskScheduler.UnobservedTaskException -= OnUnobserved;
		}

		Assert.Equal(0, unobserved);

		static async Task FaultWithoutAwaiting()
		{
			var c = new CaptureConnection();
			var query = c
				.StoredProcedure("p")
				.Map<Row>()
				.CaptureOutput<int>("total", out DbCapture<int> total)
				.CancelOnEarlyStop();
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await query.ToListAsync(Token));
			Assert.True(total.AsTask().IsFaulted);
		}
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	public static async Task EveryStream_DeliversOnABreak(string kind)
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 5000 };
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);
		var forever = Timeout.InfiniteTimeSpan;

		int seen = kind switch
		{
			"Stream" => await TwoRows(query.Stream(forever, Token)),
			"StreamBuffered" => await TwoRows(
				query.StreamBuffered(forever, 4, Token)),
			"ToPooledStream" => await TwoRows(query.ToPooledStream(Token)),
			_ => await TwoRows(query.ToPooledBufferStream(Token)),
		};

		Assert.Equal(2, seen);
		Assert.Equal(9, await total);
		Assert.Equal(1, c.Executed);

		static async Task<int> TwoRows<TItem>(IAsyncEnumerable<TItem> rows)
		{
			int count = 0;
			await foreach (TItem _ in rows)
			{
				if (++count == 2) break;
			}

			return count;
		}
	}

	[Fact]
	public static async Task APooledBuffer_ClaimsAtTheCall_AndDelivers()
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 100 };
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		using (PooledBuffer<Row> buffer = query.ToPooledBuffer(Token))
		{
			Assert.Equal(100, (await buffer.Items).Count);
		}

		Assert.Equal(9, await total);
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => query.ToPooledBuffer(Token)),
			"already used by an earlier run of this query");
	}

	[Fact]
	public static async Task CancelingTheEnumeration_CancelsIt()
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 5000 };
		using var stop = new CancellationTokenSource();
		IAsyncEnumerable<Row> rows = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.Stream(Timeout.InfiniteTimeSpan, Token);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			await foreach (Row row in rows.WithCancellation(stop.Token))
			{
				if (row.Id == 2) await stop.CancelAsync();
			}
		});

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await total);
	}

	// ---- streams ---------------------------------------------------------

	[Fact]
	public static async Task AStream_FillsItWhenTheLoopEnds_EvenOnABreak()
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 50 };
		IAsyncEnumerable<Row> rows = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.Stream(Timeout.InfiniteTimeSpan, Token);

		Task<int>? handed = null;
		await foreach (Row row in rows)
		{
			// Awaiting it inside its own loop would wait forever.
			Contains(
				Assert.Throws<InvalidOperationException>(
					() => total.GetAwaiter()),
				"Await it after the loop");
			handed = total.AsTask();
			if (row.Id == 2) break;
		}

		Assert.Equal(9, await total);
		Assert.Equal(9, await handed!);
	}

	[Fact]
	public static async Task AStreamDisposedBeforeItsFirstRow_NeverRan()
	{
		var c = new CaptureConnection(("total", 9));
		IAsyncEnumerable<Row> rows = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.Stream(Timeout.InfiniteTimeSpan, Token);

		await rows.GetAsyncEnumerator(Token).DisposeAsync();

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total),
			"the query never ran");
		Assert.Equal(0, c.Executed);
	}
}
