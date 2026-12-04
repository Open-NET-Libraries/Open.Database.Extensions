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
			.CaptureOutput(out DbCapture<int> total, "total")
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
			.CaptureOutput(out DbCapture<int> count, "count")
			.CaptureOutputDecimal(out DbCapture<decimal?> amount, 10, 2, "amount")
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
			.CaptureOutputDecimal(out DbCapture<decimal?> a, 19, 4, "a")
			.CaptureOutput(out DbCapture<decimal> b, 19, 4, "b")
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
			.CaptureOutput(out DbCapture<int> total, "total")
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
			.CaptureOutput(out DbCapture<int> total, "total");

		await command.ExecuteNonQueryAsync(Token);
		Assert.Equal(5, await total);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteNonQueryAsync(Token));
		Contains(ex,
			"already used by an earlier run of this command",
			"with a new capture");
		Assert.Equal(1, c.Executed);
	}

	// AnyAsync and CountAsync on a command run it as a query over it: they
	// fill the command's capture, and a second run gets the command's message.
	[Fact]
	public static async Task AnyAsyncAndCountAsync_OnACommand_FillIt()
	{
		var c = new CaptureConnection(("total", 5));
		var any = c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> first, "total");
		var count = c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> second, "total");

		Assert.True(await any.AnyAsync(Token));
		Assert.Equal(3, await count.CountAsync(Token));
		Assert.Equal(5, await first);
		Assert.Equal(5, await second);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await any.CountAsync(Token));
		Contains(ex,
			"already used by an earlier run of this command",
			"Build the command again, with a new capture");
		Assert.True(first.AsTask().IsCompletedSuccessfully);
		Assert.Equal(2, c.Executed);
	}

	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static void ASynchronousTerminal_Throws_AndArmsNothing()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> total, "total");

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
			.CaptureOutput(out DbCapture<int> total, "total");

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
			.CaptureOutput(out DbCapture<int> total, "total");

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteOutputAsync<int>("other", Token));
		Contains(ex,
			"reads its output parameters twice",
			"ExecuteOutputAsync(\"other\")");
		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await total);

		var model = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await c
				.StoredProcedure("p")
				.CaptureOutput(out DbCapture<int> _, "total")
				.ExecuteOutputAsync<PageInfo>(Token));
		Contains(model,
			"reads its output parameters twice",
			"ExecuteOutputAsync<PageInfo>()");
		Assert.Equal(0, c.Executed);
	}

	// Its argument and shape guards throw at the call, before the refusal:
	// nothing is armed, and the capture says it has not started.
	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task ExecuteOutputAsync_WithABadArgument_ArmsNothing()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<PageInfo> page);

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await command.ExecuteOutputAsync<int>(
					"x",
					0,
					0,
					Token)),
			"Only a decimal output takes a precision and scale");
		Contains(
			await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
				async () => await command.ExecuteOutputAsync<decimal>(
					"x",
					0,
					0,
					Token)),
			"must be from 1 to 38");

		Contains(
			Assert.Throws<InvalidOperationException>(
				() => { _ = page.AsTask(); }),
			"has not started");
		Assert.Equal(0, c.Executed);
	}

	// A guard inside an async method faults the task and arms nothing: the
	// capture says it has not started, and never waits.
	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task ExecuteScalarAsync_WithANullTransform_ArmsNothing()
	{
		var c = new CaptureConnection(("total", 5));
		var command = c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> total, "total");

		await Assert.ThrowsAsync<ArgumentNullException>(
			async () => await command.ExecuteScalarAsync(
				(Func<object?, int>)null!,
				Token));
		await Assert.ThrowsAsync<ArgumentNullException>(
			async () => await command.ExecuteScalarAsync(
				(Func<object?, ValueTask<int>>)null!,
				Token));

		Contains(
			Assert.Throws<InvalidOperationException>(
				() => { _ = total.AsTask(); }),
			"has not started");
		Assert.Equal(0, c.Executed);

		// Still unused: a terminal runs it.
		await command.ExecuteNonQueryAsync(Token);
		Assert.Equal(5, await total);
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
			.CaptureOutput(out DbCapture<int> total, "total")
			.ExecuteReturnAsync<int>(Token);

		Assert.Equal(4, code);
		Assert.Equal(5, await total);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_BesideAModelCapture_ReadsEachValueOnce()
	{
		var c = new CaptureConnection(("Total", 7), ("Pages", 2), ("", 3));

		int code = await c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<PageInfo> page)
			.ExecuteReturnAsync<int>(Token);

		Assert.Equal(3, code);
		Assert.Equal(new PageInfo(7, 2), await page);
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
				.CaptureOutput(out DbCapture<int> _, "total")
				.CaptureOutput(out DbCapture<PageInfo> _)),
			"reads its output parameters twice");
		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureOutput(out DbCapture<int> _, "@Total")
				.CaptureOutput(out DbCapture<long> _, "total")),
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
	public static void TheReturnCode_NeedsAnInteger()
	{
		var c = new CaptureConnection();

		Contains(
			Assert.Throws<InvalidOperationException>(() => c
				.StoredProcedure("p")
				.CaptureReturn(out DbCapture<PageInfo> _)),
			"CaptureReturn<PageInfo> cannot hold it",
			"Use CaptureReturn<int>");
	}

	[Fact]
	public static void TheArguments_AreCheckedAtTheCall()
	{
		var c = new CaptureConnection();

		Assert.Throws<ArgumentException>(() => c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> _, null));
		Assert.Throws<ArgumentException>(() => c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> _, "@"));
		Assert.Throws<ArgumentOutOfRangeException>(() => c
			.StoredProcedure("p")
			.CaptureOutputDecimal(out DbCapture<decimal?> _, 0, 0, "a"));
		Assert.Throws<InvalidOperationException>(() => c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<decimal> _, "a"));

		// decimal? too: a decimal needs its precision and scale.
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => c.StoredProcedure("p")
					.CaptureOutput(out DbCapture<decimal?> _, "a")),
			"A decimal output needs its precision and scale",
			"CaptureOutputDecimal(out DbCapture<decimal?> x, 19, 4, \"a\")");
	}

	// ---- the mapped query ------------------------------------------------

	[Fact]
	public static async Task OnAQuery_TheTerminalFillsIt_BeforeItsTaskCompletes()
	{
		var c = new CaptureConnection(("total", 9));

		List<Row> rows = await c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> total, "total")
			.ToListAsync(Token);

		Assert.Equal(3, rows.Count);
		Assert.True(total.GetAwaiter().IsCompleted);
		Assert.Equal(9, await total);
	}

	// "No rows" is thrown after a complete run: the capture holds its value.
	[Fact]
	public static async Task FirstAsyncAndSingleAsync_WithNoRows_StillFillIt()
	{
		var c = new CaptureConnection(("total", 9)) { Rows = 0 };
		MappedQuery<Row> first = c.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> firstTotal, "total");
		MappedQuery<Row> single = c.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> singleTotal, "total");

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await first.FirstAsync(Token)),
			"the query returned no rows");
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await single.SingleAsync(Token)),
			"the query returned no rows");

		Assert.Equal(9, await firstTotal);
		Assert.Equal(9, await singleTotal);
	}

	[Fact]
	public static async Task TheSkipAndTakeViews_CarryIt()
	{
		var c = new CaptureConnection(("total", 9), ("", 1));

		List<Row> skipped = await c
			.StoredProcedure("p")
			.Map<Row>()
			.Skip(1)
			.CaptureOutput(out DbCapture<int> total, "total")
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
	public static async Task ACapture_SurvivesWithOptions_OnTheQueryAndTheSkipView()
	{
		var c = new CaptureConnection(("total", 9));

		List<Row> rows = await c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> total, "total")
			.WithOptions(QueryOptions.SingleResult)
			.ToListAsync(Token);
		List<Row> skipped = await c
			.StoredProcedure("p")
			.Map<Row>()
			.Skip(1)
			.CaptureOutput(out DbCapture<int> skipTotal, "total")
			.WithOptions(QueryOptions.SingleResult)
			.ToListAsync(Token);

		Assert.Equal(3, rows.Count);
		Assert.Equal(9, await total);
		Assert.Equal(2, skipped.Count);
		Assert.Equal(9, await skipTotal);
	}

	[Fact]
	public static async Task Map_SharesTheCommandsCapture_TheFirstRunTakesIt()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c
			.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> total, "total");
		MappedQuery<Row> query = command.Map<Row>();

		Assert.Equal(3, (await query.ToListAsync(Token)).Count);
		Assert.Equal(9, await total);

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await command.ExecuteNonQueryAsync(Token)),
			"already used by an earlier run of this command");
		Assert.Equal(1, c.Executed);
	}

	// The query reads its command's captures when it runs, not when Map made
	// it: a capture added to the command afterwards is filled too.
	[Fact]
	public static async Task ACaptureAddedToTheCommandAfterMap_IsFilled()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c.StoredProcedure("p");
		MappedQuery<Row> query = command.Map<Row>();

		_ = command.CaptureOutput(out DbCapture<int> total, "total");

		Assert.Equal(3, (await query.ToListAsync(Token)).Count);
		Assert.Equal(9, await total);
	}

	[Fact]
	public static async Task AQueryWithACapture_RunsOnce()
	{
		var c = new CaptureConnection(("total", 9));
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> _, "total");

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
			.CaptureOutput(out DbCapture<int> total, "total");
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
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task ASynchronousTerminal_OnAQuery_Throws_AndArmsNothing()
	{
		var c = new CaptureConnection(("total", 9));
		MappedQuery<Row> query = c
			.StoredProcedure("p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> total, "total");

		Contains(
			Assert.Throws<InvalidOperationException>(() => query.ToList()),
			"This query has CaptureOutput(out DbCapture<Int32> total)",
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
			.CaptureOutput(out DbCapture<int> total, "total")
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
		FakeExecuteReader source = new(["Id"], [1]);

		Contains(
			Assert.Throws<NotSupportedException>(() => source
				.Map<Row>()
				.CaptureOutput(out DbCapture<int> _, "total")),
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
			.CaptureOutput(out DbCapture<int> total, "total");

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
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static void BeforeTheTerminal_EveryMemberThrows()
	{
		var c = new CaptureConnection();
		_ = c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> total, "total");

		Contains(
			Assert.Throws<InvalidOperationException>(() => total.GetAwaiter()),
			"CaptureOutput(out DbCapture<Int32> total) has not started",
			"Call the query's terminal first");
		Assert.Throws<InvalidOperationException>(
			() => total.ConfigureAwait(false));
		Assert.Throws<InvalidOperationException>(() => { _ = total.AsTask(); });
	}

	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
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
			.CaptureOutput(out DbCapture<int> total, "total");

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
			.CaptureOutput(out DbCapture<int> total, "total")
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
				.CaptureOutput(out DbCapture<int> total, "total");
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

		// The positive control: a fault only the capture carries (a
		// conversion) is reported, so the harness does see unobserved faults.
		const string control = "unobserved_control";
		int unobserved = 0;
		int controls = 0;
		void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
		{
			string text = e.Exception.ToString();
			if (text.Contains(marker, StringComparison.Ordinal))
			{
				Interlocked.Increment(ref unobserved);
			}

			if (text.Contains(control, StringComparison.Ordinal))
			{
				Interlocked.Increment(ref controls);
			}
		}

		TaskScheduler.UnobservedTaskException += OnUnobserved;
		try
		{
			await FaultWithoutAwaiting();
			await FaultOnlyTheCapture(control);
			for (int i = 0; i < 10 && Volatile.Read(ref controls) == 0; i++)
			{
				Collect();
			}

			// The control was finalized; two more rounds so the earlier
			// task, if it were reported, would be too.
			Collect();
			Collect();
		}
		finally
		{
			TaskScheduler.UnobservedTaskException -= OnUnobserved;
		}

		Assert.NotEqual(0, controls);
		Assert.Equal(0, unobserved);

		static void Collect()
		{
			GC.Collect();
			GC.WaitForPendingFinalizers();
		}

		static async Task FaultWithoutAwaiting()
		{
			var c = new CaptureConnection();
			var query = c
				.StoredProcedure("p")
				.Map<Row>()
				.CaptureOutput(out DbCapture<int> total, "total")
				.CancelOnEarlyStop();
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await query.ToListAsync(Token));
			Assert.True(total.AsTask().IsFaulted);
		}

		static async Task FaultOnlyTheCapture(string name)
		{
			var c = new CaptureConnection((name, DBNull.Value));
			var command = c.StoredProcedure("p")
				.CaptureOutput(out DbCapture<decimal> v, 19, 4, name);
			await command.ExecuteNonQueryAsync(Token);
			Assert.True(v.AsTask().IsFaulted);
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
			.CaptureOutput(out DbCapture<int> total, "total");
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
			.CaptureOutput(out DbCapture<int> total, "total");

		await using (var buffer = query.ToPooledBuffer(Token))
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
			.CaptureOutput(out DbCapture<int> total, "total")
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
			.CaptureOutput(out DbCapture<int> total, "total")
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
			.CaptureOutput(out DbCapture<int> total, "total")
			.Stream(Timeout.InfiniteTimeSpan, Token);

		await rows.GetAsyncEnumerator(Token).DisposeAsync();

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await total),
			"the query never ran");
		Assert.Equal(0, c.Executed);
	}

	// ---- a capture added to the command after the query was made ----------

	[Theory]
	[InlineData(false, false)]
	[InlineData(false, true)]
	[InlineData(true, false)]
	[InlineData(true, true)]
	public static async Task ACommandCapture_AddedAfterMap_IsFilledToo(
		bool commandFirst,
		bool stream)
	{
		var c = new CaptureConnection(("total", 9), ("count", 4));
		var command = c.StoredProcedure("p");
		DbCapture<int> total;
		DbCapture<int> count;
		MappedQuery<Row> query;
		if (commandFirst)
		{
			command.CaptureOutput(out count, "count");
			query = command.Map<Row>()
				.CaptureOutput(out total, "total");
		}
		else
		{
			query = command.Map<Row>()
				.CaptureOutput(out total, "total");
			command.CaptureOutput(out count, "count");
		}

		if (stream)
		{
			await foreach (Row _ in query.ToPooledStream(Token)) { }
		}
		else
		{
			await query.ToListAsync(Token);
		}

		Assert.Equal(9, await total);
		Assert.Equal(4, await count);
		Assert.Equal(1, c.Executed);

		// One run: a second is refused.
		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await query.ToListAsync(Token));
	}

	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task ALateCommandCapture_ThatConflicts_ThrowsAtTheTerminal()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c.StoredProcedure("p");
		MappedQuery<Row> query = command.Map<Row>()
			.CaptureOutput(out DbCapture<int> own, "total");
		command.CaptureOutput(out DbCapture<int> late, "total");

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await query.ToListAsync(Token)),
			"reads output parameter @total twice",
			"Capture each parameter once");
		Assert.Equal(0, c.Executed);

		// Nothing was armed: each capture says it has not started.
		foreach (DbCapture<int> capture in (DbCapture<int>[])[own, late])
		{
			Contains(
				Assert.Throws<InvalidOperationException>(
					() => { _ = capture.AsTask(); }),
				"has not started");
		}
	}

	[Fact]
	public static void ALateCommandCapture_ThatConflicts_ThrowsAtASyncTerminal()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c.StoredProcedure("p");
		MappedQuery<Row> query = command.Map<Row>()
			.CaptureOutput(out DbCapture<int> _, "total");
		command.CaptureOutput(out DbCapture<int> _, "total");

		Contains(
			Assert.Throws<InvalidOperationException>(() => query.ToList()),
			"reads output parameter @total twice");
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static void ALateCommandCapture_ThatConflicts_ThrowsAtAStreamCall()
	{
		var c = new CaptureConnection(("total", 9));
		var command = c.StoredProcedure("p");
		MappedQuery<Row> query = command.Map<Row>()
			.CaptureOutput(out DbCapture<int> _, "total");
		command.CaptureOutput(out DbCapture<int> _, "total");

		Contains(
			Assert.Throws<InvalidOperationException>(
				() => query.ToPooledStream(Token)),
			"reads output parameter @total twice",
			"Capture each parameter once");
		Assert.Equal(0, c.Executed);
	}

	// A stream or a buffer takes the command's captures when it is made: one
	// added to the command after that is not part of its run.
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ACommandCapture_AddedAfterTheStreamIsMade_IsNotFilled(
		bool buffer)
	{
		var c = new CaptureConnection(("total", 9), ("count", 4));
		var command = c.StoredProcedure("p");
		MappedQuery<Row> query = command.Map<Row>()
			.CaptureOutput(out DbCapture<int> total, "total");

		if (buffer)
		{
			await using var made = query.ToPooledBuffer(Token);
			command.CaptureOutput(out DbCapture<int> late, "count");
			_ = await made.Items;
			AssertNotFilled(c, late);
		}
		else
		{
			IAsyncEnumerable<Row> rows = query.ToPooledStream(Token);
			command.CaptureOutput(out DbCapture<int> late, "count");
			await foreach (Row _ in rows) { }

			AssertNotFilled(c, late);
		}

		Assert.Equal(9, await total);
	}

	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	static void AssertNotFilled(CaptureConnection c, DbCapture<int> late)
	{
		Assert.DoesNotContain(
			c.Last!.All,
			static p => p.ParameterName == "count");
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => { _ = late.AsTask(); }),
			"has not started");
	}

	// ---- the return code: the run decides, the command's type can change ----

	[Fact]
	public static async Task ACommandTypeSetAfterCaptureReturn_IsHonored()
	{
		var c = new CaptureConnection(("", 7));
		var command = c.Command("p")
			.CaptureReturn(out DbCapture<int> code);

		command.Type = CommandType.StoredProcedure;
		await command.ExecuteNonQueryAsync(Token);

		Assert.Equal(7, await code);
	}

	[Fact]
	public static async Task AReturnCode_OnATextCommand_IsRefusedAtTheRun()
	{
		var c = new CaptureConnection(("", 7));
		var command = c.Command("select 1")
			.CaptureReturn(out DbCapture<int> code);

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await command.ExecuteNonQueryAsync(Token)),
			"CaptureReturn<Int32> needs a stored procedure",
			"StoredProcedure(…)");
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await code),
			"needs a stored procedure");
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static async Task AModelWithAReturnValue_OnATextCommand_IsRefusedAtTheRun()
	{
		var c = new CaptureConnection(("Count", 1), ("", 7));
		MappedQuery<Row> query = c.Command("select 1")
			.Map<Row>()
			.CaptureOutput(out DbCapture<Touched> touched);

		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await query.ToListAsync(Token)),
			"the ReturnValue member of Touched, which needs a stored procedure");
		Contains(
			await Assert.ThrowsAsync<InvalidOperationException>(
				async () => await touched),
			"which needs a stored procedure");
		Assert.Equal(0, c.Executed);
	}

	// ---- ExecuteReturnAsync with a model ---------------------------------

	// Takes the value task as an argument: the call under test must throw
	// before one exists, so nothing is awaited.
	static void Discard<T>(ValueTask<T> _) { }

	[Fact]
	public static void ExecuteReturnAsync_OfAModel_ThrowsAtTheCall()
	{
		var c = new CaptureConnection(("", 1));
		var command = c.StoredProcedure("p");

		// Not in a task: it throws before one exists.
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => Discard(command.ExecuteReturnAsync<Touched>(Token))),
			"cannot hold it");
		Assert.Equal(0, c.Executed);
	}
}
