using Microsoft.Data.SqlClient;
using System.ComponentModel.DataAnnotations.Schema;
using System.Threading.Tasks.Dataflow;

#nullable enable

namespace Open.Database.Extensions.Tests;

// Captures on the calls of a stored definition (X.Using(factory)...), against
// SQL Server: a query's rows, a write, a scalar, and the single use that a
// capture brings. Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class CaptureDefinitionLocalDbTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	public sealed record Row(int Id);

	public sealed record Page(int Total, int Pages);

	public sealed record TotalOnly(int Total);

	public sealed record WithCode(int Total, int ReturnValue);

	const string ManyRows
		= "select top (50000) row_number() over (order by (select null)) as Id"
		+ " from sys.all_objects a cross join sys.all_objects b;";

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(
			parameters,
			"set nocount on; " + body,
			"ode_cd");

	static async Task<SqlConnection> OpenAsync()
	{
		SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		return connection;
	}

	static MappedDbQuery<Row> Rows(LocalDbFixture.Scratch procedure)
		=> DbQuery.Procedure("dbo." + procedure.Name).Map<Row>();

	static LocalDbFixture.Scratch PageProcedure()
		=> Procedure(
			"@page int = 1, @total int = null output, @pages int = null output",
			"select n as Id from (values (1), (2), (3)) v(n);"
			+ " set @total = 30 + @page; set @pages = 3; return 7;");

	[Fact]
	public static async Task ARowsQueryFromADefinition_FillsAModelCapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();

		List<Row> rows = await Rows(procedure)
			.Using(connection)
			.AddParam("page", 2)
			.CaptureOutput(out DbCapture<Page> page)
			.ToListAsync(Token);

		Assert.Equal([1, 2, 3], rows.Select(static r => r.Id));
		Assert.Equal(new Page(32, 3), await page);
	}

	[Fact]
	public static async Task ACaptureBeforeOrAfterAddParam_IsTheSameCall()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();
		MappedDbQuery<Row> definition = Rows(procedure);

		MappedQuery<Row> before = definition
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> first)
			.AddParam("page", 2);
		MappedQuery<Row> after = definition
			.Using(connection)
			.AddParam("page", 2)
			.CaptureOutput(out DbCapture<Page> second);

		await before.ToListAsync(Token);
		await after.ToListAsync(Token);

		Assert.Equal(new Page(32, 3), await first);
		Assert.Equal(new Page(32, 3), await second);
	}

	[Fact]
	public static async Task AKeptQueryWithACapture_RunsOnce()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();
		MappedQuery<Row> kept = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page);

		await kept.ToListAsync(Token);
		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await kept.ToListAsync(Token));

		Assert.Contains("already used by an earlier run of this query", ex.Message);
		Assert.Equal(new Page(31, 3), await page);
	}

	[Fact]
	public static async Task AStreamFromADefinition_FillsTheCaptureAfterTheLoop_EvenOnBreak()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			ManyRows + " set @total = 50000;");
		await using SqlConnection connection = await OpenAsync();

		var seen = 0;
		IAsyncEnumerable<Row> stream = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<TotalOnly> total)
			.ToPooledStream(Token);
		await foreach (Row row in stream)
		{
			seen++;
			break;
		}

		Assert.Equal(1, seen);
		// Closing the reader read the rest of the response.
		Assert.Equal(new TotalOnly(50000), await total);
	}

	[Fact]
	public static async Task AStreamFromADefinition_ReadToTheEnd_FillsTheCapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();

		MappedQuery<Row> query = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page);
		var ids = new List<int>();
		await foreach (Row row in query.ToPooledStream(Token))
		{
			ids.Add(row.Id);
		}

		Assert.Equal([1, 2, 3], ids);
		Assert.Equal(new Page(31, 3), await page);
	}

	[Fact]
	public static async Task APooledBuffer_FromADefinition_FillsTheCapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();

		using PooledBuffer<Row> buffer = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page)
			.ToPooledBuffer(Token);

		Assert.Equal(3, (await buffer.Items).Count);
		Assert.Equal(new Page(31, 3), await page);
	}

	[Fact]
	public static async Task ASynchronousTerminal_WithACapture_IsRefusedAndClaimsNothing()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();
		MappedQuery<Row> query = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page);

		var ex = Assert.Throws<InvalidOperationException>(() => query.ToList());

		Assert.Contains("captures only work with async terminals", ex.Message);
		// Nothing was claimed: the async terminal still runs it.
		await query.ToListAsync(Token);
		Assert.Equal(new Page(31, 3), await page);
	}

	[Fact]
	public static async Task CancelOnEarlyStop_WithACapture_IsRefusedAndTheCaptureCompletes()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();
		MappedQuery<Row> query = Rows(procedure)
			.Using(connection)
			.CancelOnEarlyStop()
			.CaptureOutput(out DbCapture<Page> page);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await query.ToListAsync(Token));

		Assert.Contains("cannot be used with CancelOnEarlyStop()", ex.Message);
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await page);
	}

	[Fact]
	public static async Task AFailedRun_CompletesTheCaptureWithTheSameError()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = await OpenAsync();
		MappedQuery<Row> query = DbQuery
			.Procedure("dbo.ode_cd_no_such_procedure")
			.Map<Row>()
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page);

		var terminal = await Assert.ThrowsAnyAsync<Exception>(
			async () => await query.ToListAsync(Token));
		var capture = await Assert.ThrowsAnyAsync<Exception>(
			async () => await page);

		Assert.Equal(terminal.GetType(), capture.GetType());
		Assert.Equal(terminal.Message, capture.Message);
	}

	[Fact]
	public static async Task ACanceledToken_CancelsTheCapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();
		using var source = new CancellationTokenSource();
		await source.CancelAsync();
		MappedQuery<Row> query = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await query.ToListAsync(source.Token));
		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await page);
	}

	[Fact]
	public static async Task AWrite_ReadsRowsAffectedAndOutputs()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int, @doubled int output",
			"set @doubled = @id * 2; return 5;");
		await using SqlConnection connection = await OpenAsync();
		DbNonQuery write = DbNonQuery.Procedure("dbo." + procedure.Name);

		int rows = await write
			.Using(connection)
			.AddParam("id", 21)
			.CaptureOutput(out DbCapture<int> doubled, "doubled")
			.CaptureReturn(out DbCapture<int> code)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(-1, rows);
		Assert.Equal(42, await doubled);
		Assert.Equal(5, await code);
	}

	[Fact]
	public static async Task AScalarQuery_ReadsTheValueAndAnOutput()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"select 99; set @total = 12;");
		await using SqlConnection connection = await OpenAsync();

		int value = await DbQuery
			.Procedure("dbo." + procedure.Name)
			.Scalar<int>()
			.Using(connection)
			.CaptureOutput(out DbCapture<int> total, "total")
			.ExecuteScalarAsync(Token);

		Assert.Equal(99, value);
		Assert.Equal(12, await total);
	}

	[Fact]
	public static async Task AKeptWrite_AndAKeptScalar_WithACapture_RunOnce()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"select 1; set @total = 12;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		BoundCall<NonQueryKind> write = DbNonQuery.Procedure(name)
			.Using(connection)
			.CaptureOutput(out DbCapture<int> first, "total");
		BoundCall<ScalarKind<int>> scalar = DbQuery.Procedure(name)
			.Scalar<int>()
			.Using(connection)
			.CaptureOutput(out DbCapture<int> second, "total");

		await write.ExecuteNonQueryAsync(Token);
		await scalar.ExecuteScalarAsync(Token);
		var again = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await write.ExecuteNonQueryAsync(Token));
		var scalarAgain = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await scalar.ExecuteScalarAsync(Token));

		Assert.Contains("already used by an earlier run", again.Message);
		Assert.Contains("already used by an earlier run", scalarAgain.Message);
		Assert.Equal(12, await first);
		Assert.Equal(12, await second);
	}

	[Fact]
	public static async Task ABranchedCall_SharesTheCaptureAndSoRunsOnce()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int = 0, @total int output",
			"set @total = @id;");
		await using SqlConnection connection = await OpenAsync();
		BoundCall<NonQueryKind> root = DbNonQuery
			.Procedure("dbo." + procedure.Name)
			.Using(connection)
			.CaptureOutput(out DbCapture<int> total, "total");
		BoundCall<NonQueryKind> left = root.AddParam("id", 1);
		BoundCall<NonQueryKind> right = root.AddParam("id", 2);

		await left.ExecuteNonQueryAsync(Token);
		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await right.ExecuteNonQueryAsync(Token));

		Assert.Equal(1, await total);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_RefusesACaptureThatReadsTheReturnCode_AndRunsBesideAnOutputCapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"set @total = 8; return 3;");
		await using SqlConnection connection = await OpenAsync();
		DbNonQuery write = DbNonQuery.Procedure("dbo." + procedure.Name);

		BoundCall<NonQueryKind> withCode = write
			.Using(connection)
			.CaptureReturn(out DbCapture<int> code);
		BoundCall<NonQueryKind> withModel = write
			.Using(connection)
			.CaptureOutput(out DbCapture<WithCode> model);
		var first = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await withCode.ExecuteReturnAsync<int>(Token));
		var second = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await withModel.ExecuteReturnAsync<int>(Token));
		int status = await write
			.Using(connection)
			.CaptureOutput(out DbCapture<int> total, "total")
			.ExecuteReturnAsync<int>(Token);

		Assert.Contains("reads its return code twice", first.Message);
		Assert.Contains("reads its return code twice", second.Message);
		Assert.Equal(3, status);
		Assert.Equal(8, await total);
		// The refused captures were completed with the refusal.
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await code);
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await model);
	}

	[Fact]
	public static async Task AModelWithReturnValue_IsReadByACapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"set @total = 8; return 3;");
		await using SqlConnection connection = await OpenAsync();

		await DbNonQuery.Procedure("dbo." + procedure.Name)
			.Using(connection)
			.CaptureOutput(out DbCapture<WithCode> model)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(new WithCode(8, 3), await model);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_BesideAModelCapture_OnADefinition_ReadsEachValueOnce()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output, @pages int output",
			"set @total = 8; set @pages = 5; return 3;");
		await using SqlConnection connection = await OpenAsync();

		int code = await DbNonQuery.Procedure("dbo." + procedure.Name)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> model)
			.ExecuteReturnAsync<int>(Token);

		Assert.Equal(3, code);
		Assert.Equal(new Page(8, 5), await model);
	}

	[Fact]
	public static void CaptureReturn_OnATextDefinition_ThrowsAtTheCaptureCall()
	{
		var connection = new SqlConnection("Server=nowhere");
		BoundCall<NonQueryKind> call = DbNonQuery.Text("select 1").Using(connection);
		MappedQuery<Row> query = DbQuery.Text("select 1").Map<Row>().Using(connection);

		var onWrite = Assert.Throws<InvalidOperationException>(
			() => call.CaptureReturn(out DbCapture<int> _));
		var onQuery = Assert.Throws<InvalidOperationException>(
			() => query.CaptureReturn(out DbCapture<int> _));

		Assert.Contains("needs a stored procedure", onWrite.Message);
		Assert.Contains("needs a stored procedure", onQuery.Message);
	}

	[Fact]
	public static void TheCaptureSet_IsPartOfTheEquality_ByReference_AndNoCaptureEqualityIsUnchanged()
	{
		var connection = new SqlConnection("Server=nowhere");
		DbNonQuery write = DbNonQuery.Procedure("dbo.P");

		BoundCall<NonQueryKind> a = write.Using(connection).AddParam("x", 1);
		BoundCall<NonQueryKind> b = write.Using(connection).AddParam("x", 1);
		BoundCall<NonQueryKind> c = a.CaptureOutput(out DbCapture<int> _, "t");
		BoundCall<NonQueryKind> d = b.CaptureOutput(out DbCapture<int> _, "t");

		Assert.Equal(a, b);
		Assert.Equal(a.GetHashCode(), b.GetHashCode());
		Assert.NotEqual(a, c);
		// Two captures are two owners, even for the same text.
		Assert.NotEqual(c, d);
		// The hash of a call without a capture is the one it always had.
		Assert.Equal(
			a.Call.GetHashCode() * 31 + typeof(NonQueryKind).GetHashCode(),
			a.GetHashCode());
	}

	[Fact]
	public static async Task AnAwaitedFault_IsNotReportedAsUnobserved()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = await OpenAsync();
		// The fault names this procedure: an unobserved exception of any
		// other test is not counted.
		string missing = $"ode_cd_missing_{Guid.NewGuid():N}";
		var unobserved = new List<Exception>();
		void Handler(object? sender, UnobservedTaskExceptionEventArgs e)
		{
			if (!e.Exception.ToString().Contains(missing, StringComparison.Ordinal))
			{
				return;
			}

			lock (unobserved)
			{
				unobserved.Add(e.Exception);
			}
		}
		TaskScheduler.UnobservedTaskException += Handler;
		try
		{
			MappedQuery<Row> query = DbQuery
				.Procedure("dbo." + missing)
				.Map<Row>()
				.Using(connection)
				.CaptureOutput(out DbCapture<Page> page);
			await Assert.ThrowsAnyAsync<Exception>(
				async () => await query.ToListAsync(Token));
			await Assert.ThrowsAnyAsync<Exception>(async () => await page);

			GC.Collect();
			GC.WaitForPendingFinalizers();
			GC.Collect();
		}
		finally
		{
			TaskScheduler.UnobservedTaskException -= Handler;
		}

		Assert.Empty(unobserved);
	}

	[Fact]
	public static async Task ACaptureBeforeOrAfterAddParam_OnABoundCall_IsTheSameCall()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int, @doubled int output",
			"set @doubled = @id * 2;");
		await using SqlConnection connection = await OpenAsync();
		DbNonQuery write = DbNonQuery.Procedure("dbo." + procedure.Name);

		BoundCall<NonQueryKind> before = write
			.Using(connection)
			.CaptureOutput(out DbCapture<int> first, "doubled")
			.AddParam("id", 2);
		BoundCall<NonQueryKind> after = write
			.Using(connection)
			.AddParam("id", 3)
			.CaptureOutput(out DbCapture<int> second, "doubled");

		await before.ExecuteNonQueryAsync(Token);
		await after.ExecuteNonQueryAsync(Token);

		Assert.Equal(4, await first);
		Assert.Equal(6, await second);
	}

	public static TheoryData<string> ChannelAndBlockEntries
		=> new(
			"ToChannelReader",
			"ToBoundedChannelReader",
			"AsSourceBlock",
			"ToTargetBlock");

	// The Channel and Dataflow terminals of a query from a definition fill a
	// capture when their pass ends, as those of a command do.
	[Theory]
	[MemberData(nameof(ChannelAndBlockEntries))]
	public static async Task AChannelOrABlock_FromADefinition_FillsTheCapture(
		string entry)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();
		await using SqlConnection connection = await OpenAsync();
		MappedQuery<Row> query = Rows(procedure)
			.Using(connection)
			.CaptureOutput(out DbCapture<Page> page);

		var ids = new List<int>();
		switch (entry)
		{
			case "ToChannelReader":
				await foreach (Row row in query
					.ToChannelReader(Token)
					.ReadAllAsync(Token))
				{
					ids.Add(row.Id);
				}

				break;
			case "ToBoundedChannelReader":
				await foreach (Row row in query
					.ToBoundedChannelReader(1, Token)
					.ReadAllAsync(Token))
				{
					ids.Add(row.Id);
				}

				break;
			case "AsSourceBlock":
				IReceivableSourceBlock<Row> source = query.AsSourceBlock(Token);
				while (await source.OutputAvailableAsync(Token))
				{
					while (source.TryReceive(out Row? row))
					{
						ids.Add(row.Id);
					}
				}

				await source.Completion;
				break;
			default:
				var target = new BufferBlock<Row>();
				Assert.Equal(3, await query.ToTargetBlock(target, Token));
				if (target.TryReceiveAll(out IList<Row>? received))
				{
					ids.AddRange(received.Select(static row => row.Id));
				}

				break;
		}

		Assert.Equal([1, 2, 3], ids);
		Assert.Equal(new Page(31, 3), await page);
	}
}
