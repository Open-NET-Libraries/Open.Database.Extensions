using Microsoft.Data.SqlClient;
using System.ComponentModel.DataAnnotations.Schema;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The captures against SQL Server: the outputs come after the rows, on every
// path, and a consumer that stops early still gets them, because closing the
// reader reads the rest of the response.
// Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class CaptureLocalDbTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	public sealed record Row(int Id);

	public sealed record Totals(
		[property: Column(TypeName = "decimal(10,2)")] decimal Total,
		int Count);

	// Enough rows that a stop after the first leaves most of them unread.
	const string ManyRows
		= "select top (50000) row_number() over (order by (select null)) as Id"
		+ " from sys.all_objects a cross join sys.all_objects b;";

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(
			parameters,
			"set nocount on; " + body,
			"ode_cap");

	static async Task<SqlConnection> OpenAsync()
	{
		SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		return connection;
	}

	[Fact]
	public static async Task TheRows_AnOutput_AndTheReturnCode()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"select n as Id from (values (1), (2), (3)) v(n);"
			+ " set @total = 3; return 7;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		List<Row> rows = await connection.StoredProcedure(name)
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.CaptureReturn<int>(out DbCapture<int> code)
			.Map<Row>()
			.ToListAsync(Token);

		Assert.Equal([1, 2, 3], rows.Select(static r => r.Id));
		Assert.Equal(3, await total);
		Assert.Equal(7, await code);
	}

	// SingleResult() asks the provider for one row (CommandBehavior.SingleRow)
	// and skips the read-through: closing the reader still brings the output.
	[Fact]
	public static async Task ASingleRowRead_StillDelivers()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"select n as Id from (values (1), (2), (3)) v(n);"
			+ " set @total = 3;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Row? row = await connection.StoredProcedure(name)
			.Map<Row>()
			.SingleResult()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.FirstOrDefaultAsync(Token);

		Assert.Equal(new Row(1), row);
		Assert.Equal(3, await total);
	}

	// The real drain: the outputs are sent after every row, so they arrive
	// only when closing the reader reads the rows nobody asked for.
	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	[InlineData("ToPooledBuffer")]
	public static async Task AnEarlyStop_StillDelivers(string kind)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			ManyRows + " set @total = 42;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		MappedQuery<Row> query = connection.StoredProcedure(name)
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);
		var forever = Timeout.InfiniteTimeSpan;

		switch (kind)
		{
			case "Stream":
				await TakeOne(query.Stream(forever, Token));
				break;
			case "StreamBuffered":
				await TakeOne(query.StreamBuffered(forever, 4, Token));
				break;
			case "ToPooledStream":
				await TakeOne(query.ToPooledStream(Token));
				break;
			case "ToPooledBufferStream":
				await TakeOne(query.ToPooledBufferStream(Token));
				break;
			default:
				query.ToPooledBuffer(Token)
					.Dispose();
				break;
		}

		Assert.Equal(42, await total);

		static async Task TakeOne<TItem>(IAsyncEnumerable<TItem> items)
		{
			await using IAsyncEnumerator<TItem> e = items.GetAsyncEnumerator();
			Assert.True(await e.MoveNextAsync());
		}
	}

	// The loop's exit waits for the rest of the response: the output is set
	// after 50000 rows, so it arrives only because closing the reader read
	// them all. (The fake provider cannot tell: it does not read.)
	[Fact]
	public static async Task ABreak_AfterOneRow_StillFillsIt_BecauseTheRestIsRead()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			ManyRows + " set @total = 42;");
		await using SqlConnection connection = await OpenAsync();
		MappedQuery<Row> query = connection
			.StoredProcedure("dbo." + procedure.Name)
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		await foreach (Row row in query.ToPooledStream(Token))
		{
			Assert.Equal(1, row.Id);
			break;
		}

		Assert.Equal(42, await total);
	}

	[Fact]
	public static async Task ALaterError_FaultsIt_WithTheProvidersError()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"select 1 as Id; set @total = 7;"
			+ " raiserror('late failure', 16, 1);");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		MappedQuery<Row> query = connection.StoredProcedure(name)
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total);

		SqlException ex = await Assert.ThrowsAsync<SqlException>(
			async () => await query.ToListAsync(Token));
		Assert.Contains("late failure", ex.Message);
		Assert.Same(
			ex,
			await Assert.ThrowsAsync<SqlException>(async () => await total));
	}

	// The rows are handed over one at a time (or four), so the cancel lands
	// mid-read: the caller's cancel cancels the capture too.
	[Theory]
	[InlineData(0)]
	[InlineData(4)]
	public static async Task ACancelMidRead_CancelsIt(int bufferSize)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			ManyRows + " set @total = 42;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		IAsyncEnumerable<Row> rows = connection.StoredProcedure(name)
			.Map<Row>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.StreamBuffered(Timeout.InfiniteTimeSpan, bufferSize, Token);
		using var stop = CancellationTokenSource.CreateLinkedTokenSource(Token);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			await foreach (Row _ in rows.WithCancellation(stop.Token))
			{
				await stop.CancelAsync();
			}
		});

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await total);
	}

	[Fact]
	public static async Task AModel_WithADecimal_AndTheNamedDecimal()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total decimal(10,2) output, @count int output",
			"select 1 as Id; set @total = 12.34; set @count = 2;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Single(await connection.StoredProcedure(name)
			.Map<Row>()
			.CaptureOutput<Totals>(out DbCapture<Totals> totals)
			.ToListAsync(Token));
		Assert.Equal(new Totals(12.34m, 2), await totals);

		Assert.Single(await connection.StoredProcedure(name)
			.Map<Row>()
			.CaptureOutputDecimal("total", 10, 2, out DbCapture<decimal?> total)
			.CaptureOutput<int>("count", out DbCapture<int> count)
			.ToListAsync(Token));
		Assert.Equal(12.34m, await total);
		Assert.Equal(2, await count);
	}

	[Fact]
	public static async Task ANamedCapture_FindsItsParameter_ThroughTheTiers()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int output",
			"select n as Id from (values (1), (2)) v(n); set @total_count = 2;");
		await using SqlConnection connection = await OpenAsync();

		List<Row> rows = await connection.StoredProcedure("dbo." + procedure.Name)
			.CaptureOutput<int>("totalCount", out DbCapture<int> total)
			.Map<Row>()
			.ToListAsync(Token);

		Assert.Equal(2, rows.Count);
		Assert.Equal(2, await total);
	}

	[Fact]
	public static async Task TwoNamedCaptures_OnOneParameter_FailTheRun()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int output",
			"select n as Id from (values (1), (2)) v(n); set @total_count = 2;");
		await using SqlConnection connection = await OpenAsync();

		// The call compares the names as written, so only the run finds the collision.
		var query = connection.StoredProcedure("dbo." + procedure.Name)
			.CaptureOutput<int>("total_count", out DbCapture<int> first)
			.CaptureOutput<int>("totalCount", out DbCapture<int> second)
			.Map<Row>();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.ToListAsync(Token));
		Assert.Contains("both resolve to the output parameter", ex.Message);
		Assert.Contains("Name one of them exactly", ex.Message);
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await first);
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await second);
	}

	// The named form finds @p_total by the common-prefix rule (the fourth
	// tier), on a capture and on ExecuteOutputAsync.
	[Fact]
	public static async Task ANamedCapture_FindsAPrefixedParameter()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@p_total int output",
			"select n as Id from (values (1), (2)) v(n); set @p_total = 2;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		List<Row> rows = await connection.StoredProcedure(name)
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.Map<Row>()
			.ToListAsync(Token);

		Assert.Equal(2, rows.Count);
		Assert.Equal(2, await total);
		Assert.Equal(
			2,
			await connection.StoredProcedure(name)
				.ExecuteOutputAsync<int>("total", Token));
	}

	// A text command's @name OUTPUT marker.
	[Fact]
	public static async Task ATextCommand_FillsItThroughItsMarker()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"select n as Id from (values (1), (2)) v(n); set @total = 2;");
		await using SqlConnection connection = await OpenAsync();
		string sql = $"exec dbo.[{procedure.Name}] @total output";

		List<Row> rows = await connection.Command(sql)
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.Map<Row>()
			.ToListAsync(Token);

		Assert.Equal(2, rows.Count);
		Assert.Equal(2, await total);
	}
}
