using Microsoft.Data.SqlClient;

namespace Open.Database.Extensions.Unions.Tests;

[CollectionDefinition("LocalDB DDL", DisableParallelization = true)]
public sealed class LocalDbCollection;

// What only SQL Server gives: a return code, output parameters, and the cancellation of SqlClient.
// Skipped without LocalDB; failed instead when ODX_REQUIRE_SQL is set (see LocalDbFixture).
[Collection("LocalDB DDL")]
[ExcludeFromCodeCoverage]
public static class SqlServerTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	public sealed record Row(int Id);

	public sealed record Page(int Total, int Pages);

	static IDbConnectionFactory<SqlConnection> Factory
		=> DbConnectionFactory.Create(LocalDbFactoryMethods.Create);

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(
			parameters,
			"set nocount on; " + body,
			"ode_un");

	static LocalDbFixture.Scratch PageProcedure()
		=> Procedure(
			"@page int = 1, @total int = null output, @pages int = null output",
			"select n as Id from (values (1), (2), (3)) v(n);"
			+ " set @total = 30 + @page; set @pages = 3; return 7;");

	static LocalDbFixture.Scratch FailingProcedure()
		=> Procedure(
			"@page int = 1, @total int = null output, @pages int = null output",
			"raiserror('the procedure failed', 16, 1); return 9;");

	static string Name(LocalDbFixture.Scratch procedure)
		=> "dbo." + procedure.Name;

	// ---- ExecuteReturnAsync<int> ----

	[Fact]
	public static async Task ExecuteReturnAsync_GivesTheReturnCode_AsAValue()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();

		DbResult<int> result = await DbNonQuery
			.Procedure(Name(procedure))
			.Using(Factory)
			.AddParam("page", 2)
			.Try()
			.ExecuteReturnAsync<int>(Ct);

		Assert.Equal(7, result.OrThrow());
	}

	[Fact]
	public static async Task ExecuteReturnAsync_AProcedureThatRaisesAnError_IsAFailure()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = FailingProcedure();

		DbResult<int> result = await DbNonQuery
			.Procedure(Name(procedure))
			.Using(Factory)
			.Try()
			.ExecuteReturnAsync<int>(Ct);

		Assert.True(result.IsFailure);
		SqlException error = Assert.IsType<SqlException>(result.Error);
		Assert.Contains("the procedure failed", error.Message);
	}

	// ---- ExecuteOutputAsync ----

	[Fact]
	public static async Task ExecuteOutputAsync_GivesTheOutputModel_AsAValue()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();

		DbResult<Page> result = await DbNonQuery
			.Procedure(Name(procedure))
			.Output<Page>()
			.Using(Factory)
			.AddParam("page", 2)
			.Try()
			.ExecuteOutputAsync(Ct);

		Assert.Equal(new Page(32, 3), result.OrThrow());
	}

	[Fact]
	public static async Task ExecuteOutputAsync_ASingleNamedOutput_IsAValue()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();

		DbResult<int> result = await DbNonQuery
			.Procedure(Name(procedure))
			.Output<int>("total")
			.Using(Factory)
			.AddParam("page", 5)
			.Try()
			.ExecuteOutputAsync(Ct);

		Assert.Equal(35, result.OrThrow());
	}

	[Fact]
	public static async Task ExecuteOutputAsync_AProcedureThatRaisesAnError_IsAFailure()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = FailingProcedure();

		DbResult<Page> result = await DbNonQuery
			.Procedure(Name(procedure))
			.Output<Page>()
			.Using(Factory)
			.Try()
			.ExecuteOutputAsync(Ct);

		Assert.True(result.IsFailure);
		Assert.IsType<SqlException>(result.Error);
	}

	// ---- a capture beside .Try() ----

	[Fact]
	public static async Task AnOutputCapture_IsFilled_AfterTryOnARowsQuery()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();

		DbResult<List<Row>> rows = await DbQuery
			.Procedure(Name(procedure))
			.Map<Row>()
			.Using(Factory)
			.AddParam("page", 2)
			.CaptureOutput(out DbCapture<Page> page)
			.Try()
			.ToListAsync(Ct);

		Assert.Equal([1, 2, 3], rows.OrThrow().Select(static r => r.Id));
		Assert.Equal(new Page(32, 3), await page);
	}

	[Fact]
	public static async Task AnOutputCaptureAndAReturnCapture_AreFilled_AfterTryOnANonQuery()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = PageProcedure();

		DbResult<int> result = await DbNonQuery
			.Procedure(Name(procedure))
			.Using(Factory)
			.AddParam("page", 4)
			.CaptureOutput(out DbCapture<Page> page)
			.CaptureReturn(out DbCapture<int> code)
			.Try()
			.ExecuteNonQueryAsync(Ct);

		Assert.True(result.IsSuccess);
		Assert.Equal(new Page(34, 3), await page);
		Assert.Equal(7, await code);
	}

	[Fact]
	public static async Task AnOutputCapture_AfterTry_OnAProcedureThatRaisesAnError_IsAFailure()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = FailingProcedure();

		DbResult<List<Row>> rows = await DbQuery
			.Procedure(Name(procedure))
			.Map<Row>()
			.Using(Factory)
			.CaptureOutput(out DbCapture<Page> _)
			.Try()
			.ToListAsync(Ct);

		Assert.True(rows.IsFailure);
		Assert.IsType<SqlException>(rows.Error);
	}

	// ---- a token that is already canceled ----

	[Fact]
	public static void ACanceledToken_ThrowsAtTheCall_OnEveryTerminal_AndOpensNoConnection()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using CancellationTokenSource source = new();
		source.Cancel();
		using CanceledCalls calls = new(static () => LocalDbFixture.Create(), source.Token);

		calls.AssertEveryTerminalThrowsAtTheCall(source.Token);
	}

	// ---- the cancellation of SqlClient (A11.7) ----
	// SqlClient cancels a running command by throwing a SqlException, which is not an OperationCanceledException.
	// The terminal's own token is canceled, so the call throws an OperationCanceledException that carries the token and wraps SqlClient's exception.

	[Fact]
	public static async Task ACanceledNonQuery_ThrowsAnOperationCanceledException_WrappingSqlClientsException()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		cts.CancelAfter(TimeSpan.FromMilliseconds(300));

		OperationCanceledException thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await DbNonQuery
				.Text("waitfor delay '00:00:30'")
				.Using(Factory)
				.Try()
				.ExecuteNonQueryAsync(cts.Token));

		Assert.Equal(cts.Token, thrown.CancellationToken);
		Assert.Equal("The call was canceled by its cancellation token.", thrown.Message);
		Assert.IsType<SqlException>(thrown.InnerException);
	}

	[Fact]
	public static async Task ACanceledScalar_ThrowsAnOperationCanceledException_WrappingSqlClientsException()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		cts.CancelAfter(TimeSpan.FromMilliseconds(300));

		OperationCanceledException thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await DbQuery
				.Text("waitfor delay '00:00:30'; select 1")
				.Scalar<int>()
				.Using(Factory)
				.Try()
				.ExecuteScalarAsync(cts.Token));

		Assert.Equal(cts.Token, thrown.CancellationToken);
		Assert.IsType<SqlException>(thrown.InnerException);
	}

	[Fact]
	public static async Task ACanceledRowsQuery_ThrowsAnOperationCanceledException_NotAFailureCase()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		cts.CancelAfter(TimeSpan.FromMilliseconds(300));

		OperationCanceledException thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await DbQuery
				.Text("waitfor delay '00:00:30'; select 1 as Id")
				.Map<Row>()
				.Using(Factory)
				.Try()
				.ToListAsync(cts.Token));

		Assert.Equal(cts.Token, thrown.CancellationToken);
	}
}

static class LocalDbFactoryMethods
{
	public static SqlConnection Create()
		=> LocalDbFixture.Create();
}
