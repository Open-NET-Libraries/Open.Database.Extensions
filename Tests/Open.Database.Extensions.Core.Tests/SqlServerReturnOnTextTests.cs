extern alias mssql;

using Microsoft.Data.SqlClient;
using Expressive = mssql::Open.Database.Extensions.ExpressiveSqlCommand;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The SQL Server package refuses a return code on a text command, at the call
// and before a connection is opened or taken (Core, which does not, is in
// ReturnOnTextTests). A stored procedure still gives its return code, and a
// text definition on a SqlConnection is Core's: SQL Server reports 0 for it.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class SqlServerReturnOnTextTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	// Never opened: nothing here touches a server unless a test says so.
	const string UnopenedConnectionString
		= "Server=.;Integrated Security=true;Encrypt=False";

	public sealed record OnlyReturn(int ReturnValue);

	static Expressive Text(SqlConnection connection)
		=> new(connection, CommandType.Text, "select 1");

	static void AssertRefused(Exception? exception, SqlConnection connection)
	{
		var refused = Assert.IsType<InvalidOperationException>(exception);
		Assert.Equal(Expressive._noReturnCodeInText, refused.Message);
		Assert.Equal(ConnectionState.Closed, connection.State);
	}

#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
	[Fact]
	public static void ExecuteReturnAsync_OnText_ThrowsAtTheCallBeforeAnyConnection()
	{
		using var connection = new SqlConnection(UnopenedConnectionString);

		AssertRefused(
			Record.Exception(
				() => Text(connection).ExecuteReturnAsync(Token)),
			connection);
		AssertRefused(
			Record.Exception(
				() => Text(connection).ExecuteReturnAsync<int>(Token)),
			connection);
	}

	[Fact]
	public static void ExecuteOutputAsync_WithAReturnValueMember_OnText_ThrowsAtTheCall()
	{
		using var connection = new SqlConnection(UnopenedConnectionString);

		AssertRefused(
			Record.Exception(
				() => Text(connection).ExecuteOutputAsync<OnlyReturn>(Token)),
			connection);
	}
#pragma warning restore CA2012

	[Fact]
	public static void ExecuteReturn_OnText_Throws()
	{
		using var connection = new SqlConnection(UnopenedConnectionString);

		AssertRefused(
			Record.Exception(() => Text(connection).ExecuteReturn()),
			connection);
		AssertRefused(
			Record.Exception(() => Text(connection).ExecuteReturn<int>()),
			connection);
	}

	[Fact]
	public static async Task CaptureReturn_OnText_ThrowsAtTheRun_AndCompletesTheCapture()
	{
		await using var connection = new SqlConnection(UnopenedConnectionString);
		var command = Text(connection)
			.CaptureReturn(out DbCapture<int> code);

		AssertRefused(
			await Record.ExceptionAsync(
				async () => await command.ExecuteNonQueryAsync(Token)),
			connection);
		AssertRefused(
			await Record.ExceptionAsync(async () => await code),
			connection);
	}

#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
	[Fact]
	public static async Task AnOutputCapture_ThenExecuteReturnAsync_OnText_IsCompletedWithTheRefusal()
	{
		await using var connection = new SqlConnection(UnopenedConnectionString);
		var command = Text(connection)
			.CaptureOutput(out DbCapture<int> total, "total");

		AssertRefused(
			Record.Exception(() => command.ExecuteReturnAsync<int>(Token)),
			connection);
		AssertRefused(
			await Record.ExceptionAsync(async () => await total),
			connection);
	}
#pragma warning restore CA2012

	[Fact]
	public static async Task AStoredProcedure_GivesItsReturnCode()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure
			= LocalDbFixture.CreateProcedureWithBody(
				"",
				"set nocount on; return 5;",
				"ode_rt");
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		string name = "dbo." + procedure.Name;

		Assert.Equal(
			5,
			await new Expressive(connection, CommandType.StoredProcedure, name)
				.ExecuteReturnAsync<int>(Token));
		Assert.Equal(
			5,
			new Expressive(connection, CommandType.StoredProcedure, name)
				.ExecuteReturn<int>());
	}

	// What the remarks say of a text definition on a SqlConnection: SQL Server
	// reports 0, and RETURN n in text is a server error.
	[Fact]
	public static async Task ATextDefinition_OnSqlServer_ReportsZero_AndAReturnInTextIsAServerError()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);

		Assert.Equal(
			0,
			await DbNonQuery.Text("select 1")
				.Using(connection)
				.ExecuteReturnAsync<int>(Token));
		await Assert.ThrowsAsync<SqlException>(
			async () => await DbNonQuery.Text("return 5")
				.Using(connection)
				.ExecuteReturnAsync<int>(Token));
	}
}
