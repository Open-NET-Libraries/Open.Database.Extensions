using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A stored procedure whose parameter names the provider answers with nothing is remembered as unknown, so a repeat run does not ask again; a run that
// fails drops what was remembered. A DbQuery, a DbNonQuery and a command follow the same rule.
[ExcludeFromCodeCoverage]
public static class DbQueryProcedureNamesTests
{
	// An open connection whose schema lookup answers with an empty ProcedureParameters table (no names) and counts how often it is asked.
	sealed class Counting : DbConnection
	{
		public DerivedParameterNameTests.RecordingDbCommand Command { get; } = new();
		public int SchemaCalls { get; private set; }

		[AllowNull]
		public override string ConnectionString { get; set; } = "";
		public override string Database => "fake";
		public override string DataSource => "fake";
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => Command;

		public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
		{
			SchemaCalls++;
			var table = new DataTable("ProcedureParameters");
			table.Columns.Add("SPECIFIC_SCHEMA", typeof(string));
			table.Columns.Add("SPECIFIC_NAME", typeof(string));
			table.Columns.Add("ORDINAL_POSITION", typeof(int));
			table.Columns.Add("PARAMETER_NAME", typeof(string));
			return table;
		}
	}

	[Fact]
	public static void ACommand_RemembersAnEmptyAnswer_SoARepeatRunDoesNotAskTheProviderAgain()
	{
		var connection = new Counting();
		string procedure = ParameterNameHarness.NewProcedure();
		const int orderId = 1; // a name to derive the parameter name from

		for (int i = 0; i < 2; i++)
		{
			var command = new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure);
			command.AddParam(orderId);
			command.ExecuteNonQuery();
		}

		Assert.Equal(1, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ADbNonQuery_RemembersAnEmptyAnswer_UntilARunFails()
	{
		var connection = new Counting();
		var write = DbNonQuery.Procedure(ParameterNameHarness.NewProcedure());
		const int orderId = 1; // a name to derive the parameter name from
		ValueTask<int> Run()
		{
			connection.Command.Parameters.Clear(); // the fake hands out one command
			return write.Using(connection).AddParam(orderId).ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
		}

		await Run();
		await Run();
		Assert.Equal(1, connection.SchemaCalls);

		connection.Command.Failure = new TimeoutException();
		await Assert.ThrowsAsync<TimeoutException>(async () => await Run());
		Assert.Equal(1, connection.SchemaCalls); // used what was remembered, and was not run again

		connection.Command.Failure = null;
		await Run();
		await Run();
		Assert.Equal(2, connection.SchemaCalls);
	}

	// The fake command cannot open a reader: every run fails after its names were resolved, so every run reads them again.
	[Fact]
	public static void ADbQuery_WhoseReaderFails_ReadsTheNamesOnEveryRun()
	{
		var connection = new Counting();
		var query = DbQuery.Procedure(ParameterNameHarness.NewProcedure());
		const int orderId = 1;

		for (int i = 0; i < 2; i++)
			Assert.ThrowsAny<Exception>(() => query.Map<int>().Using(connection).AddParam(orderId).FirstOrDefault());

		Assert.Equal(2, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ADbQuery_WhoseReaderFails_OnTheAsyncPath_ReadsTheNamesOnEveryRun()
	{
		var connection = new Counting();
		var query = DbQuery.Procedure(ParameterNameHarness.NewProcedure());
		const int orderId = 1;

		for (int i = 0; i < 2; i++)
			await Assert.ThrowsAnyAsync<Exception>(async () => await query.Map<int>().Using(connection).AddParam(orderId).FirstOrDefaultAsync(TestContext.Current.CancellationToken));

		Assert.Equal(2, connection.SchemaCalls);
	}
}
