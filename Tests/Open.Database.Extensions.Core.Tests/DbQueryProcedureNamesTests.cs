using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A DbQuery and a DbNonQuery keep a procedure's parameter names as a command does (ParameterNameMemoryTests): an answer of no names too; a call the
// database rejects forgets them; reading its rows, converting them or stopping early does not.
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

		protected override DbCommand CreateDbCommand()
		{
			Command.Parameters.Clear(); // the fake hands out one command
			return Command;
		}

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

	static DataTable Rows(params object?[] values)
	{
		var table = new DataTable();
		table.Columns.Add("v", typeof(string));
		foreach (object? value in values) table.Rows.Add(value);
		return table;
	}

	const int OrderId = 1; // a name to derive the parameter name from

	[Fact]
	public static void ACommand_KeepsAnEmptyAnswer_SoARepeatRunDoesNotAskTheProviderAgain()
	{
		var connection = new Counting();
		string procedure = ParameterNameHarness.NewProcedure();

		for (int i = 0; i < 2; i++)
		{
			var command = new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure);
			command.AddParam(OrderId);
			command.ExecuteNonQuery();
		}

		Assert.Equal(1, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ADbNonQuery_ForgetsTheNames_WhenTheDatabaseRejectsTheCall()
	{
		var connection = new Counting();
		var write = DbNonQuery.Procedure(ParameterNameHarness.NewProcedure());
		ValueTask<int> Run() => write.Using(connection).AddParam(OrderId).ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

		await Run();
		await Run();
		Assert.Equal(1, connection.SchemaCalls);

		connection.Command.Failure = new DerivedParameterNameTests.ServerError();
		await Assert.ThrowsAsync<DerivedParameterNameTests.ServerError>(async () => await Run());
		Assert.Equal(1, connection.SchemaCalls); // used what was kept, and was not run again

		connection.Command.Failure = null;
		await Run();
		await Run();
		Assert.Equal(2, connection.SchemaCalls);
	}

	[Fact]
	public static void ADbQuery_ForgetsTheNames_WhenOpeningTheReaderIsRejected()
	{
		var connection = new Counting();
		var query = DbQuery.Procedure(ParameterNameHarness.NewProcedure());
		connection.Command.Failure = new DerivedParameterNameTests.ServerError();

		for (int i = 0; i < 2; i++)
			Assert.Throws<DerivedParameterNameTests.ServerError>(() => query.Map<int>().Using(connection).AddParam(OrderId).FirstOrDefault());

		Assert.Equal(2, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ADbQuery_ForgetsTheNames_WhenOpeningTheReaderIsRejected_OnTheAsyncPath()
	{
		var connection = new Counting();
		var query = DbQuery.Procedure(ParameterNameHarness.NewProcedure());
		connection.Command.Failure = new DerivedParameterNameTests.ServerError();

		for (int i = 0; i < 2; i++)
			await Assert.ThrowsAsync<DerivedParameterNameTests.ServerError>(async () => await query.Map<int>().Using(connection).AddParam(OrderId).FirstOrDefaultAsync(TestContext.Current.CancellationToken));

		Assert.Equal(2, connection.SchemaCalls);
	}

	// The call was accepted: what goes wrong with its rows is not about the parameter names.
	[Fact]
	public static void ADbQuery_KeepsTheNames_WhenItsRowsCannotBeConverted_OrThereAreNone()
	{
		var connection = new Counting();
		var query = DbQuery.Procedure(ParameterNameHarness.NewProcedure());

		connection.Command.Rows = Rows("not a number");
		Assert.ThrowsAny<Exception>(() => query.Map<int>().Using(connection).AddParam(OrderId).First());
		connection.Command.Rows = Rows();
		Assert.ThrowsAny<Exception>(() => query.Map<int>().Using(connection).AddParam(OrderId).First());

		Assert.Equal(1, connection.SchemaCalls);
	}

	[Fact]
	public static async Task AStreamStoppedEarly_KeepsTheNames()
	{
		var connection = new Counting();
		var query = DbQuery.Procedure(ParameterNameHarness.NewProcedure());
		connection.Command.Rows = Rows("1", "2", "3");

		for (int i = 0; i < 3; i++)
		{
			await foreach (int _ in query.Map<int>().Using(connection).AddParam(OrderId).Stream(Timeout.InfiniteTimeSpan, TestContext.Current.CancellationToken))
				break;
		}

		Assert.Equal(1, connection.SchemaCalls);
	}
}
