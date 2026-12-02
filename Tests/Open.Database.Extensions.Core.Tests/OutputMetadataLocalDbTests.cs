extern alias mssql;

using Microsoft.Data.SqlClient;
using System.ComponentModel.DataAnnotations.Schema;
using System.Data.Common;
using Expressive = mssql::Open.Database.Extensions.ExpressiveSqlCommand;

#nullable enable

namespace Open.Database.Extensions.Tests;

// What a call with output parameters checks before it runs, from the procedure's metadata (ProcedureParameters), against SQL Server:
// an output on an input parameter (mode IN), and a decimal whose scale is lower than the procedure's. Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class OutputMetadataLocalDbTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	public sealed record PostId(int Id);

	public sealed record Total2([property: Column(TypeName = "decimal(10,2)")] decimal Total);

	public sealed record Total3([property: Column(TypeName = "decimal(10,3)")] decimal Total);

	public sealed record Total4([property: Column(TypeName = "decimal(10,4)")] decimal Total);

	public sealed record Money2([property: Column(TypeName = "decimal(19,2)")] decimal Total);

	public sealed record Money4([property: Column(TypeName = "decimal(19,4)")] decimal Total);

	public sealed record Row(int N);

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(parameters, "set nocount on; " + body, "ode_meta");

	static async Task<SqlConnection> OpenAsync()
	{
		SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		return connection;
	}

	// A procedure that records every execution in a table, so "nothing ran" is a count of zero rows read on another connection.
	static (LocalDbFixture.Scratch Table, LocalDbFixture.Scratch Procedure) Recording(string parameters, string body = "")
	{
		LocalDbFixture.Scratch table = LocalDbFixture.CreateTable("ode_meta_t");
		LocalDbFixture.Scratch procedure = Procedure(parameters, $"insert dbo.[{table.Name}] values (1); {body}");
		return (table, procedure);
	}

	[Fact]
	public static async Task AnInputParameter_ThrowsBeforeTheRun_ForAModelMember()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@id int");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();

			var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<PostId>(Token));

			Assert.Contains("PostId.Id reads '@id' of dbo.", ex.Message);
			Assert.Contains("reports that parameter as an input parameter (mode IN), so the call would be refused", ex.Message);
			Assert.Contains("Declare the parameter OUTPUT in the procedure, or remove the member", ex.Message);
			Assert.Equal(0, LocalDbFixture.Count(table.Name));
		}
	}

	[Fact]
	public static async Task AnInputParameter_ThrowsBeforeTheRun_ForANamedOutputAndACapture()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@id int", "select 1 as N;");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();
			string name = "dbo." + procedure.Name;

			var named = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<int>("id", Token));
			Assert.Contains("The output parameter 'id' reads '@id'", named.Message);
			Assert.Contains("an input parameter (mode IN)", named.Message);

			var captured = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name)
				.CaptureOutput(out DbCapture<int> id)
				.Map<Row>()
				.ToListAsync(Token));
			Assert.Contains("CaptureOutput(out DbCapture<Int32> id) reads '@id'", captured.Message);
			Assert.Contains("Declare the parameter OUTPUT in the procedure", captured.Message);

			Assert.Equal(0, LocalDbFixture.Count(table.Name));
		}
	}

	// A stored definition's call checks the same metadata as a command's call, on its own: nothing else has called the procedure first.
	[Fact]
	public static async Task AnInputParameter_ThrowsBeforeTheRun_ForADefinitionAndACaptureOnItsCall()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@id int", "select 1 as N;");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();
			string name = "dbo." + procedure.Name;

			var output = await Assert.ThrowsAsync<InvalidOperationException>(async () => await DbNonQuery.Procedure(name)
				.Output<PostId>()
				.Using(connection)
				.ExecuteOutputAsync(Token));
			Assert.Contains("PostId.Id reads '@id' of dbo.", output.Message);
			Assert.Contains("an input parameter (mode IN)", output.Message);

			var captured = await Assert.ThrowsAsync<InvalidOperationException>(async () => await DbQuery.Procedure(name)
				.Map<Row>()
				.Using(connection)
				.CaptureOutput(out DbCapture<int> id)
				.ToListAsync(Token));
			Assert.Contains("reads '@id'", captured.Message);
			Assert.Contains("an input parameter (mode IN)", captured.Message);

			Assert.Equal(0, LocalDbFixture.Count(table.Name));
		}
	}

	[Fact]
	public static async Task ADecimalScaleCheck_AlsoCoversADefinition()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@total decimal(10,3) output", "set @total = 1.234;");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();
			string name = "dbo." + procedure.Name;

			var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await DbNonQuery.Procedure(name)
				.Output<Total2>()
				.Using(connection)
				.ExecuteOutputAsync(Token));
			Assert.Contains("has the scale 3, so the value would be rounded to 2 decimal places", ex.Message);
			Assert.Equal(0, LocalDbFixture.Count(table.Name));

			Total3 kept = await DbNonQuery.Procedure(name)
				.Output<Total3>()
				.Using(connection)
				.ExecuteOutputAsync(Token);
			Assert.Equal(1.234m, kept.Total);
		}
	}

	// A value given to an IN parameter makes the member an InputOutput: the server refuses that too, and so does the check.
	[Fact]
	public static async Task AnInputOutputMemberOnAnInputParameter_Throws()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@id int", "select 1;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection
			.StoredProcedure("dbo." + procedure.Name)
			.AddParam("id", 5)
			.ExecuteOutputAsync<PostId>(Token));

		Assert.Contains("an input parameter (mode IN)", ex.Message);
	}

	// An OUTPUT parameter is reported as INOUT, and a procedure with a mix of the two checks each parameter by its own mode.
	[Fact]
	public static async Task AnOutputBesideAnInput_Passes()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@a int, @id int output", "set @id = @a + 1;");
		await using SqlConnection connection = await OpenAsync();

		PostId result = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.AddParam("a", 4)
			.ExecuteOutputAsync<PostId>(Token);

		Assert.Equal(5, result.Id);
	}

	// A lower scale rounds silently, so it throws; the same or a higher one is lossless and passes (a rolling change: attribute first, ALTER later).
	[Fact]
	public static async Task ADecimalScaleLowerThanTheProcedures_ThrowsBeforeTheRun_AndHigherOrEqualPasses()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@total decimal(10,3) output", "set @total = 1.234;");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();
			string name = "dbo." + procedure.Name;

			var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<Total2>(Token));
			Assert.Contains("Total2.Total has the scale 2, but '@total' of dbo.", ex.Message);
			Assert.Contains("has the scale 3, so the value would be rounded to 2 decimal places", ex.Message);
			Assert.Contains("Declare the member as [Column(TypeName = \"decimal(10,3)\")] or higher", ex.Message);
			Assert.Equal(0, LocalDbFixture.Count(table.Name));

			Assert.Equal(1.234m, (await connection.StoredProcedure(name).ExecuteOutputAsync<Total3>(Token)).Total);
			Assert.Equal(1.234m, (await connection.StoredProcedure(name).ExecuteOutputAsync<Total4>(Token)).Total);
		}
	}

	[Fact]
	public static async Task ADecimalScaleCheck_AlsoCoversTheNamedAndCapturedForms()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@total decimal(10,3) output", "select 1 as N; set @total = 1.234;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		var generic = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", 10, 2, Token));
		Assert.Contains("The output parameter 'total' has the scale 2, but '@total' of dbo.", generic.Message);
		Assert.Contains("Pass a scale of 3 or more", generic.Message);

		var compiled = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputDecimalAsync("total", 10, 2, Token));
		Assert.Contains("has the scale 3", compiled.Message);

		var captured = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name)
			.CaptureOutputDecimal(out DbCapture<decimal?> total, 10, 2)
			.Map<Row>()
			.ToListAsync(Token));
		Assert.Contains("Pass a scale of 3 or more", captured.Message);

		Assert.Equal(1.234m, await connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", 10, 3, Token));
		Assert.Equal(1.234m, await connection.StoredProcedure(name).ExecuteOutputDecimalAsync("total", 12, 4, Token));
		List<Row> rows = await connection.StoredProcedure(name)
			.CaptureOutputDecimal(out DbCapture<decimal?> kept, 10, 3, "total")
			.Map<Row>()
			.ToListAsync(Token);
		Assert.Equal([1], rows.Select(static r => r.N));
		Assert.Equal(1.234m, await kept);
	}

	// An int parameter reports the scale 0: no scale a decimal member declares is lower. A money parameter reports 4, so a decimal(19,2)
	// over it would round silently and throws; the member that declares 4 passes.
	[Fact]
	public static async Task AnIntParameterNeverFailsTheScaleCheck_AndAMoneyParameterHasTheScaleFour()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch whole = Procedure("@total int output", "set @total = 12;");
		using LocalDbFixture.Scratch money = Procedure("@total money output", "set @total = 12.3456;");
		await using SqlConnection connection = await OpenAsync();

		Assert.Equal(12m, (await connection.StoredProcedure("dbo." + whole.Name).ExecuteOutputAsync<Total2>(Token)).Total);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + money.Name).ExecuteOutputAsync<Money2>(Token));
		Assert.Contains("has the scale 2", ex.Message);
		Assert.Contains("has the scale 4", ex.Message);

		Assert.Equal(12.3456m, (await connection.StoredProcedure("dbo." + money.Name).ExecuteOutputAsync<Money4>(Token)).Total);
	}

	// A float has no scale (NUMERIC_SCALE is NULL): not known, so nothing is compared and the call runs as it did.
	[Fact]
	public static async Task AParameterWithNoScale_IsNotChecked()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@total float output", "set @total = 12.5;");
		await using SqlConnection connection = await OpenAsync();

		Assert.Equal(12.5m, (await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<Total2>(Token)).Total);
	}

	// The failed check forgot the entry: after the procedure is changed the next call reads again and passes. One throw after a change is
	// accepted (the entry still holds the old metadata until a call fails).
	[Fact]
	public static async Task AFailedScaleCheck_PassesAfterTheProcedureIsAltered()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@total decimal(10,3) output", "set @total = 1.234;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<Total2>(Token));

		LocalDbFixture.Execute($"alter procedure dbo.[{procedure.Name}] @total decimal(10,2) output as set @total = 1.23");
		Assert.Equal(1.23m, (await connection.StoredProcedure(name).ExecuteOutputAsync<Total2>(Token)).Total);
	}

	// Both directions of an ALTER under a running process: an output turned to mode IN is the provider's error (which forgets the
	// entry); an input parameter turned to an output is one throw, then the call passes.
	[Fact]
	public static async Task AnAlterUnderARunningProcess_OneFailureThenItPasses_InBothDirections()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@id int output", "set @id = 1;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		Assert.Equal(1, (await connection.StoredProcedure(name).ExecuteOutputAsync<PostId>(Token)).Id);

		LocalDbFixture.Execute($"alter procedure dbo.[{procedure.Name}] @id int as select 1");
		var provider = await Assert.ThrowsAsync<SqlException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<PostId>(Token));
		Assert.Equal(8162, provider.Number);

		// The failure forgot the entry: this call reads the new metadata, and the check is the library's.
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<PostId>(Token));

		LocalDbFixture.Execute($"alter procedure dbo.[{procedure.Name}] @id int output as set @id = 2");
		Assert.Equal(2, (await connection.StoredProcedure(name).ExecuteOutputAsync<PostId>(Token)).Id);
	}

	// The SQL Server package reads the names with its own query and the metadata through Core's lookup.
	[Fact]
	public static async Task ASqlServerPackageCommand_IsCheckedToo()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@id int");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();

			var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new Expressive(connection, CommandType.StoredProcedure, "dbo." + procedure.Name).ExecuteOutputAsync<PostId>(Token));

			Assert.Contains("an input parameter (mode IN)", ex.Message);
			Assert.Equal(0, LocalDbFixture.Count(table.Name));
		}
	}

	// Microsoft.Data.SqlClient answers the schema collection inside a pending transaction (System.Data.SqlClient refuses it, which the
	// fake provider covers as a failed read): the check runs there too, and throws before the command executes.
	[Fact]
	public static async Task InAPendingTransaction_TheMetadataIsRead_AndTheCheckThrowsBeforeTheRun()
	{
		LocalDbFixture.SkipUnlessAvailable();
		(LocalDbFixture.Scratch table, LocalDbFixture.Scratch procedure) = Recording("@id int");
		using (table)
		using (procedure)
		{
			await using SqlConnection connection = await OpenAsync();

			await using (SqlTransaction transaction = connection.BeginTransaction())
			{
				var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new Expressive(connection, transaction, CommandType.StoredProcedure, "dbo." + procedure.Name).ExecuteOutputAsync<PostId>(Token));
				Assert.Contains("an input parameter (mode IN)", ex.Message);
				await transaction.RollbackAsync(Token);
			}

			Assert.Equal(0, LocalDbFixture.Count(table.Name));
		}
	}

	// A provider that answers no metadata (the metadata read is refused as unsupported; the names come from the real connection):
	// not known, so the provider's own error applies (SQL Server 8162), as before the check existed. A provider's error forgets the
	// entry, so each failing call asks again; a call that works asks once, however many calls follow.
	[Fact]
	public static async Task WithoutMetadata_TheProvidersOwnErrorApplies_AndTheLookupIsNotRepeated()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch input = Procedure("@id int", "select 1;");
		using LocalDbFixture.Scratch output = Procedure("@id int output", "set @id = 3;");
		await using SqlConnection inner = await OpenAsync();
		var connection = new MetadataRefusedConnection(inner, new NotSupportedException("no metadata"));

		for (int i = 0; i < 3; i++)
		{
			var ex = await Assert.ThrowsAsync<SqlException>(async () => await new NamedCommand(connection, "dbo." + input.Name).ExecuteOutputAsync<PostId>(Token));
			Assert.Equal(8162, ex.Number);
		}

		Assert.Equal(3, connection.SchemaCalls);

		connection.SchemaCalls = 0;
		for (int i = 0; i < 3; i++)
		{
			Assert.Equal(3, (await new NamedCommand(connection, "dbo." + output.Name).ExecuteOutputAsync<PostId>(Token)).Id);
		}

		Assert.Equal(1, connection.SchemaCalls);
	}

	// A refusal that is not "no such collection" (here an InvalidOperationException, as inside a transaction) is not kept: the call runs
	// without the metadata, and each call asks again.
	[Fact]
	public static async Task AFailedMetadataRead_LetsTheCallRun_AndIsAskedAgainEveryCall()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@id int output", "set @id = 3;");
		await using SqlConnection inner = await OpenAsync();
		var connection = new MetadataRefusedConnection(inner, new InvalidOperationException("refused"));

		for (int i = 0; i < 3; i++)
		{
			Assert.Equal(3, (await new NamedCommand(connection, "dbo." + procedure.Name).ExecuteOutputAsync<PostId>(Token)).Id);
		}

		Assert.Equal(3, connection.SchemaCalls);
	}

	// Every metadata read is refused with the given exception.
	sealed class MetadataRefusedConnection(SqlConnection inner, Exception refusal) : DbConnection
	{
		public SqlConnection Inner => inner;

		public int SchemaCalls { get; set; }

		[AllowNull]
		public override string ConnectionString { get => inner.ConnectionString; set { } }
		public override string Database => inner.Database;
		public override string DataSource => inner.DataSource;
		public override string ServerVersion => inner.ServerVersion;
		public override ConnectionState State => inner.State;
		public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => inner.CreateCommand();

		public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
		{
			SchemaCalls++;
			throw refusal;
		}
	}

	// The names are read from the real connection, so the wrapper counts only the metadata reads.
	sealed class NamedCommand(MetadataRefusedConnection connection, string procedure)
		: ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure)
			=> ProcedureSchemaNames.Get(((MetadataRefusedConnection)connection).Inner, procedure);

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
			=> ProcedureSchemaNames.GetAsync(((MetadataRefusedConnection)connection).Inner, procedure, cancellationToken);
	}
}
