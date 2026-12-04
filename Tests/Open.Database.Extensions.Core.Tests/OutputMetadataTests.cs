using Open.Database.Extensions.Benchmarks;
using System.ComponentModel.DataAnnotations.Schema;
using System.Data.Common;

#nullable enable

namespace Open.Database.Extensions.Tests;

// What a call with output parameters does with the procedure's metadata, on a fake provider whose schema collection the test controls:
// when it is asked (only for a call that reads an output parameter of a procedure with known names), what is kept and what is not,
// how the rows are read, and that a failed read never fails a call. The same checks against SQL Server are in OutputMetadataLocalDbTests.
[ExcludeFromCodeCoverage]
public static class OutputMetadataTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	public sealed record Whole(int Total);

	public sealed record Scaled([property: Column(TypeName = "decimal(10,2)")] decimal Total);

	public sealed record Both(int Total, int Other);

	// ---- the provider ------------------------------------------------------------

	sealed class MetaConnection : DbConnection
	{
		public DataTable? Table { get; set; }

		public Exception? Failure { get; set; }

		public int SchemaCalls { get; private set; }

		public int Executed { get; set; }

		[AllowNull]
		public override string ConnectionString { get; set; } = "meta";
		public override string Database => "meta";
		// A server name of its own: names of a procedure with a schema are shared by server
		// and database.
		public override string DataSource { get; } = NameServer.Unique();
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Close() { }
		public override void Open() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => new MetaCommand(this);

		public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
		{
			SchemaCalls++;
			if (Failure is not null) throw Failure;
			return Table ?? throw new NotSupportedException();
		}
	}

	sealed class MetaCommand(MetaConnection connection) : DbCommand
	{
		readonly BenchParameterCollection _parameters = [];

		[AllowNull]
		public override string CommandText { get; set; } = "";
		public override int CommandTimeout { get; set; }
		public override CommandType CommandType { get; set; }
		public override bool DesignTimeVisible { get; set; }
		public override UpdateRowSource UpdatedRowSource { get; set; }
		protected override DbConnection? DbConnection { get => connection; set { } }
		protected override DbParameterCollection DbParameterCollection => _parameters;
		protected override DbTransaction? DbTransaction { get; set; }
		public override void Cancel() { }
		public override void Prepare() { }
		public override object? ExecuteScalar() => throw new NotSupportedException();
		protected override DbParameter CreateDbParameter() => new MetaParameter();
		protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => throw new NotSupportedException();

		public override int ExecuteNonQuery()
		{
			connection.Executed++;
			foreach (DbParameter p in _parameters)
			{
				if (p.Direction != ParameterDirection.Input) p.Value = p.DbType == DbType.Decimal ? 1.5m : 1;
			}

			return 1;
		}
	}

	sealed class MetaParameter : DbParameter
	{
		public override DbType DbType { get; set; }
		public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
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

	// Names from the call, so the connection counts only the metadata reads.
	sealed class NamedCommand(DbConnection connection, string procedure, params string[] names)
		: ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure) => [.. names];

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken) => new([.. names]);
	}

	sealed class OnePool(DbConnection connection) : IDbConnectionPool<DbConnection>
	{
		public DbConnection Take() => connection;

		IDbConnection IDbConnectionPool.Take() => connection;

		public void Give(IDbConnection connection) { }
	}

	sealed class NamedPooledCommand(IDbConnectionPool<DbConnection> pool, string procedure, params string[] names)
		: ExpressiveDbCommand(pool, CommandType.StoredProcedure, procedure)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure) => [.. names];

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken) => new([.. names]);
	}

	// The columns of the collection that matter. A row: schema, ordinal, mode, name, scale.
	static DataTable Table(params (string Schema, int Ordinal, string? Mode, string Name, object? Scale)[] rows)
	{
		DataTable table = ProcedureParametersTable.Create();
		table.Columns.Add(
			ProcedureSchemaNames.ParameterModeColumn,
			typeof(string));
		table.Columns.Add(
			ProcedureSchemaNames.NumericScaleColumn,
			typeof(object));
		foreach ((string schema, int ordinal, string? mode, string name, object? scale) in rows)
		{
			table.Rows.Add(
				schema, "proc", ordinal, name,
				mode ?? (object)DBNull.Value, scale ?? DBNull.Value);
		}

		return table;
	}

	static DataTable One(string mode, object? scale = null, string name = "@total")
		=> Table(("dbo", 1, mode, name, scale));

	static string Proc() => ParameterNameHarness.NewProcedure();

	static MetaConnection With(DataTable? table, Exception? failure = null)
		=> new() { Table = table, Failure = failure };

	static ValueTask<Whole> Total(MetaConnection connection, string procedure, params string[] names)
		=> new NamedCommand(connection, procedure, names).ExecuteOutputAsync<Whole>(Token);

	// ---- when the metadata is asked ----------------------------------------------

	[Fact]
	public static async Task AnInputParameter_ThrowsBeforeTheRun_ForgetsTheEntry_AndTheNextCallReadsAgain()
	{
		MetaConnection connection = With(One("IN"));
		string procedure = Proc();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await Total(connection, procedure, "@total"));

		Assert.Contains("Whole.Total reads '@total' of " + procedure, ex.Message);
		Assert.Contains("reports that parameter as an input parameter (mode IN), so the call would be refused", ex.Message);
		Assert.Contains("Declare the parameter OUTPUT in the procedure, or remove the member. If the procedure was changed since it was first called, call again.", ex.Message);
		Assert.Equal(0, connection.Executed);
		Assert.Equal(1, connection.SchemaCalls);

		// The procedure was changed: the failed call forgot the entry, so this one reads again and passes.
		connection.Table = One("INOUT");
		Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);
		Assert.Equal(2, connection.SchemaCalls);
		Assert.Equal(1, connection.Executed);
	}

	[Fact]
	public static async Task TheMetadataIsReadOnce_ForAnyNumberOfCalls()
	{
		MetaConnection connection = With(One("INOUT"));
		string procedure = Proc();

		for (int i = 0; i < 5; i++) Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);

		Assert.Equal(1, connection.SchemaCalls);
		Assert.Equal(5, connection.Executed);
	}

	[Theory]
	[InlineData(3, true)]
	[InlineData(4, true)]
	[InlineData(2, false)]
	[InlineData(1, false)]
	[InlineData(0, false)]
	public static async Task ADecimalScaleLowerThanTheProcedures_Throws_AndEqualOrHigherPasses(int procedureScale, bool throws)
	{
		MetaConnection connection = With(One("INOUT", procedureScale));
		var command = new NamedCommand(connection, Proc(), "@total");

		if (!throws)
		{
			Assert.Equal(1.5m, (await command.ExecuteOutputAsync<Scaled>(Token)).Total);
			return;
		}

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await command.ExecuteOutputAsync<Scaled>(Token));
		Assert.Contains("Scaled.Total has the scale 2, but '@total' of ", ex.Message);
		Assert.Contains($"has the scale {procedureScale}, so the value would be rounded to 2 decimal places", ex.Message);
		Assert.Contains($"Declare the member as [Column(TypeName = \"decimal(10,{procedureScale})\")] or higher, or declare the parameter in the procedure with the scale 2.", ex.Message);
		Assert.Equal(0, connection.Executed);
	}

	[Fact]
	public static async Task ANamedDecimal_IsCheckedLikeAModelMember()
	{
		MetaConnection connection = With(One("INOUT", 3));
		string procedure = Proc();

		var generic = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedCommand(connection, procedure, "@total").ExecuteOutputAsync<decimal>("total", 10, 2, Token));
		Assert.Contains("The output parameter 'total' has the scale 2, but '@total' of ", generic.Message);
		Assert.Contains("Pass a scale of 3 or more", generic.Message);

		var compiled = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedCommand(connection, procedure, "@total").ExecuteOutputDecimalAsync("total", 10, 2, Token));
		Assert.Contains("has the scale 3", compiled.Message);
		Assert.Equal(0, connection.Executed);

		Assert.Equal(1.5m, await new NamedCommand(connection, procedure, "@total").ExecuteOutputAsync<decimal>("total", 10, 3, Token));
		Assert.Equal(1.5m, await new NamedCommand(connection, procedure, "@total").ExecuteOutputDecimalAsync("total", 12, 4, Token));
	}

	[Fact]
	public static async Task ANamedOutput_OnAnInputParameter_Throws()
	{
		MetaConnection connection = With(One("IN"));

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedCommand(connection, Proc(), "@total").ExecuteOutputAsync<int>("total", Token));

		Assert.Contains("The output parameter 'total' reads '@total'", ex.Message);
		Assert.Contains("an input parameter (mode IN)", ex.Message);
	}

	// A value given to the parameter makes the member an InputOutput: the check covers it.
	[Fact]
	public static async Task AnInputOutputMember_OnAnInputParameter_Throws()
	{
		MetaConnection connection = With(One("IN"));

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedCommand(connection, Proc(), "@total").AddParam("total", 5).ExecuteOutputAsync<Whole>(Token));

		Assert.Contains("an input parameter (mode IN)", ex.Message);
		Assert.Equal(0, connection.Executed);
	}

	// Each member is checked against its own parameter, in the order of the procedure's declaration, not of the rows.
	[Fact]
	public static async Task EachMemberIsCheckedAgainstItsOwnParameter()
	{
		MetaConnection connection = With(Table(
			("dbo", 2, "IN", "@other", null),
			("dbo", 1, "INOUT", "@total", 0)));

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedCommand(connection, Proc(), "@total", "@other").ExecuteOutputAsync<Both>(Token));

		Assert.Contains("Both.Other reads '@other'", ex.Message);
	}

	// ---- when it is not asked ----------------------------------------------------

	// The call that takes its connection from a pool is a second call site of the run: it asks too, once, and checks before the run.
	[Fact]
	public static async Task ACallOnAPooledConnection_AsksOnce_AndChecksBeforeTheRun()
	{
		MetaConnection connection = With(One("IN"));
		string procedure = Proc();
		var pool = new OnePool(connection);

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedPooledCommand(pool, procedure, "@total").ExecuteOutputAsync<Whole>(Token));

		Assert.Contains("an input parameter (mode IN)", ex.Message);
		Assert.Equal(0, connection.Executed);
		Assert.Equal(1, connection.SchemaCalls);

		// The failed check forgot the entry; once the procedure passes, one read serves any number of calls.
		connection.Table = One("INOUT");
		for (int i = 0; i < 3; i++)
		{
			Assert.Equal(1, (await new NamedPooledCommand(pool, procedure, "@total").ExecuteOutputAsync<Whole>(Token)).Total);
		}

		Assert.Equal(2, connection.SchemaCalls);
		Assert.Equal(3, connection.Executed);
	}

	[Fact]
	public static async Task ACallWithoutOutputs_NeverAsks()
	{
		MetaConnection connection = With(One("IN"));
		var command = new NamedCommand(connection, Proc(), "@total");

		await command.AddParam("total", 5).ExecuteNonQueryAsync(Token);

		Assert.Equal(0, connection.SchemaCalls);
		Assert.Equal(1, connection.Executed);
	}

	[Fact]
	public static async Task ACallThatReadsOnlyTheReturnCode_NeverAsks()
	{
		MetaConnection connection = With(One("IN"));

		int code = await new NamedCommand(connection, Proc(), "@total").AddParam("total", 5).ExecuteReturnAsync<int>(Token);

		Assert.Equal(1, code);
		Assert.Equal(0, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ATextCommandsMarker_NeverAsks()
	{
		MetaConnection connection = With(One("IN"));

		Whole whole = await new ExpressiveDbCommand(connection, CommandType.Text, "exec dbo.p @total output").ExecuteOutputAsync<Whole>(Token);

		Assert.Equal(1, whole.Total);
		Assert.Equal(0, connection.SchemaCalls);
	}

	// A provider that reports no names: nothing to match rows to, so only the names' own read is made.
	[Fact]
	public static async Task AProcedureWhoseNamesAreNotKnown_NeverAsks()
	{
		MetaConnection connection = With(null);

		Whole whole = await new ExpressiveDbCommand(connection, CommandType.StoredProcedure, Proc()).ExecuteOutputAsync<Whole>(Token);

		Assert.Equal(1, whole.Total);
		Assert.Equal(1, connection.SchemaCalls);
	}

	// ---- metadata is optional: a failed read never fails a call ---------------------

	[Fact]
	public static async Task AProviderWithoutTheCollection_IsNotAskedAgain()
	{
		MetaConnection connection = With(null);
		string procedure = Proc();

		for (int i = 0; i < 3; i++) Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);

		Assert.Equal(1, connection.SchemaCalls);
		Assert.Equal(3, connection.Executed);
	}

	[Fact]
	public static async Task AnArgumentException_IsTheSameAsNoCollection()
	{
		MetaConnection connection = With(One("IN"), new ArgumentException("no such collection"));
		string procedure = Proc();

		for (int i = 0; i < 3; i++) Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);

		Assert.Equal(1, connection.SchemaCalls);
	}

	// A refusal such as one inside a pending transaction: the call runs and nothing is kept, so every call asks (accepted cost).
	[Fact]
	public static async Task AnyOtherFailure_LetsTheCallRun_NothingIsKept_AndTheNextCallAsks()
	{
		MetaConnection connection = With(One("IN"), new InvalidOperationException("refused"));
		string procedure = Proc();

		for (int i = 0; i < 3; i++) Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);

		Assert.Equal(3, connection.SchemaCalls);
		Assert.Equal(3, connection.Executed);

		// The refusal is over: the next call asks, and the answer is checked.
		connection.Failure = null;
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await Total(connection, procedure, "@total"));
		Assert.Equal(4, connection.SchemaCalls);
		Assert.Equal(3, connection.Executed);
	}

	[Fact]
	public static async Task ACancellation_IsThrown_NothingRuns_AndNothingIsKept()
	{
		MetaConnection connection = With(One("INOUT"), new OperationCanceledException());
		string procedure = Proc();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await Total(connection, procedure, "@total"));
		Assert.Equal(0, connection.Executed);

		connection.Failure = null;
		Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);
		Assert.Equal(2, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ARefusedCall_ThatIsNotACancellation_WhileTheTokenIsCanceled_IsThrownWithTheProcedure()
	{
		using var source = new CancellationTokenSource();
		var connection = new CancelingConnection(source);
		string procedure = Proc();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await new NamedCommand(connection, procedure, "@total").ExecuteOutputAsync<Whole>(source.Token));

		Assert.Equal(procedure, ex.Data["Procedure"]);
		Assert.Equal(0, connection.Executed);
	}

	// Cancels the call's token while the metadata is read and fails the read with something that is not a cancellation.
	sealed class CancelingConnection(CancellationTokenSource source) : DbConnection
	{
		readonly MetaConnection _inner = new();

		public int Executed => _inner.Executed;

		[AllowNull]
		public override string ConnectionString { get; set; } = "cancel";
		public override string Database => "cancel";
		public override string DataSource { get; } = NameServer.Unique();
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Close() { }
		public override void Open() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => _inner.CreateCommand();

		public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
		{
			source.Cancel();
			throw new InvalidOperationException("failed while canceled");
		}
	}

	// ---- one name in two schemas, and a name the lookup cannot restrict -------------

	[Fact]
	public static async Task TwoSchemasWithoutOneGiven_AreNotKnown_AndNoRowOfTheOtherThrows()
	{
		MetaConnection connection = With(Table(
			("dbo", 1, "INOUT", "@total", 2),
			("other", 1, "IN", "@total", 2)));
		string procedure = "procedure_" + Guid.NewGuid().ToString("N");

		for (int i = 0; i < 2; i++) Assert.Equal(1, (await Total(connection, procedure, "@total")).Total);

		Assert.Equal(1, connection.SchemaCalls);
	}

	[Fact]
	public static async Task ANameWithADatabasePart_IsNotAskedForRows_AndRunsWithoutThem()
	{
		MetaConnection connection = With(One("IN"));

		Assert.Equal(1, (await Total(connection, "other.dbo.p", "@total")).Total);

		Assert.Equal(0, connection.SchemaCalls);
	}

	// ---- how the rows are read ---------------------------------------------------------

	static async Task<ParameterMetadata> Read(DataTable table, params string[] names)
	{
		var set = new NameSet([.. names]);
		await ProcedureParameterMetadata.EnsureAsync(With(table), "dbo.p", set, Token);
		return set.Metadata!;
	}

	[Fact]
	public static async Task OnlyTheExactModeIN_IsModeIn()
	{
		ParameterMetadata metadata = await Read(
			Table(
				("dbo", 1, "IN", "@a", null),
				("dbo", 2, "INOUT", "@b", null),
				("dbo", 3, "OUT", "@c", null),
				("dbo", 4, "in", "@d", null),
				("dbo", 5, "IN ", "@e", null),
				("dbo", 6, null, "@f", null)),
			"@a", "@b", "@c", "@d", "@e", "@f");

		Assert.Equal("YNNNNN", string.Concat(Enumerable.Range(0, 6).Select(i => metadata.IsModeIn(i) ? 'Y' : 'N')));
	}

	[Fact]
	public static async Task TheScale_IsTakenWhenItIsAWholeNumberAtLeastZero()
	{
		ParameterMetadata metadata = await Read(
			Table(
				("dbo", 1, "IN", "@a", 4),
				("dbo", 2, "IN", "@b", null),
				("dbo", 3, "IN", "@c", -1),
				("dbo", 4, "IN", "@d", "not a number"),
				("dbo", 5, "IN", "@e", "3"),
				("dbo", 6, "IN", "@f", 0)),
			"@a", "@b", "@c", "@d", "@e", "@f");

		Assert.Equal(new[] { 4, ParameterMetadata.NoScale, ParameterMetadata.NoScale, ParameterMetadata.NoScale, 3, 0 }, Enumerable.Range(0, 6).Select(metadata.Scale));
	}

	// Rows are matched to names by name (ignoring case and a leading @), never by position; the first row of a name wins; the row of
	// ordinal 0 is the return value and never a parameter.
	[Fact]
	public static async Task RowsAreMatchedByName_TheFirstRowWins_AndOrdinalZeroIsSkipped()
	{
		ParameterMetadata metadata = await Read(
			Table(
				("dbo", 0, "IN", "@total", 9),
				("dbo", 2, "INOUT", "TOTAL", 5),
				("dbo", 1, "IN", "@Other", 1),
				("dbo", 3, "IN", "@total", 7),
				("dbo", 4, "IN", "@unknown", 3)),
			"@other", "@total");

		Assert.True(metadata.IsModeIn(0));
		Assert.Equal(1, metadata.Scale(0));
		Assert.False(metadata.IsModeIn(1));
		Assert.Equal(5, metadata.Scale(1));
	}

	[Fact]
	public static async Task AParameterWithNoRow_IsNotModeInAndHasNoScale()
	{
		ParameterMetadata metadata = await Read(One("IN"), "@total", "@missing");

		Assert.True(metadata.IsModeIn(0));
		Assert.False(metadata.IsModeIn(1));
		Assert.Equal(ParameterMetadata.NoScale, metadata.Scale(1));
	}

	[Fact]
	public static async Task AMissingScaleColumn_StillGivesTheMode_AndAMissingModeColumn_StillGivesTheScale()
	{
		DataTable noScale = One("IN");
		noScale.Columns.Remove(ProcedureSchemaNames.NumericScaleColumn);
		ParameterMetadata mode = await Read(noScale, "@total");
		Assert.True(mode.IsKnown);
		Assert.True(mode.IsModeIn(0));
		Assert.Equal(ParameterMetadata.NoScale, mode.Scale(0));

		DataTable noMode = One("IN", 3);
		noMode.Columns.Remove(ProcedureSchemaNames.ParameterModeColumn);
		ParameterMetadata scale = await Read(noMode, "@total");
		Assert.True(scale.IsKnown);
		Assert.False(scale.IsModeIn(0));
		Assert.Equal(3, scale.Scale(0));
	}

	[Fact]
	public static async Task AMissingOrdinalColumn_MatchesByNameOnly()
	{
		DataTable table = One("IN", 2);
		table.Columns.Remove(ProcedureSchemaNames.OrdinalPositionColumn);

		ParameterMetadata metadata = await Read(table, "@total");

		Assert.True(metadata.IsModeIn(0));
	}

	[Fact]
	public static async Task NothingUsable_IsUnknown_AndKept()
	{
		DataTable noMode = One("IN", 3);
		noMode.Columns.Remove(ProcedureSchemaNames.ParameterModeColumn);
		noMode.Columns.Remove(ProcedureSchemaNames.NumericScaleColumn);
		DataTable noName = One("IN", 3);
		noName.Columns.Remove(ProcedureSchemaNames.ParameterNameColumn);

		Assert.Same(ParameterMetadata.Unknown, await Read(noMode, "@total"));
		Assert.Same(ParameterMetadata.Unknown, await Read(noName, "@total"));
		Assert.Same(ParameterMetadata.Unknown, await Read(Table(), "@total"));
		Assert.Same(ParameterMetadata.Unknown, await Read(One("IN", 3, "@somethingelse"), "@total"));
		Assert.Same(ParameterMetadata.Unknown, await Read(Table(("dbo", 0, "OUT", "@total", null)), "@total"));
	}

	[Fact]
	public static async Task ANameTheLookupCannotRestrict_IsUnknown_WithoutAskingTheProvider()
	{
		MetaConnection connection = With(One("IN"));
		var set = new NameSet(["@total"]);

		await ProcedureParameterMetadata.EnsureAsync(connection, "db.dbo.p", set, Token);

		Assert.Same(ParameterMetadata.Unknown, set.Metadata);
		Assert.Equal(0, connection.SchemaCalls);
	}

	[Fact]
	public static async Task AConnectionThatIsNotADbConnection_IsUnknown_AndKept()
	{
		var set = new NameSet(["@total"]);

		await ProcedureParameterMetadata.EnsureAsync(Substitute.For<IDbConnection>(), "dbo.p", set, Token);

		Assert.Same(ParameterMetadata.Unknown, set.Metadata);
	}

	[Fact]
	public static async Task TheFirstAnswerKept_IsTheOneThatStays()
	{
		var set = new NameSet(["@total"]);
		await ProcedureParameterMetadata.EnsureAsync(With(One("IN")), "dbo.p", set, Token);
		ParameterMetadata first = set.Metadata!;

		set.KeepMetadata(ParameterMetadata.Unknown);
		await ProcedureParameterMetadata.EnsureAsync(With(One("INOUT")), "dbo.p", set, Token);

		Assert.Same(first, set.Metadata);
		Assert.True(first.IsModeIn(0));
	}

	[Fact]
	public static async Task TwoCallsThatBothAsk_KeepOneAnswer()
	{
		var set = new NameSet(["@total"]);
		MetaConnection connection = With(One("IN"));

		await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(async () => await ProcedureParameterMetadata.EnsureAsync(connection, "dbo.p", set, Token), Token)));

		ParameterMetadata kept = set.Metadata!;
		await ProcedureParameterMetadata.EnsureAsync(connection, "dbo.p", set, Token);
		Assert.Same(kept, set.Metadata);
		Assert.True(kept.IsModeIn(0));
	}
}
