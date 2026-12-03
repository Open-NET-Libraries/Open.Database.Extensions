using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A schema-qualified procedure's parameter names are read once per server and database and shared by every command and query of the library's own
// types, whatever connection or factory they run on. Everything else (an unqualified name, an empty answer, a connection that names no server or
// database, a command type of the user's own) stays with the source of its connections, as it always was. Reads are counted at the provider: each
// one is a GetSchema call on a connection. The tests run alone (see the collection) because they fill the process-wide tier, and each test uses a
// server name of its own.
[CollectionDefinition("Shared name tier", DisableParallelization = true)]
public sealed class SharedNameTierCollection;

[Collection("Shared name tier")]
[ExcludeFromCodeCoverage]
public static class NameCacheSharedTierTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	const int OrderId = 1; // a name to derive the parameter name from

	sealed class FakeServerError(string message = "rejected by the server") : DbException(message);

	// What a user's own command type answers for the parameter names of any procedure.
	sealed class CustomNamesCommand(DbConnection connection, string procedure)
		: ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure)
			=> ["@REGION"];

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
			=> new(["@REGION"]);
	}

	static void Run(NameServer.NameConnection connection, string procedure)
		=> new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
			.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQuery();

	static async Task RunAsync(NameServer.NameConnection connection, string procedure)
		=> await new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
			.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQueryAsync(Token);

	static async Task Run(NameServer.NameConnection connection, string procedure, bool async)
	{
		if (async)
		{
			await RunAsync(connection, procedure);
		}
		else
		{
			Run(connection, procedure);
		}
	}

	static string Unique() => ParameterNameHarness.NewProcedure();

	// A procedure name without a schema.
	static string Unqualified() => Unique()[("dbo.".Length)..];

	// ---- who shares ----

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ASchemaQualifiedName_IsReadOnce_ForTwoFreshConnections(bool async)
	{
		var server = NameServer.Create();
		string procedure = Unique();

		await Run(server.Connect(), procedure, async);
		await Run(server.Connect(), procedure, async);

		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static void AnUnqualifiedName_IsReadOnceForEachConnection()
	{
		var server = NameServer.Create();
		string procedure = Unique()[(Unique().IndexOf('.') + 1)..]; // names1, no schema

		Run(server.Connect(), procedure);
		Run(server.Connect(), procedure);
		NameServer.NameConnection same = server.Connect();
		Run(same, procedure);
		Run(same, procedure);

		Assert.Equal(3, server.Reads);
	}

	[Fact]
	public static void ASharedSet_ResolvesTheArgumentsOfEveryCommand()
	{
		var server = NameServer.Create();
		string procedure = Unique();
		NameServer.NameConnection first = server.Connect(), second = server.Connect();

		Run(first, procedure);
		Run(second, procedure);

		Assert.Equal(["@region"], first.Sent);
		Assert.Equal(["@region"], second.Sent);
	}

	[Fact]
	public static void AnEmptyAnswer_IsNotSharedButKeptByItsConnection()
	{
		var server = NameServer.Create();
		server.Names = [];
		string procedure = Unique();

		NameServer.NameConnection same = server.Connect();
		Run(same, procedure);
		Run(same, procedure);
		Assert.Equal(1, server.Reads);

		Run(server.Connect(), procedure);
		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[InlineData("", "db")]
	[InlineData(null, "db")]
	[InlineData("x", "")]
	[InlineData("x", null)]
	[InlineData("", "")]
	public static void AConnectionThatNamesNoServerOrDatabase_IsReadForEachConnection(string? dataSource, string? database)
	{
		var server = new NameServer(dataSource is "x" ? NameServer.Unique() : dataSource, database);
		string procedure = Unique();

		Run(server.Connect(), procedure);
		Run(server.Connect(), procedure);

		Assert.Equal(2, server.Reads);
	}

	[Fact]
	public static void ACommandOnAConnectionThatIsNotADbConnection_ShareNothing()
	{
		string procedure = Unique();

		for (int i = 0; i < 2; i++)
		{
			var probe = new ConnectionProbe(ConnectionState.Open);
			new ExpressiveCommand(probe.Connection, CommandType.StoredProcedure, procedure)
				.AddParam(value: 1, expression: "filter.Region")
				.ExecuteNonQuery();
		}

		AssertNothingSharedFor(procedure);
	}

	[Fact]
	public static void ACommandTypeOfTheUsersOwn_NeverGivesItsNamesToTheLibrarysCommands_AndNeverTakesTheirs()
	{
		var server = NameServer.Create();
		string procedure = Unique();

		NameServer.NameConnection mine = server.Connect();
		new CustomNamesCommand(mine, procedure).AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();
		Assert.Equal(["@REGION"], mine.Sent);
		Assert.Equal(0, server.Reads);

		NameServer.NameConnection plain = server.Connect();
		Run(plain, procedure);
		Assert.Equal(["@region"], plain.Sent);
		Assert.Equal(1, server.Reads);

		NameServer.NameConnection again = server.Connect();
		new CustomNamesCommand(again, procedure).AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();
		Assert.Equal(["@REGION"], again.Sent);
		Assert.Equal(1, server.Reads);

		// The library's own set was shared by the plain run; the user's was not.
		NameServer.NameConnection third = server.Connect();
		Run(third, procedure);
		Assert.Equal(["@region"], third.Sent);
		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static void ACommandTypeOfTheUsersOwn_WhoseNamesWereTakenFirst_DoesNotPoisonTheLibrarysCommands()
	{
		var server = NameServer.Create();
		string procedure = Unique();
		NameServer.NameConnection first = server.Connect();

		Run(first, procedure); // shared now

		NameServer.NameConnection mine = server.Connect();
		new CustomNamesCommand(mine, procedure).AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();

		Assert.Equal(["@region"], first.Sent);
		Assert.Equal(["@REGION"], mine.Sent);
		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static void AnotherServerOrDatabase_HasItsOwnEntry()
	{
		string name = NameServer.Unique();
		var first = new NameServer(name, "dbA") { Names = ["@region"] };
		var secondDatabase = new NameServer(name, "dbB") { Names = ["@REGION"] };
		var secondServer = new NameServer(name + "x", "dbA") { Names = ["@Region"] };
		string procedure = Unique();

		NameServer.NameConnection a = first.Connect(), b = secondDatabase.Connect(), c = secondServer.Connect();
		Run(a, procedure);
		Run(b, procedure);
		Run(c, procedure);
		Assert.Equal(["@region"], a.Sent);
		Assert.Equal(["@REGION"], b.Sent);
		Assert.Equal(["@Region"], c.Sent);

		// Each is shared on its own: another connection to it reads nothing, and the same server in another case is the same server.
		Run(first.Connect(), procedure);
		Run(secondDatabase.Connect(), procedure);
		Run(secondServer.Connect(), procedure);
		Assert.Equal(1, first.Reads);
		Assert.Equal(1, secondDatabase.Reads);
		Assert.Equal(1, secondServer.Reads);

		var upper = new NameServer(name.ToUpperInvariant(), "DBA") { Names = ["@never"] };
		Run(upper.Connect(), procedure);
		Assert.Equal(0, upper.Reads);
	}

	// ---- the bound ----

	[Fact]
	public static void PastTheBound_NewSetsGoToTheirConnection_AndNothingIsCleared()
	{
		ClearShared();
		try
		{
			var server = NameServer.Create();
			const int Bound = 1024;

			for (int i = 0; i < Bound; i++) Run(server.Connect(), "dbo.cap" + i);
			Assert.Equal(Bound, server.Reads);

			// The first 1024 are shared: no connection reads them again.
			for (int i = 0; i < Bound; i++) Run(server.Connect(), "dbo.cap" + i);
			Assert.Equal(Bound, server.Reads);

			// The 1025th is kept by the connection that read it, not shared.
			NameServer.NameConnection owner = server.Connect();
			Run(owner, "dbo.cap" + Bound);
			Assert.Equal(Bound + 1, server.Reads);
			Run(owner, "dbo.cap" + Bound);
			Assert.Equal(Bound + 1, server.Reads);
			Run(server.Connect(), "dbo.cap" + Bound);
			Assert.Equal(Bound + 2, server.Reads);

			// Nothing was cleared to make room.
			for (int i = 0; i < Bound; i++) Run(server.Connect(), "dbo.cap" + i);
			Assert.Equal(Bound + 2, server.Reads);
		}
		finally
		{
			ClearShared();
		}
	}

	// ---- forgetting ----

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ADbExceptionOnACallThatUsedTheSharedSet_RemovesItForEveryone(bool async)
	{
		var server = NameServer.Create();
		string procedure = Unique();

		await Run(server.Connect(), procedure, async);
		Assert.Equal(1, server.Reads);

		server.Failure = new FakeServerError();
		NameServer.NameConnection failing = server.Connect();
		if (async)
		{
			await Assert.ThrowsAsync<FakeServerError>(() => RunAsync(failing, procedure));
		}
		else
		{
			Assert.Throws<FakeServerError>(() => Run(failing, procedure));
		}

		Assert.Equal(1, server.Reads); // it used what was shared, and did not read

		server.Failure = null;
		await Run(server.Connect(), procedure, async);
		Assert.Equal(2, server.Reads);
		await Run(server.Connect(), procedure, async);
		Assert.Equal(2, server.Reads);
	}

	// ---- queries ----

	[Fact]
	public static async Task ADbNonQuery_OnAFreshConnectionForEachCall_ReadsOnce()
	{
		var server = NameServer.Create();
		server.Names = ["@order_id"];
		var write = DbNonQuery.Procedure(Unique());

		for (int i = 0; i < 3; i++)
		{
			await write.Using(server.Connect()).AddParam(OrderId).ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static async Task ADbNonQuery_InATransactionOnAFreshConnectionForEachCall_ReadsOnce()
	{
		var server = NameServer.Create();
		server.Names = ["@order_id"];
		var write = DbNonQuery.Procedure(Unique());

		for (int i = 0; i < 3; i++)
		{
			using DbTransaction transaction = server.Connect().BeginTransaction();
			await write.Using(transaction).AddParam(OrderId).ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static async Task ADbNonQuery_ReadsAQualifiedNameOnce_AndAnUnqualifiedNameForEachConnection()
	{
		var server = NameServer.Create();
		server.Names = ["@order_id"];
		string qualified = Unique();
		string unqualified = qualified[(qualified.IndexOf('.') + 1)..];
		var shared = DbNonQuery.Procedure(qualified);
		var own = DbNonQuery.Procedure(unqualified);

		for (int i = 0; i < 3; i++)
		{
			await shared.Using(server.Connect()).AddParam(OrderId).ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(1, server.Reads);

		for (int i = 0; i < 3; i++)
		{
			await own.Using(server.Connect()).AddParam(OrderId).ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(4, server.Reads);
	}

	// ---- what is in the shared tier ----

	static void AssertNothingSharedFor(string procedure)
		=> Assert.DoesNotContain(ProcedureParameterNames.Shared.ByProcedure.Keys, key => key.Procedure == procedure);

	static void ClearShared()
		=> ProcedureParameterNames.Shared.ByProcedure.Clear();
}
