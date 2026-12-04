using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A schema-qualified procedure's parameter names are read once per server and database and
// shared by every command and query of the library's own types, whatever connection or factory
// they run on. Everything else (an unqualified name, an empty answer, a connection that names no
// server or database, a command type of the user's own) stays with the source of its
// connections, as it always was. Reads are counted at the provider: each one is a GetSchema call
// on a connection.
//
// Every test that reads or writes ProcedureParameterNames.Shared is in this collection. A
// collection that disables parallelization runs after the parallel ones, one test at a time, so
// no test runs while the bound test has the process-wide tier full or cleared. Each test uses a
// server name of its own (NameServer.Unique), so what another test shared is never found.
// Tests in other collections: the fakes that read a qualified name give themselves a server
// name of their own too; the others keep a fixed server name and use names without a schema,
// names unique to them, or command types of their own, whose names are never shared.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class SharedNameTierCollection
{
	/// <summary>The name of the collection.</summary>
	public const string Name
		= "Shared name tier";
}

[Collection(SharedNameTierCollection.Name)]
[ExcludeFromCodeCoverage]
public static class NameCacheSharedTierTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	const int OrderId = 1; // a name to derive the parameter name from

	// The most procedures the shared tier holds: the library's own bound.
	const int Bound = ProcedureParameterNames.MaxProcedures;

	// What a user's own command type answers for the parameter names of any procedure: the
	// same argument matches it as matches the server's names, under another spelling.
	sealed class CustomNamesCommand(DbConnection connection, string procedure)
		: ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(
			DbConnection connection,
			string procedure)
			=> ["@REGION"];

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(
			DbConnection connection,
			string procedure,
			CancellationToken cancellationToken)
			=> new(["@REGION"]);
	}

	static void RunSync(NameServer.NameConnection connection, string procedure)
		=> new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
			.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQuery();

	static Task RunAsync(NameServer.NameConnection connection, string procedure)
		=> new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
			.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQueryAsync(Token)
			.AsTask();

	static void RunCustom(NameServer.NameConnection connection, string procedure)
		=> new CustomNamesCommand(connection, procedure)
			.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQuery();

	// The same run as RunSync, as a task: it completes at once, or throws as RunSync does.
	static Task RunSyncAsTask(NameServer.NameConnection connection, string procedure)
	{
		RunSync(connection, procedure);
		return Task.CompletedTask;
	}

	static string Unique()
		=> ParameterNameHarness.NewProcedure();

	// A procedure name without a schema.
	static string Unqualified()
		=> Unique()["dbo.".Length..];

	// ---- who shares ----

	static async Task AssertReadOnceForTwoFreshConnections(
		Func<NameServer.NameConnection, string, Task> run)
	{
		var server = NameServer.Create();
		string procedure = Unique();

		await run(server.Connect(), procedure);
		await run(server.Connect(), procedure);

		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static Task ASchemaQualifiedName_IsReadOnce_ForTwoFreshConnections_OnTheSyncPath()
		=> AssertReadOnceForTwoFreshConnections(RunSyncAsTask);

	[Fact]
	public static Task ASchemaQualifiedName_IsReadOnce_ForTwoFreshConnections_OnTheAsyncPath()
		=> AssertReadOnceForTwoFreshConnections(RunAsync);

	[Fact]
	public static void AnUnqualifiedName_IsReadOnceForEachConnection()
	{
		var server = NameServer.Create();
		string procedure = Unqualified();

		RunSync(server.Connect(), procedure);
		RunSync(server.Connect(), procedure);
		NameServer.NameConnection same = server.Connect();
		RunSync(same, procedure);
		RunSync(same, procedure);

		Assert.Equal(3, server.Reads);
	}

	// The brackets are not what makes a name shared: the schema is.
	[Fact]
	public static void ABracketedSchemaQualifiedName_IsReadOnce_ForTwoFreshConnections()
	{
		var server = NameServer.Create();
		string procedure = "[dbo].[" + Unqualified() + "]";

		RunSync(server.Connect(), procedure);
		RunSync(server.Connect(), procedure);

		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static void ASharedSet_ResolvesTheArgumentsOfEveryCommand()
	{
		var server = NameServer.Create();
		string procedure = Unique();
		NameServer.NameConnection first = server.Connect(), second = server.Connect();

		RunSync(first, procedure);
		RunSync(second, procedure);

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
		RunSync(same, procedure);
		RunSync(same, procedure);
		Assert.Equal(1, server.Reads);

		RunSync(server.Connect(), procedure);
		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[InlineData("", "db")]
	[InlineData(null, "db")]
	[InlineData("x", "")]
	[InlineData("x", null)]
	[InlineData("", "")]
	public static void AConnectionThatNamesNoServerOrDatabase_IsReadForEachConnection(
		string? dataSource,
		string? database)
	{
		// "x" stands for a server name of its own.
		var server = new NameServer(
			dataSource is "x" ? NameServer.Unique() : dataSource,
			database);
		string procedure = Unique();

		RunSync(server.Connect(), procedure);
		RunSync(server.Connect(), procedure);

		Assert.Equal(2, server.Reads);
		AssertNothingSharedFor(procedure);
	}

	// A library command on a connection that is not a DbConnection never reads: there is no
	// schema lookup to ask. What it sends is the argument as written, and nothing is shared.
	[Fact]
	public static void ANonDbConnection_SendsTheNameAsWritten_AndSharesNothing()
	{
		string procedure = Unique();

		for (int i = 0; i < 2; i++)
		{
			var probe = new ConnectionProbe(ConnectionState.Open);
			new ExpressiveCommand(probe.Connection, CommandType.StoredProcedure, procedure)
				.AddParam(value: 1, expression: "filter.Region")
				.ExecuteNonQuery();
			Assert.Equal(["Region"], probe.Parameters.Select(p => p.ParameterName));
		}

		AssertNothingSharedFor(procedure);
	}

	// What a connection that is not a DbConnection (no server name) or that reports no database
	// looks like to the tier: a key with an empty server or database is never shared, whatever
	// the answer.
	[Theory]
	[InlineData("", "db")]
	[InlineData("server", "")]
	[InlineData("", "")]
	public static void AKeyWithNoServerOrDatabase_IsNeverShared(string server, string database)
	{
		string procedure = Unique();
		var key = new ProcedureKey(server, database, procedure, typeof(object));
		var source = new object();

		NameSet kept = ProcedureParameterNames.RememberShared(source, key, ["@region"]);

		AssertNothingSharedFor(procedure);
		Assert.Same(kept, ProcedureParameterNames.FindShared(source, key));
		Assert.Null(ProcedureParameterNames.FindShared(new object(), key));
	}

	// ---- a command type of the user's own ----

	// The user's command type runs first on a connection, then the library's on the same
	// connection (so the same source): the library's reads its own names.
	static void AssertTheLibraryDoesNotTakeTheUsersNames(NameServer server, string procedure)
	{
		NameServer.NameConnection source = server.Connect();

		RunCustom(source, procedure);
		Assert.Equal(["@REGION"], source.Sent);
		Assert.Equal(0, server.Reads);
		AssertNothingSharedFor(procedure);

		RunSync(source, procedure);
		Assert.Equal(["@region"], source.Sent);
		Assert.Equal(1, server.Reads);

		// Each keeps its own from then on.
		RunCustom(source, procedure);
		Assert.Equal(["@REGION"], source.Sent);
		RunSync(source, procedure);
		Assert.Equal(["@region"], source.Sent);
		Assert.Equal(1, server.Reads);
	}

	// The library's command runs first, then the user's on the same connection: the user's
	// answers its own names, as its override says.
	static void AssertTheUserDoesNotTakeTheLibrarysNames(NameServer server, string procedure)
	{
		NameServer.NameConnection source = server.Connect();

		RunSync(source, procedure);
		Assert.Equal(["@region"], source.Sent);
		Assert.Equal(1, server.Reads);

		RunCustom(source, procedure);
		Assert.Equal(["@REGION"], source.Sent);
		Assert.Equal(1, server.Reads);

		RunSync(source, procedure);
		Assert.Equal(["@region"], source.Sent);
		Assert.Equal(1, server.Reads);
	}

	// Fills the shared tier to its bound with procedures of another server.
	static void FillSharedTier()
	{
		ClearShared();
		var other = NameServer.Create();
		for (int i = 0; i < Bound; i++) RunSync(other.Connect(), "dbo.fill" + i);
		Assert.Equal(Bound, ProcedureParameterNames.Shared.ByProcedure.Count);
	}

	[Fact]
	public static void UsersCommandFirst_LibraryReadsItsOwn_Unqualified()
		=> AssertTheLibraryDoesNotTakeTheUsersNames(NameServer.Create(), Unqualified());

	[Fact]
	public static void UsersCommandFirst_LibraryReadsItsOwn_Qualified()
		=> AssertTheLibraryDoesNotTakeTheUsersNames(NameServer.Create(), Unique());

	[Fact]
	public static void UsersCommandFirst_LibraryReadsItsOwn_QualifiedWhileSharedIsFull()
	{
		FillSharedTier();
		try
		{
			AssertTheLibraryDoesNotTakeTheUsersNames(NameServer.Create(), Unique());
		}
		finally
		{
			ClearShared();
		}
	}

	[Fact]
	public static void LibraryCommandFirst_UserKeepsItsOwn_Unqualified()
		=> AssertTheUserDoesNotTakeTheLibrarysNames(NameServer.Create(), Unqualified());

	[Fact]
	public static void LibraryCommandFirst_UserKeepsItsOwn_Qualified()
		=> AssertTheUserDoesNotTakeTheLibrarysNames(NameServer.Create(), Unique());

	[Fact]
	public static void LibraryCommandFirst_UserKeepsItsOwn_QualifiedWhileSharedIsFull()
	{
		FillSharedTier();
		try
		{
			AssertTheUserDoesNotTakeTheLibrarysNames(NameServer.Create(), Unique());
		}
		finally
		{
			ClearShared();
		}
	}

	// ---- other servers and databases ----

	[Fact]
	public static void AnotherServerOrDatabase_HasItsOwnEntry()
	{
		string name = NameServer.Unique();
		var first = new NameServer(name, "dbA") { Names = ["@region"] };
		var secondDatabase = new NameServer(name, "dbB") { Names = ["@REGION"] };
		var secondServer = new NameServer(name + "x", "dbA") { Names = ["@Region"] };
		string procedure = Unique();

		NameServer.NameConnection a = first.Connect();
		NameServer.NameConnection b = secondDatabase.Connect();
		NameServer.NameConnection c = secondServer.Connect();
		RunSync(a, procedure);
		RunSync(b, procedure);
		RunSync(c, procedure);
		Assert.Equal(["@region"], a.Sent);
		Assert.Equal(["@REGION"], b.Sent);
		Assert.Equal(["@Region"], c.Sent);

		// Each is shared on its own: another connection to it reads nothing, and the same
		// server in another case is the same server.
		RunSync(first.Connect(), procedure);
		RunSync(secondDatabase.Connect(), procedure);
		RunSync(secondServer.Connect(), procedure);
		Assert.Equal(1, first.Reads);
		Assert.Equal(1, secondDatabase.Reads);
		Assert.Equal(1, secondServer.Reads);

		var upper = new NameServer(name.ToUpperInvariant(), "DBA") { Names = ["@never"] };
		RunSync(upper.Connect(), procedure);
		Assert.Equal(0, upper.Reads);
	}

	// ---- the kind of provider ----

	// Two connection classes can report the same server and database (a test container, a
	// provider behind a proxy): their answers are not told apart by those, so they are by class.
	[Fact]
	public static void TwoKindsOfProvider_WithTheSameServerAndDatabase_ShareNothing()
	{
		var server = NameServer.Create();
		string procedure = Unique();

		RunSync(server.Connect(), procedure);
		RunSync(server.Connect(), procedure);
		Assert.Equal(1, server.Reads); // one kind: shared

		RunSync(server.ConnectOtherKind(), procedure);
		Assert.Equal(2, server.Reads); // the other kind: its own entry
		RunSync(server.ConnectOtherKind(), procedure);
		RunSync(server.Connect(), procedure);
		Assert.Equal(2, server.Reads);
	}

	// ---- the bound ----

	[Fact]
	public static void PastTheBound_NewSetsGoToTheirConnection_AndNothingIsCleared()
	{
		ClearShared();
		try
		{
			var server = NameServer.Create();

			for (int i = 0; i < Bound; i++) RunSync(server.Connect(), "dbo.cap" + i);
			Assert.Equal(Bound, server.Reads);

			// The first ones, up to the bound, are shared: no connection reads them again.
			for (int i = 0; i < Bound; i++) RunSync(server.Connect(), "dbo.cap" + i);
			Assert.Equal(Bound, server.Reads);

			// The 1025th is kept by the connection that read it, not shared.
			NameServer.NameConnection owner = server.Connect();
			RunSync(owner, "dbo.cap" + Bound);
			Assert.Equal(Bound + 1, server.Reads);
			RunSync(owner, "dbo.cap" + Bound);
			Assert.Equal(Bound + 1, server.Reads);
			RunSync(server.Connect(), "dbo.cap" + Bound);
			Assert.Equal(Bound + 2, server.Reads);

			// Nothing was cleared to make room.
			for (int i = 0; i < Bound; i++) RunSync(server.Connect(), "dbo.cap" + i);
			Assert.Equal(Bound + 2, server.Reads);
		}
		finally
		{
			ClearShared();
		}
	}

	// ---- forgetting ----

	// Once the shared tier has been full, a set of the same procedure can sit in a source's own
	// entries beside one shared later. When the shared one is forgotten, the next call of that
	// source finds the older one: it can be stale, and then fails and is forgotten itself.
	// Pinned as documented: loud, rare and self-healing.
	[Fact]
	public static void AForgottenSharedSet_FallsThroughOnceToTheOlderSetOfASource_ThenHeals()
	{
		FillSharedTier();
		try
		{
			var server = NameServer.Create();
			string procedure = Unique();
			NameServer.NameConnection older = server.Connect();
			RunSync(older, procedure); // the tier is full: the connection keeps it
			Assert.Equal(1, server.Reads);

			// A slot is free again, and another connection shares the procedure.
			ProcedureParameterNames.Shared.ByProcedure.TryRemove(
				ProcedureParameterNames.Shared.ByProcedure.Keys.First(),
				out _);
			NameServer.NameConnection newer = server.Connect();
			RunSync(newer, procedure);
			Assert.Equal(2, server.Reads);

			// A failure forgets the shared set.
			server.Failure = new DerivedParameterNameTests.ServerError();
			Assert.Throws<DerivedParameterNameTests.ServerError>(() => RunSync(newer, procedure));
			server.Failure = null;
			Assert.Equal(2, server.Reads);

			// The older connection finds its own set once more: no read, and it can fail.
			RunSync(older, procedure);
			Assert.Equal(2, server.Reads);
			server.Failure = new DerivedParameterNameTests.ServerError();
			Assert.Throws<DerivedParameterNameTests.ServerError>(() => RunSync(older, procedure));
			server.Failure = null;

			// It was forgotten too: the next call reads the names again.
			RunSync(older, procedure);
			Assert.Equal(3, server.Reads);
			RunSync(older, procedure);
			Assert.Equal(3, server.Reads);
		}
		finally
		{
			ClearShared();
		}
	}

	static async Task AssertAFailureRemovesTheSharedSetForEveryone(
		Func<NameServer.NameConnection, string, Task> run)
	{
		var server = NameServer.Create();
		string procedure = Unique();

		await run(server.Connect(), procedure);
		Assert.Equal(1, server.Reads);

		server.Failure = new DerivedParameterNameTests.ServerError();
		NameServer.NameConnection failing = server.Connect();
		await Assert.ThrowsAsync<DerivedParameterNameTests.ServerError>(() => run(failing, procedure));
		Assert.Equal(1, server.Reads); // it used what was shared, and did not read

		server.Failure = null;
		await run(server.Connect(), procedure);
		Assert.Equal(2, server.Reads);
		await run(server.Connect(), procedure);
		Assert.Equal(2, server.Reads);
	}

	[Fact]
	public static Task ADbExceptionOnTheSyncPath_RemovesTheSharedSetForEveryone()
		=> AssertAFailureRemovesTheSharedSetForEveryone(RunSyncAsTask);

	[Fact]
	public static Task ADbExceptionOnTheAsyncPath_RemovesTheSharedSetForEveryone()
		=> AssertAFailureRemovesTheSharedSetForEveryone(RunAsync);

	// ---- queries ----

	[Fact]
	public static async Task ADbNonQuery_OnAFreshConnectionForEachCall_ReadsOnce()
	{
		var server = NameServer.Create();
		server.Names = ["@order_id"];
		var write = DbNonQuery.Procedure(Unique());

		for (int i = 0; i < 3; i++)
		{
			await write.Using(server.Connect())
				.AddParam(OrderId)
				.ExecuteNonQueryAsync(Token);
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
			NameServer.NameConnection connection = server.Connect();
			using DbTransaction transaction = connection.BeginTransaction();
			await write.Using(transaction)
				.AddParam(OrderId)
				.ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static async Task ADbNonQuery_ReadsAQualifiedNameOnce_AnUnqualifiedOneForEachConnection()
	{
		var server = NameServer.Create();
		server.Names = ["@order_id"];
		var shared = DbNonQuery.Procedure(Unique());
		var own = DbNonQuery.Procedure(Unqualified());

		for (int i = 0; i < 3; i++)
		{
			await shared.Using(server.Connect())
				.AddParam(OrderId)
				.ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(1, server.Reads);

		for (int i = 0; i < 3; i++)
		{
			await own.Using(server.Connect())
				.AddParam(OrderId)
				.ExecuteNonQueryAsync(Token);
		}

		Assert.Equal(4, server.Reads);
	}

	// ---- what is in the shared tier ----

	static void AssertNothingSharedFor(string procedure)
		=> Assert.DoesNotContain(
			ProcedureParameterNames.Shared.ByProcedure.Keys,
			key => key.Procedure == procedure);

	static void ClearShared()
		=> ProcedureParameterNames.Shared.ByProcedure.Clear();
}
