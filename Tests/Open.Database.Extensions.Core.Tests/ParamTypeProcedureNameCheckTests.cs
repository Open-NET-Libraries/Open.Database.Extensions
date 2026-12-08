using System.Transactions;

#nullable enable

namespace Open.Database.Extensions.Tests;

// A ParamType name the procedure does not declare (design 4.6, message 6.6).
[Collection(ParamTypeProcedureCollection.Name)]
[ExcludeFromCodeCoverage]
public static class ParamTypeProcedureNameCheckTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	static string Proc()
		=> ParameterNameHarness.NewProcedure();

	static string Unqualified()
		=> Proc()["dbo.".Length..];

	static FactServer Server()
		=> new(FactRow.Of("@data", DbType.String, 20), FactRow.Of("@optional", DbType.Int32), FactRow.Total);

	static readonly Declare Misspelt = new("datta");

	// A call that writes every name, on a rows path.
	static async Task Written(bool async, DbQuery definition, object source)
	{
		DbQueryUsing used = source switch
		{
			System.Data.Common.DbTransaction transaction => definition.Using(transaction),
			FactFactory factory => definition.Using(factory),
			_ => definition.Using((FactConnection)source),
		};
		MappedQuery<int> call = used
			.AddParam("data", "abc")
			.Map(static r => r.GetInt32(0));
		_ = async
			? await call.FirstOrDefaultAsync(Token)
			: call.FirstOrDefault();
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task ADerivedCall_ThrowsBeforeTheCommandIsMade_AndForgetsNothing(FactPath path)
	{
		using var none = new ProviderScope(null); // names alone decide: no provider is needed
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();

		for (int i = 0; i < 100; i++)
		{
			var ex = await Assert.ThrowsAsync<ParamException>(
				() => FactCalls.Run(path, connection, procedure, new { data = "abc" }, Misspelt));

			Assert.Equal("datta", ex.ParameterName);
			Assert.Null(ex.Size);
			Assert.Contains($"ParamType(\"datta\", ...) on '{procedure}' names a parameter the procedure does not declare. It declares: @data, @optional, @total.", ex.Message);
		}

		Assert.Equal(2, server.Reads); // the names, and once more before the first refusal
		Assert.Equal(0, server.Commands);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.NonQuery)]
	public static async Task ADeclaredParameterTheCallLeavesOut_DoesNotThrow(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();

		await FactCalls.Run(path, connection, Proc(), new { data = "abc" }, new("optional", DbType.Int32));

		Assert.Single(server.LastRun);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AWrittenCall_OfASchemaQualifiedName_ReadsOnce_ThenNeverAgain(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		DbQuery definition = FactCalls.Query(Proc(), new("data"));

		for (int i = 0; i < 5; i++) await Written(async, definition, connection);

		Assert.Equal(1, server.Reads);
		Assert.Equal(5, server.Runs.Count);
		Assert.Equal(0, server.Sent("data").Size); // the set is for the check only
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AWrittenCall_WithAMisspeltName_Throws_AndReadsOnlyTwice(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		DbQuery definition = FactCalls.Query(Proc(), Misspelt);

		for (int i = 0; i < 3; i++)
		{
			var ex = await Assert.ThrowsAsync<ParamException>(() => Written(async, definition, connection));
			Assert.Equal("datta", ex.ParameterName);
		}

		Assert.Equal(2, server.Reads);
		Assert.Equal(0, server.Commands);
	}

	[Theory]
	[InlineData(false, false)]
	[InlineData(true, false)]
	[InlineData(false, true)]
	[InlineData(true, true)]
	public static async Task WhereNoReadIsMade_TheCallRuns_AndALaterCallChecks(bool async, bool transaction)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();

		// Without a transaction it is the unqualified name on a bare connection that makes the answer serve this call only.
		DbQuery definition = FactCalls.Query(transaction ? Proc() : Unqualified(), Misspelt);
		object source = transaction ? connection.BeginTransaction() : connection;

		for (int i = 0; i < 3; i++) await Written(async, definition, source);

		Assert.Equal(0, server.Reads);
		await Assert.ThrowsAsync<ParamException>(() => Written(async, definition, new FactFactory(server)));
		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AnAmbientTransaction_MakesNoRead(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		DbQuery definition = FactCalls.Query(Proc(), Misspelt);

		using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
		{
			await Written(async, definition, new FactFactory(server));
		}

		Assert.Equal(0, server.Reads);
		await Assert.ThrowsAsync<ParamException>(() => Written(async, definition, new FactFactory(server)));
	}

	[Theory]
	[InlineData(false, false)]
	[InlineData(true, false)]
	[InlineData(false, true)]
	[InlineData(true, true)]
	public static async Task AReadThatFailsOrTellsNothing_DoesNotThrow_AndIsNotRepeated(bool async, bool noRows)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactRow[] rows = server.Rows;
		if (noRows)
			server.Rows = [];
		else
			server.OnRead = static (_, _) => throw new FactFailure();
		FactConnection connection = server.Connect();
		DbQuery definition = FactCalls.Query(Proc(), Misspelt);

		for (int i = 0; i < 3; i++) await Written(async, definition, connection);

		Assert.Equal(1, server.Reads);
		Assert.Equal(3, server.Runs.Count);

		// "Could not check" is final for the definition: it is not asked even once the database would answer.
		server.OnRead = null;
		server.Rows = rows;
		await Written(async, definition, server.Connect());
		Assert.Equal(1, server.Reads);
	}

	[Fact]
	public static async Task AnEmptyAnswer_IsNotSeenFromAnotherSource()
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactRow[] rows = server.Rows;
		server.Rows = [];
		string procedure = Proc();
		await Written(false, FactCalls.Query(procedure, new("data")), server.Connect());
		server.Rows = rows;

		await Assert.ThrowsAsync<ParamException>(
			() => FactCalls.Run(FactPath.SyncRows, server.Connect(), procedure, new { data = "abc" }, Misspelt));

		Assert.Equal(3, server.Reads);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AFailedReadThatClosedTheConnection_IsThrown(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		server.OnRead = static (c, _) =>
		{
			c.Close();
			throw new FactFailure();
		};

		await Assert.ThrowsAsync<FactFailure>(() => Written(async, FactCalls.Query(Proc(), Misspelt), server.Connect()));

		Assert.Empty(server.Runs);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ACanceledRead_IsThrown_AndTheNextCallChecks(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		server.OnRead = static (_, _) => throw new OperationCanceledException();
		FactConnection connection = server.Connect();
		DbQuery definition = FactCalls.Query(Proc(), Misspelt);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Written(async, definition, connection));

		server.OnRead = null;
		await Assert.ThrowsAsync<ParamException>(() => Written(async, definition, connection));
		Assert.Equal(3, server.Reads);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ADefinitionWithoutParamType_NeverReadsForAWrittenCall(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		DbQuery definition = DbQuery.Procedure(Proc());

		for (int i = 0; i < 3; i++) await Written(async, definition, new FactFactory(server));

		Assert.Equal(0, server.Reads);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AKeptSetThatLacksTheName_IsReadAgain_BeforeItRefuses(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Unqualified();
		await FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = "abc" });

		await Assert.ThrowsAsync<ParamException>(() => Written(async, FactCalls.Query(procedure, Misspelt), connection));

		Assert.Equal(2, server.Reads);
	}

	// ---- the procedure gains the parameter while the application runs ----

	static readonly Declare Added = new("added");

	static void Gain(FactServer server)
		=> server.Rows = [.. server.Rows, FactRow.Of("@added", DbType.String, 20)];

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task AParameterTheProcedureGained_IsFound_OnADerivedCall(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await FactCalls.Run(path, connection, procedure, new { data = "abc" });
		Gain(server);

		for (int i = 0; i < 3; i++) await FactCalls.Run(path, connection, procedure, new { data = "abc", added = "x" }, Added);

		Assert.Equal(2, server.Reads);
		Assert.Equal(20, server.Sent("added").Size); // the call is built with what was just read
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AParameterTheProcedureGained_IsFound_OnAWrittenCall(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = "abc" });
		Gain(server);
		DbQuery definition = FactCalls.Query(procedure, Added);

		for (int i = 0; i < 3; i++) await Written(async, definition, connection);

		Assert.Equal(2, server.Reads);
		Assert.Equal(4, server.Runs.Count);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task InACallersTransaction_AKeptSetIsNotRead_AndRefusesNothing(bool written)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();

		// A transaction keeps what it reads with its connection.
		System.Data.Common.DbTransaction transaction = connection.BeginTransaction();
		await FactCalls.Run(FactPath.SyncRows, transaction, procedure, new { data = "abc" });

		if (written)
			await Written(false, FactCalls.Query(procedure, Misspelt), transaction);
		else
			await FactCalls.Run(FactPath.SyncRows, transaction, procedure, new { data = "abc" }, Misspelt);

		Assert.Equal(1, server.Reads);
		Assert.Equal(2, server.Runs.Count);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	public static async Task ASetThatRefused_RefusesInATransaction_WithoutARead(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		DbQuery definition = FactCalls.Query(procedure, Misspelt);
		await Assert.ThrowsAsync<ParamException>(() => Written(path == FactPath.AsyncRows, definition, connection));

		using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
		await Assert.ThrowsAsync<ParamException>(() => Written(path == FactPath.AsyncRows, definition, connection));

		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[InlineData(false, false)]
	[InlineData(true, false)]
	[InlineData(false, true)]
	[InlineData(true, true)]
	public static async Task AReadThatCannotCheckAgain_RefusesNothing(bool async, bool noRows)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = "abc" });
		FactRow[] rows = server.Rows;
		if (noRows)
			server.Rows = [];
		else
			server.OnRead = static (_, _) => throw new FactFailure();

		FactPath path = async ? FactPath.AsyncRows : FactPath.SyncRows;
		await FactCalls.Run(path, connection, procedure, new { data = "abc" }, Misspelt);
		Assert.Equal(2, server.Reads);

		// A derived call asks again once the database answers.
		server.OnRead = null;
		server.Rows = rows;
		await Assert.ThrowsAsync<ParamException>(() => FactCalls.Run(path, connection, procedure, new { data = "abc" }, Misspelt));
		Assert.Equal(3, server.Reads);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ASecondDatabase_IsNotCheckedForWrittenNames_AndIsForDerivedOnes(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer first = Server();
		var second = new FactServer(FactRow.Of("@other", DbType.String, 20));
		DbQuery definition = FactCalls.Query(Proc(), new("data"));
		await Written(async, definition, first.Connect());

		await Written(async, definition, second.Connect());
		Assert.Equal(0, second.Reads);

		await Assert.ThrowsAsync<ParamException>(
			() => Task.FromResult(FactCalls.Send(second, definition, u => u.AddParams(new { other = "abc" }))));
	}

	// The set read for the check is not the call's: the call's own failure forgets nothing.
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AWrittenCallsOwnFailure_ForgetsNothing(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		server.Failure = new FactFailure();

		await Assert.ThrowsAsync<FactFailure>(() => Written(async, FactCalls.Query(procedure, new("data")), connection));

		server.Failure = null;
		await FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = "abc" });
		Assert.Equal(1, server.Reads);
	}
}
