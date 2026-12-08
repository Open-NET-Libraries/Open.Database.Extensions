using System.Transactions;

#nullable enable

namespace Open.Database.Extensions.Tests;

// A set read before a provider package registered is read once more after one has, and no more than once.
[Collection(ParamTypeProcedureCollection.Name)]
[ExcludeFromCodeCoverage]
public static class ParamTypeProcedureSwitchOnTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	static string Proc()
		=> ParameterNameHarness.NewProcedure();

	static FactServer Server()
		=> new(FactRow.Of("@data", DbType.AnsiString, 20), FactRow.Total);

	static Task Call(FactPath path, object source, string procedure, CancellationToken? token = null)
		=> FactCalls.Run(path, source, procedure, new { data = "abc" }, token: token);

	// A call made while no provider is registered: its set holds names only.
	static async Task ReadBeforeTheSwitchOn(FactPath path, object source, string procedure, FactServer server)
	{
		using var none = new ProviderScope(null);
		await Call(path, source, procedure);
		await Call(path, source, procedure);
		Assert.Equal(1, server.Reads);
		Assert.Equal(0, server.Sent("data").Size);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task ASetReadBefore_IsReadExactlyOnceMore(FactPath path)
	{
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await ReadBeforeTheSwitchOn(path, connection, procedure, server);
		using var provider = new ProviderScope(new FactProvider());

		for (int i = 0; i < 5; i++)
		{
			await Call(path, connection, procedure);
			Assert.Equal(20, server.Sent("data").Size);
		}

		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.NonQuery)]
	public static async Task ASetReadAfter_IsNeverReadAgain_EvenWhenItToldNothing(FactPath path)
	{
		// One provider speaks for another class of connection, one knows no row: both sets count as tried.
		foreach (Type connectionType in new[] { typeof(DerivedFactConnection), typeof(FactConnection) })
		{
			using var provider = new ProviderScope(new FactProvider(connectionType));
			var server = new FactServer(new FactRow("@data", "mystery"));
			FactConnection connection = server.Connect();
			string procedure = Proc();

			for (int i = 0; i < 5; i++) await Call(path, connection, procedure);

			Assert.Equal(1, server.Reads);
		}
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	public static async Task ARegistrationDuringARead_CostsOneMoreRead(FactPath path)
	{
		using var none = new ProviderScope(null);
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		server.OnRead = static (_, read) =>
		{
			if (read == 1) ProviderParamTypes.Swap(new FactProvider());
		};

		for (int i = 0; i < 5; i++) await Call(path, connection, procedure);

		Assert.Equal(2, server.Reads);
		Assert.Equal(20, server.Sent("data").Size);
	}

	[Theory]
	[InlineData(FactPath.SyncRows, false)]
	[InlineData(FactPath.AsyncRows, false)]
	[InlineData(FactPath.NonQuery, false)]
	[InlineData(FactPath.Output, false)]
	[InlineData(FactPath.SyncRows, true)]
	[InlineData(FactPath.AsyncRows, true)]
	[InlineData(FactPath.NonQuery, true)]
	[InlineData(FactPath.Output, true)]
	public static async Task InACallersTransaction_TheReadWaitsForTheFirstCallOutsideOne(FactPath path, bool ambient)
	{
		FactServer server = Server();
		var factory = new FactFactory(server);
		FactConnection connection = server.Connect();
		string procedure = Proc();

		// A schema-qualified name: the set is shared, so the transaction and the factory find the same one.
		await ReadBeforeTheSwitchOn(path, factory, procedure, server);
		using var provider = new ProviderScope(new FactProvider());

		using (TransactionScope? scope = ambient ? new(TransactionScopeAsyncFlowOption.Enabled) : null)
		{
			object source = ambient ? factory : connection.BeginTransaction();
			for (int i = 0; i < 3; i++) await Call(path, source, procedure);

			Assert.Equal(1, server.Reads);
			Assert.Equal(0, server.Sent("data").Size);
			Assert.Null(server.Sent("data").Type);
		}

		await Call(path, factory, procedure);
		Assert.Equal(2, server.Reads);
		Assert.Equal(20, server.Sent("data").Size);
	}

	[Theory]
	[InlineData(FactPath.SyncRows, false)]
	[InlineData(FactPath.AsyncRows, false)]
	[InlineData(FactPath.NonQuery, false)]
	[InlineData(FactPath.Output, false)]
	[InlineData(FactPath.SyncRows, true)]
	[InlineData(FactPath.NonQuery, true)]
	public static async Task AReadThatTellsNothingOrFails_KeepsTheSet_AndOnlyAnAnswerEndsTheAsking(FactPath path, bool noRows)
	{
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await ReadBeforeTheSwitchOn(path, connection, procedure, server);
		using var provider = new ProviderScope(new FactProvider());
		if (noRows)
			server.Rows = [];
		else
			server.OnRead = static (_, _) => throw new FactFailure();

		for (int i = 0; i < 10; i++)
		{
			await Call(path, connection, procedure);
			Assert.Equal("@data", server.LastRun[0].Name);
			Assert.Equal(0, server.Sent("data").Size);
		}

		// An answer of no names would be the same again. A failure may pass, so each call asks.
		Assert.Equal(noRows ? 2 : 11, server.Reads);
	}

	[Theory]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task ACancellation_IsThrown_AndTheNextCallReads(FactPath path)
	{
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await ReadBeforeTheSwitchOn(path, connection, procedure, server);
		using var provider = new ProviderScope(new FactProvider());
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Token);
		server.OnRead = (_, _) => source.Cancel();
		int runs = server.Runs.Count;

		await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Call(path, connection, procedure, source.Token));

		Assert.Equal(runs, server.Runs.Count);
		server.OnRead = null;
		await Call(path, connection, procedure);
		Assert.Equal(3, server.Reads);
		Assert.Equal(20, server.Sent("data").Size);
	}

	[Fact]
	public static async Task ACancellationOfTheSynchronousRead_IsThrown_AndTheNextCallReads()
	{
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await ReadBeforeTheSwitchOn(FactPath.SyncRows, connection, procedure, server);
		using var provider = new ProviderScope(new FactProvider());
		server.OnRead = static (_, _) => throw new OperationCanceledException();

		await Assert.ThrowsAsync<OperationCanceledException>(() => Call(FactPath.SyncRows, connection, procedure));

		server.OnRead = null;
		await Call(FactPath.SyncRows, connection, procedure);
		Assert.Equal(3, server.Reads);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.NonQuery)]
	public static async Task AFailureThatClosedTheConnection_IsThrown_AndTheSetIsNotForgotten(FactPath path)
	{
		FactServer server = Server();
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await ReadBeforeTheSwitchOn(path, connection, procedure, server);
		using var provider = new ProviderScope(new FactProvider());
		server.OnRead = static (c, _) =>
		{
			c.Close();
			throw new FactFailure();
		};

		await Assert.ThrowsAsync<FactFailure>(() => Call(path, connection, procedure));

		using var none = new ProviderScope(null);
		connection.Open();
		await Call(path, connection, procedure);
		Assert.Equal(2, server.Reads);
	}

	[Fact]
	public static void TheFirstRegistrationStays()
	{
		using var none = new ProviderScope(null);
		FactProvider[] providers = [.. Enumerable.Range(0, 8).Select(static _ => new FactProvider())];
		using var together = new Barrier(providers.Length);
		var seen = new ProviderParamType?[providers.Length];

		Thread[] threads = [.. providers.Select((p, i) => new Thread(() =>
		{
			together.SignalAndWait();
			ProviderParamTypes.Register(p);
			seen[i] = ProviderParamTypes.Current;
		}))];
		foreach (Thread thread in threads) thread.Start();
		foreach (Thread thread in threads) thread.Join();

		ProviderParamType? first = ProviderParamTypes.Current;
		Assert.NotNull(first);
		Assert.All(seen, s => Assert.Same(first, s));
		ProviderParamTypes.Register(new FactProvider());
		Assert.Same(first, ProviderParamTypes.Current);
	}

	// ---- a fluent command reads names only ------------------------------------

	static async Task Fluent(bool async, FactConnection connection, string procedure)
	{
		var command = new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
			.AddParam(value: "abc", expression: "data");
		_ = async
			? await command.ExecuteNonQueryAsync(Token)
			: command.ExecuteNonQuery();
	}

	// A fluent read leaves a set without declarations: one more read for the next definition's call, then none, whichever runs.
	[Theory]
	[InlineData(false, FactPath.SyncRows)]
	[InlineData(true, FactPath.AsyncRows)]
	[InlineData(true, FactPath.NonQuery)]
	public static async Task AlternatingFluentAndDefinitionCalls_CostAtMostOneExtraReadPerForget(bool async, FactPath path)
	{
		FactServer server = new(FactRow.Of("@data", DbType.AnsiString, 20));
		FactConnection connection = server.Connect();
		string procedure = Proc();
		using (var none = new ProviderScope(null))
		{
			await Fluent(async, connection, procedure);
		}

		using var provider = new ProviderScope(new FactProvider());
		Assert.Equal(1, server.Reads);

		for (int i = 0; i < 5; i++)
		{
			await Call(path, connection, procedure);
			Assert.Equal(20, server.Sent("data").Size);
			await Fluent(async, connection, procedure);
		}

		Assert.Equal(2, server.Reads);

		// Forgotten by a fluent call's failure, and read again by a fluent call first: two reads, not one per call.
		for (int round = 1; round <= 3; round++)
		{
			server.Failure = new FactFailure();
			await Assert.ThrowsAsync<FactFailure>(() => Fluent(async, connection, procedure));
			server.Failure = null;
			for (int i = 0; i < 5; i++)
			{
				await Fluent(async, connection, procedure);
				await Call(path, connection, procedure);
				Assert.Equal(20, server.Sent("data").Size);
			}

			Assert.Equal(2 + (2 * round), server.Reads);
		}

		// Read again by the definition's call first: one read.
		server.Failure = new FactFailure();
		await Assert.ThrowsAsync<FactFailure>(() => Call(path, connection, procedure));
		server.Failure = null;
		for (int i = 0; i < 5; i++)
		{
			await Call(path, connection, procedure);
			await Fluent(async, connection, procedure);
		}

		Assert.Equal(9, server.Reads);
	}

	// A fluent read that is still running when a definition's call stores the declarations must not replace them.
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ANamesOnlyRead_NeverReplacesASetWithDeclarations(bool qualified)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = new(FactRow.Of("@data", DbType.AnsiString, 20));
		FactConnection connection = server.Connect();
		string procedure = qualified ? Proc() : Proc()["dbo.".Length..];
		server.OnRead = (_, read) =>
		{
			if (read == 1) FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = "abc" }), connection);
		};

		await Fluent(async: false, connection, procedure);
		Assert.Equal(2, server.Reads);
		server.OnRead = null;

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = "abc" }), connection);

		Assert.Equal(20, server.Sent("data").Size);
		Assert.Equal(2, server.Reads);
	}
}
