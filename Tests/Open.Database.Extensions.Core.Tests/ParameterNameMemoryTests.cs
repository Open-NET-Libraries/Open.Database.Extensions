using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// What the remembered names of a procedure do, and do not do. One rule: what the lookup answered is remembered, a call that fails drops it, and the next
// call looks again; nothing is retried. Beside it, an argument the remembered names do not match reads them again before the call is sent.
[ExcludeFromCodeCoverage]
public static class ParameterNameMemoryTests
{
	// One procedure on one connection: every Run is a new command whose provider reports `declared` right now, so a test can change what the procedure declares between two runs.
	sealed class Procedure(string name)
	{
		public Procedure(string name, ConnectionProbe probe) : this(name) => Probe = probe;

		public ConnectionProbe Probe { get; private init; } = new(ConnectionState.Open);

		public int Lookups { get; private set; }

		public string[] Run(string[] declared, Action<ExpressiveCommand> add, Exception? failure = null)
		{
			Probe.Parameters.Clear();
			var command = new DerivedParameterNameTests.ProcCommand(Probe.Connection, CommandType.StoredProcedure, name, declared);
			add(command);
			try
			{
				if (failure is null) command.ExecuteNonQuery();
				else ((IExecuteCommandSync)command).Execute(_ => throw failure);
			}
			finally { Lookups += command.Lookups; }

			return [.. Probe.Parameters.Select(p => p.ParameterName)];
		}
	}

	// The asynchronous twin: the same connection for every run, and the names the provider reports right now.
	sealed class AsyncProcedure
	{
		sealed class Command(DbConnection connection, string procedureName, string[] declared)
			: ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedureName)
		{
			readonly ImmutableArray<string> _declared = [.. declared];

			public int Lookups { get; private set; }

			public int SyncLookups { get; private set; }

			protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure)
			{
				Lookups++;
				SyncLookups++;
				return _declared;
			}

			protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
			{
				Lookups++;
				return new(_declared);
			}
		}

		readonly string _name;
		readonly DerivedParameterNameTests.RecordingDbCommand _db = new();
		readonly DbConnection _connection;

		public AsyncProcedure(string name)
		{
			_name = name;
			_connection = new DerivedParameterNameTests.OpenDbConnection(_db);
		}

		public int Lookups { get; private set; }

		public int SyncLookups { get; private set; }

		public async Task<string[]> RunAsync(string[] declared, Action<ExpressiveDbCommand> add, Exception? failure = null)
		{
			_db.Failure = failure;
			_db.Sent.Clear();
			var command = new Command(_connection, _name, declared);
			add(command);
			try { await command.ExecuteNonQueryAsync(); }
			finally
			{
				Lookups += command.Lookups;
				SyncLookups += command.SyncLookups;
			}

			return [.. _db.Sent.Select(p => p.ParameterName)];
		}
	}

	static void CustomerId(ExpressiveCommand c) => c.AddParam(value: 1, expression: "order.Customer.Id");

	static void Region(ExpressiveCommand c) => c.AddParam(value: 1, expression: "filter.Region");

	static void Company(ExpressiveCommand c) => c.AddParam(value: 1, expression: "filter.Company");

	static void Author(ExpressiveCommand c) => c.AddParam(value: 1, expression: "search.Author");

	static void TwoRegions(ExpressiveCommand c) => c.AddParam(value: 1, expression: "filter.Region").AddParam(value: 2, expression: "other.Region");

	// ---- an argument the remembered names do not match, while calls succeed ----

	[Fact]
	public static void AStaleList_ANewParameterForAnAddParamsMember_IsFoundByOneRead_AndSent()
	{
		var procedure = new Procedure("dbo.stale_optional");
		var args = new { A = 1, B = 2 };

		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		Assert.Equal(1, procedure.Lookups);

		// The procedure now declares @b as well. The remembered names lack the member B, so before dropping it the names are read once more: B is found and sent,
		// instead of the procedure silently using its default.
		Assert.Equal(["@a", "@b"], procedure.Run(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);

		// What was read is remembered as usual: nothing is read again.
		Assert.Equal(["@a", "@b"], procedure.Run(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void AMemberTheProcedureNeverDeclares_CostsOneExtraRead_NotOneForEveryRun()
	{
		var procedure = new Procedure("dbo.extra_member");
		var args = new { A = 1, Extra = 2 };

		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		Assert.Equal(1, procedure.Lookups);

		// The first run after the names were read looks once more for Extra, finds nothing, and drops it as before ...
		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);

		// ... and that read is remembered: a member the procedure does not take is not a reason to read on every run.
		for (int i = 0; i < 5; i++) Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static async Task AStaleList_ANewParameterForAnAddParamsMember_OnTheAsyncPath_IsFoundByOneRead_AndSent()
	{
		var procedure = new AsyncProcedure("dbo.async_stale_optional");
		var args = new { A = 1, B = 2 };

		Assert.Equal(["@a"], await procedure.RunAsync(["@a"], c => c.AddParams(args)));
		Assert.Equal(1, procedure.Lookups);

		Assert.Equal(["@a", "@b"], await procedure.RunAsync(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);

		Assert.Equal(["@a", "@b"], await procedure.RunAsync(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);
		Assert.Equal(0, procedure.SyncLookups); // the second look went down the asynchronous read
	}

	[Fact]
	public static void AfterTheSecondLook_AParameterTheProcedureGainsLater_IsNotSent_WhileCallsSucceed()
	{
		var procedure = new Procedure("dbo.gained_late");
		var args = new { A = 1, B = 2 };

		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args))); // the second look: B is still not declared
		Assert.Equal(2, procedure.Lookups);

		// The procedure gains @b with a default: no call fails, so nothing is read and B is left out.
		Assert.Equal(["@a"], procedure.Run(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);

		// A failed call drops the names: the next one reads them and sends B.
		Assert.Throws<TimeoutException>(() => procedure.Run(["@a", "@b"], c => c.AddParams(args), new TimeoutException()));
		Assert.Equal(["@a", "@b"], procedure.Run(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(3, procedure.Lookups);
	}

	[Fact]
	public static void AStaleList_ALessSpecificNameIsKept_WhileAMoreSpecificOneNowExists()
	{
		var procedure = new Procedure("dbo.stale_specific");

		Assert.Equal(["@id"], procedure.Run(["@id"], CustomerId));
		Assert.Equal(1, procedure.Lookups);

		// order.Customer.Id would now find @customer_id, but the remembered names already have an answer (@id), so they are not read again.
		Assert.Equal(["@id"], procedure.Run(["@id", "@customer_id"], CustomerId));
		Assert.Equal(1, procedure.Lookups);
	}

	// The remembered names decide, and the failure that follows drops them: the next call sees what the procedure declares now.
	[Fact]
	public static void AnAmbiguity_FromRememberedNames_FailsOnce_ThenTheNamesAreReadAgain()
	{
		var procedure = new Procedure("dbo.stale_ambiguous");

		Assert.Throws<InvalidOperationException>(() => procedure.Run(["@p_author", "@in_author"], Author));
		Assert.Equal(1, procedure.Lookups);

		Assert.Equal(["@p_author"], procedure.Run(["@p_author"], Author));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void ACollision_FromRememberedNames_FailsOnce_ThenTheNamesAreReadAgain()
	{
		var procedure = new Procedure("dbo.stale_collision");

		Assert.Throws<InvalidOperationException>(() => procedure.Run(["@region"], TwoRegions));
		var ex = Record.Exception(() => procedure.Run(["@region", "@other_region"], TwoRegions));
		Assert.Null(ex); // read again: other.Region finds @other_region
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void AStaleList_WhenTheSecondReadFindsNothing_TheArgumentIsSentAsWritten_AndTheOldEntryGoes()
	{
		var procedure = new Procedure("dbo.stale_empty");

		Assert.Equal(["@region"], procedure.Run(["@region"], Region));
		Assert.Equal(1, procedure.Lookups);

		// filter.Company matches none of the remembered names, so the names are read once more. The provider now answers "not known" (the procedure is not visible
		// to the login, or it takes no parameters any more): the argument is sent as written, and the old entry, which the answer has outdated, is replaced
		// by "not known".
		Assert.Equal(["Company"], procedure.Run([], Company));
		Assert.Equal(2, procedure.Lookups);

		Assert.Equal(["Company"], procedure.Run([], Company));
		Assert.Equal(2, procedure.Lookups); // not read again: "not known" is remembered too

		// The old {@region} is gone: it would have sent @region to a procedure that declares nothing.
		Assert.Equal(["Region"], procedure.Run([], Region));
		Assert.Equal(2, procedure.Lookups);
	}

	// The second read of an AddParams member that the remembered names lack can also find nothing (the procedure is not visible to the login any more, or it
	// declares nothing): the answer is "not known", it replaces the old entry and is remembered, so the runs after it do not read again, and
	// the members are sent as written.
	[Fact]
	public static void AStaleList_ForAnAddParamsMember_WhenTheSecondReadFindsNothing_IsRemembered_SoLaterRunsDoNotReadAgain()
	{
		var procedure = new Procedure("dbo.stale_empty_object");
		var args = new { A = 1, B = 2 };

		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		Assert.Equal(1, procedure.Lookups);

		// B is not among the remembered names, so the names are read once more; the provider now answers "not known".
		Assert.Equal(["A", "B"], procedure.Run([], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);

		// Not one read per run: "not known" is remembered, and the old {@a} entry is gone.
		for (int i = 0; i < 5; i++)
			Assert.Equal(["A", "B"], procedure.Run([], c => c.AddParams(args)));

		Assert.Equal(2, procedure.Lookups);
	}

	// ---- an answer of "not known" (an unreadable procedure, or one that declares nothing) ----

	[Fact]
	public static void AnUnknownAnswer_IsRemembered_UntilACallFails()
	{
		var procedure = new Procedure("dbo.unreadable");

		for (int i = 0; i < 3; i++)
			Assert.Equal(["Region"], procedure.Run([], Region));

		Assert.Equal(1, procedure.Lookups); // one read, not one per run

		Assert.Throws<TimeoutException>(() => procedure.Run([], Region, new TimeoutException()));
		Assert.Equal(["@region"], procedure.Run(["@region"], Region)); // read again, and now the procedure answers
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void AnUnknownAnswer_ForOneProcedure_DoesNotTouchAnother()
	{
		var procedure = new Procedure("dbo.known_beside_unknown");

		Assert.Equal(["@region"], procedure.Run(["@region"], Region));
		Assert.Equal(1, procedure.Lookups);

		var other = new Procedure("dbo.unknown_beside_known", procedure.Probe);
		Assert.Equal(["Region"], other.Run([], Region));
		Assert.Throws<TimeoutException>(() => other.Run([], Region, new TimeoutException()));
		Assert.Equal(["@region"], procedure.Run([], Region));

		Assert.Equal(1, procedure.Lookups); // the other procedure's failure dropped only its own entry
		Assert.Equal(1, other.Lookups);
	}

	// ---- a call that fails ----

	[Theory]
	[InlineData(typeof(TimeoutException))]
	[InlineData(typeof(OperationCanceledException))]
	[InlineData(typeof(InvalidCastException))]
	public static void AFailedCall_DropsTheNames_IsNotRetried_AndPassesItsException(Type kind)
	{
		var procedure = new Procedure("dbo.fails_" + kind.Name);
		var failure = (Exception)Activator.CreateInstance(kind)!;

		procedure.Run(["@region"], Region);
		var thrown = Assert.ThrowsAny<Exception>(() => procedure.Run(["@region"], Region, failure));

		Assert.Same(failure, thrown);
		Assert.Equal(1, procedure.Lookups); // the failed call used what was remembered and was not run again
		procedure.Run(["@region"], Region);
		procedure.Run(["@region"], Region);
		Assert.Equal(2, procedure.Lookups); // read once more, then remembered
	}

	[Fact]
	public static void ARenamedParameter_FailsOnce_AndTheNextCallSendsTheNewName()
	{
		var procedure = new Procedure("dbo.renamed");
		var rejected = new InvalidOperationException("@region is not a parameter");

		Assert.Equal(["@region"], procedure.Run(["@region"], Region));

		// The remembered name still matches, so it is sent; the server rejects it.
		Assert.Same(rejected, Assert.Throws<InvalidOperationException>(() => procedure.Run(["@in_region"], Region, rejected)));
		Assert.Equal(1, procedure.Lookups);

		Assert.Equal(["@in_region"], procedure.Run(["@in_region"], Region));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static async Task AFailedCall_OnTheAsyncPath_DropsTheNames()
	{
		var procedure = new AsyncProcedure("dbo.async_fails");
		static void Add(ExpressiveDbCommand c) => c.AddParam(value: 1, expression: "filter.Region");

		await procedure.RunAsync(["@region"], Add);
		await Assert.ThrowsAsync<TimeoutException>(() => procedure.RunAsync(["@region"], Add, new TimeoutException()));
		Assert.Equal(1, procedure.Lookups);

		Assert.Equal(["@in_region"], await procedure.RunAsync(["@in_region"], Add));
		Assert.Equal(2, procedure.Lookups);
		Assert.Equal(0, procedure.SyncLookups);
	}

	[Fact]
	public static void AFailedCall_OnAFactorysCommand_DropsTheNames()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var factory = DbConnectionFactory.Create<DbConnection>(() => new ServerConnection("alpha", "sales", db));

		Assert.Equal(1, Lookups(factory, "dbo.pooled_fails"));
		db.Failure = new TimeoutException();
		Assert.Throws<TimeoutException>(() => Lookups(factory, "dbo.pooled_fails"));
		db.Failure = null;

		Assert.Equal(1, Lookups(factory, "dbo.pooled_fails"));
		Assert.Equal(0, Lookups(factory, "dbo.pooled_fails"));
	}

	[Fact]
	public static async Task AFailedCall_OnAFactorysCommand_OnTheAsyncPath_DropsTheNames()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var factory = DbConnectionFactory.Create<DbConnection>(() => new ServerConnection("alpha", "sales", db));

		async Task<int> Reads()
		{
			var command = new FactoryCommand(factory, "dbo.pooled_async_fails");
			await command.AddParam(value: 1, expression: "filter.Region").ExecuteNonQueryAsync(cancellationToken: TestContext.Current.CancellationToken);
			return command.Lookups;
		}

		Assert.Equal(1, await Reads());
		db.Failure = new TimeoutException();
		await Assert.ThrowsAsync<TimeoutException>(Reads);
		db.Failure = null;

		Assert.Equal(1, await Reads());
		Assert.Equal(0, await Reads());
	}

	// A failure drops what the failed call used, not what has replaced it since.
	[Fact]
	public static void AFailure_LeavesNamesReadSinceTheCallBegan()
	{
		var procedure = new Procedure("dbo.replaced_meanwhile");
		procedure.Run(["@region"], Region);

		var failing = new DerivedParameterNameTests.ProcCommand(procedure.Probe.Connection, CommandType.StoredProcedure, "dbo.replaced_meanwhile", "@region");
		failing.AddParam(value: 1, expression: "filter.Region");
		var elsewhere = new Procedure("dbo.replaced_meanwhile", procedure.Probe);
		Assert.Throws<TimeoutException>(() => ((IExecuteCommandSync)failing).Execute(_ =>
		{
			elsewhere.Run(["@company"], Company); // another call finds a miss and reads the names again while this one runs
			throw new TimeoutException();
		}));

		var after = new Procedure("dbo.replaced_meanwhile", procedure.Probe);
		after.Run(["@company"], Company);
		Assert.Equal(0, after.Lookups);
	}

	[Fact]
	public static async Task AnArgumentTheNamesDoNotMatch_OnTheAsyncPath_ReadsThemAgainBeforeTheCallIsSent()
	{
		var procedure = new AsyncProcedure("dbo.async_miss");

		Assert.Equal(["@region"], await procedure.RunAsync(["@region"], c => c.AddParam(value: 1, expression: "filter.Region")));
		Assert.Equal(["@company_serial_num"], await procedure.RunAsync(["@company_serial_num"], c => c.AddParam(value: 1, expression: "filter.CompanySerialNum")));
		Assert.Equal(2, procedure.Lookups);
		Assert.Equal(0, procedure.SyncLookups);
	}

	// ---- a transaction that rolls back ----

	sealed class TransactionCommand(IDbTransaction transaction, string procedureName, params string[] declared)
		: ExpressiveCommand(transaction, CommandType.StoredProcedure, procedureName)
	{
		readonly ImmutableArray<string> _declared = [.. declared];

		public int Lookups { get; private set; }
		public IDbTransaction? LookedUpIn { get; private set; }

		protected override ImmutableArray<string> GetProcedureParameterNames(IDbConnection connection, string procedure)
		{
			Lookups++;
			LookedUpIn = Transaction;
			return _declared;
		}
	}

	[Fact]
	public static void NamesReadInsideATransaction_AreRememberedByTheConnection_EvenIfItRollsBack()
	{
		var probe = new ConnectionProbe(ConnectionState.Open);
		var transaction = Substitute.For<IDbTransaction>();
		transaction.Connection.Returns(probe.Connection);

		var inside = new TransactionCommand(transaction, "dbo.rolled_back", "@region");
		inside.AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();
		Assert.Equal(1, inside.Lookups);
		Assert.Same(transaction, inside.LookedUpIn); // the lookup ran inside the transaction
		transaction.Rollback();                     // whatever the transaction created or changed is gone, and nothing here is told

		// The next command on that connection finds the names in memory: the provider is not asked, and the answer is what the rolled-back transaction saw.
		var after = new DerivedParameterNameTests.ProcCommand(probe.Connection, CommandType.StoredProcedure, "dbo.rolled_back", "@something_else");
		after.AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();

		Assert.Equal(0, after.Lookups);
		Assert.Equal(["@region", "@region"], probe.Parameters.Select(p => p.ParameterName));
	}

	// ---- what a name is remembered under ----

	sealed class ServerConnection(string dataSource, string database, DbCommand command) : DbConnection
	{
		[AllowNull]
		public override string ConnectionString { get; set; } = "";
		public override string Database => database;
		public override string DataSource => dataSource;
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => command;
	}

	sealed class FactoryCommand(IDbConnectionFactory<DbConnection> factory, string procedureName)
		: ExpressiveDbCommand(factory, CommandType.StoredProcedure, procedureName)
	{
		public int Lookups { get; private set; }

		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure)
		{
			Lookups++;
			return ["@region"];
		}

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
		{
			Lookups++;
			return new(["@region"]);
		}
	}

	static int Lookups(IDbConnectionFactory<DbConnection> factory, string procedure)
	{
		var command = new FactoryCommand(factory, procedure);
		command.AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();
		return command.Lookups;
	}

	[Fact]
	public static void RememberedNames_AreKeyedByServerDatabaseAndProcedure_IgnoringCase_OnOneFactory()
	{
		string server = "alpha", database = "sales";
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var factory = DbConnectionFactory.Create<DbConnection>(() => new ServerConnection(server, database, db));

		Assert.Equal(1, Lookups(factory, "dbo.p")); // the first read
		Assert.Equal(0, Lookups(factory, "dbo.p")); // remembered

		server = "beta";
		Assert.Equal(1, Lookups(factory, "dbo.p")); // the same name on another server is another procedure
		Assert.Equal(0, Lookups(factory, "dbo.p"));

		server = "alpha";
		database = "hr";
		Assert.Equal(1, Lookups(factory, "dbo.p")); // another database on the first server

		database = "sales";
		Assert.Equal(0, Lookups(factory, "dbo.p")); // back on the first: still remembered

		server = "ALPHA";
		database = "SALES";
		Assert.Equal(0, Lookups(factory, "DBO.P")); // a difference of case alone is not a difference

		Assert.Equal(1, Lookups(factory, "dbo.q")); // another procedure
	}

	[Fact]
	public static void ACommandThatIsGivenANewFactoryEachTime_ReadsTheNamesEachTime()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();

		for (int i = 0; i < 3; i++)
		{
			var factory = DbConnectionFactory.Create<DbConnection>(() => new ServerConnection("alpha", "sales", db));
			Assert.Equal(1, Lookups(factory, "dbo.per_call_factory"));
		}
	}
}
