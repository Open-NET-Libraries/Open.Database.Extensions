using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// What the kept parameter names of a procedure do, and do not do. They are read on the first call and kept; a call that fails while it is being built
// (anything but a cancellation), or that the database rejects (a DbException), forgets them and the next call reads them again. Nothing else reads
// them again, and nothing is retried.
[ExcludeFromCodeCoverage]
public static class ParameterNameMemoryTests
{
	static DerivedParameterNameTests.ServerError Rejected() => new();

	// One procedure on one connection: every Run is a new command whose provider reports `declared` right now, so a test can change what the procedure declares between two runs.
	sealed class Procedure(string name)
	{
		public Procedure(string name, ConnectionProbe probe) : this(name) => Probe = probe;

		public ConnectionProbe Probe { get; private init; } = new(ConnectionState.Open);

		public int Lookups { get; private set; }

		// With a failure, the command is built and the function that runs it throws, as a server rejecting the call does.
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

	static void AsyncRegion(ExpressiveDbCommand c) => c.AddParam(value: 1, expression: "filter.Region");

	// ---- read once, kept ----

	[Fact]
	public static void TheNames_AreReadOnTheFirstCall_AndKept()
	{
		var procedure = new Procedure("dbo.kept");

		for (int i = 0; i < 3; i++)
			Assert.Equal(["@region"], procedure.Run(["@region"], Region));

		Assert.Equal(1, procedure.Lookups);
	}

	[Fact]
	public static void AnAnswerOfNoNames_IsKeptToo_AndArgumentsAreSentAsWritten()
	{
		var procedure = new Procedure("dbo.unreadable");

		for (int i = 0; i < 3; i++)
			Assert.Equal(["Region"], procedure.Run([], Region));

		Assert.Equal(1, procedure.Lookups);

		Assert.Throws<DerivedParameterNameTests.ServerError>(() => procedure.Run([], Region, Rejected()));
		Assert.Equal(["@region"], procedure.Run(["@region"], Region)); // read again, and now the procedure answers
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void AMemberTheNamesDoNotDeclare_IsLeftOut_AndNothingIsReadAgain()
	{
		var procedure = new Procedure("dbo.gained_late");
		var args = new { A = 1, B = 2 };

		Assert.Equal(["@a"], procedure.Run(["@a"], c => c.AddParams(args)));
		// The procedure gains @b with a default: no call fails, so nothing is read and B is left out.
		Assert.Equal(["@a"], procedure.Run(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(1, procedure.Lookups);

		// A failed call forgets the names: the next one reads them and sends B.
		Assert.Throws<DerivedParameterNameTests.ServerError>(() => procedure.Run(["@a", "@b"], c => c.AddParams(args), Rejected()));
		Assert.Equal(["@a", "@b"], procedure.Run(["@a", "@b"], c => c.AddParams(args)));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void ALessSpecificName_IsKept_WhileCallsSucceed()
	{
		var procedure = new Procedure("dbo.less_specific");

		Assert.Equal(["@id"], procedure.Run(["@id"], CustomerId));
		Assert.Equal(["@id"], procedure.Run(["@id", "@customer_id"], CustomerId));
		Assert.Equal(1, procedure.Lookups);
	}

	// ---- failures while the call is built ----

	[Fact]
	public static void AnArgumentTheKeptNamesDoNotMatch_Fails_AndTheNextCallReadsThem()
	{
		var procedure = new Procedure("dbo.miss");

		Assert.Equal(["@region"], procedure.Run(["@region"], Region));
		Assert.Throws<InvalidOperationException>(() => procedure.Run(["@company"], Company));
		Assert.Equal(1, procedure.Lookups); // not read again before failing

		Assert.Equal(["@company"], procedure.Run(["@company"], Company));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static void AnAmbiguity_Fails_AndTheNextCallReadsTheNames()
	{
		var procedure = new Procedure("dbo.ambiguous");

		Assert.Throws<InvalidOperationException>(() => procedure.Run(["@p_author", "@in_author"], Author));
		Assert.Equal(["@p_author"], procedure.Run(["@p_author"], Author));
		Assert.Equal(2, procedure.Lookups);
	}

	// ---- failures once the call is built ----

	[Fact]
	public static void ARejectedCall_ForgetsTheNames_IsNotRetried_AndPassesItsException()
	{
		var procedure = new Procedure("dbo.rejected");
		var failure = Rejected();

		procedure.Run(["@region"], Region);
		var thrown = Assert.Throws<DerivedParameterNameTests.ServerError>(() => procedure.Run(["@region"], Region, failure));

		Assert.Same(failure, thrown);
		Assert.Equal(1, procedure.Lookups); // the failed call used what was kept and was not run again
		procedure.Run(["@region"], Region);
		procedure.Run(["@region"], Region);
		Assert.Equal(2, procedure.Lookups);
	}

	// Reading rows, converting values, a caller's own exception and a cancellation are not the database refusing the call.
	[Theory]
	[InlineData(typeof(OperationCanceledException))]
	[InlineData(typeof(TaskCanceledException))]
	[InlineData(typeof(InvalidCastException))]
	[InlineData(typeof(InvalidOperationException))]
	[InlineData(typeof(TimeoutException))]
	public static void AnyOtherFailureAfterTheCallIsBuilt_KeepsTheNames(Type kind)
	{
		var procedure = new Procedure("dbo.keeps_" + kind.Name);
		var failure = (Exception)Activator.CreateInstance(kind)!;

		procedure.Run(["@region"], Region);
		Assert.Same(failure, Assert.ThrowsAny<Exception>(() => procedure.Run(["@region"], Region, failure)));
		procedure.Run(["@region"], Region);

		Assert.Equal(1, procedure.Lookups);
	}

	[Fact]
	public static void ARenamedParameter_FailsOnce_AndTheNextCallSendsTheNewName()
	{
		var procedure = new Procedure("dbo.renamed");

		Assert.Equal(["@region"], procedure.Run(["@region"], Region));
		// The kept name still matches, so it is sent; the server rejects it.
		Assert.Throws<DerivedParameterNameTests.ServerError>(() => procedure.Run(["@in_region"], Region, Rejected()));
		Assert.Equal(["@in_region"], procedure.Run(["@in_region"], Region));
		Assert.Equal(2, procedure.Lookups);
	}

	[Fact]
	public static async Task ARejectedCall_OnTheAsyncPath_ForgetsTheNames()
	{
		var procedure = new AsyncProcedure("dbo.async_rejected");

		await procedure.RunAsync(["@region"], AsyncRegion);
		await Assert.ThrowsAsync<DerivedParameterNameTests.ServerError>(() => procedure.RunAsync(["@region"], AsyncRegion, Rejected()));
		Assert.Equal(1, procedure.Lookups);

		Assert.Equal(["@in_region"], await procedure.RunAsync(["@in_region"], AsyncRegion));
		Assert.Equal(2, procedure.Lookups);
		Assert.Equal(0, procedure.SyncLookups);
	}

	[Fact]
	public static async Task ACanceledCall_OnTheAsyncPath_KeepsTheNames()
	{
		var procedure = new AsyncProcedure("dbo.async_canceled");

		await procedure.RunAsync(["@region"], AsyncRegion);
		await Assert.ThrowsAnyAsync<OperationCanceledException>(() => procedure.RunAsync(["@region"], AsyncRegion, new OperationCanceledException()));
		await procedure.RunAsync(["@region"], AsyncRegion);

		Assert.Equal(1, procedure.Lookups);
	}

	[Fact]
	public static void ARejectedCall_OnAFactorysCommand_ForgetsTheNames()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var factory = DbConnectionFactory.Create<DbConnection>(() => new ServerConnection("alpha", "sales", db));

		Assert.Equal(1, Lookups(factory, "dbo.pooled_fails"));
		db.Failure = Rejected();
		Assert.Throws<DerivedParameterNameTests.ServerError>(() => Lookups(factory, "dbo.pooled_fails"));
		db.Failure = null;

		Assert.Equal(1, Lookups(factory, "dbo.pooled_fails"));
		Assert.Equal(0, Lookups(factory, "dbo.pooled_fails"));
	}

	[Fact]
	public static async Task ARejectedCall_OnAFactorysCommand_OnTheAsyncPath_ForgetsTheNames()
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
		db.Failure = Rejected();
		await Assert.ThrowsAsync<DerivedParameterNameTests.ServerError>(Reads);
		db.Failure = null;

		Assert.Equal(1, await Reads());
		Assert.Equal(0, await Reads());
	}

	// A failure forgets what the failed call used, not what has been read since.
	[Fact]
	public static void AFailure_LeavesNamesReadSinceTheCallBegan()
	{
		var procedure = new Procedure("dbo.replaced_meanwhile");
		procedure.Run(["@region"], Region);

		var failing = new DerivedParameterNameTests.ProcCommand(procedure.Probe.Connection, CommandType.StoredProcedure, "dbo.replaced_meanwhile", "@region");
		failing.AddParam(value: 1, expression: "filter.Region");
		var elsewhere = new Procedure("dbo.replaced_meanwhile", procedure.Probe);
		Assert.Throws<DerivedParameterNameTests.ServerError>(() => ((IExecuteCommandSync)failing).Execute(_ =>
		{
			// While this call runs, another is rejected (the set is forgotten) and a third reads the names again.
			Assert.Throws<DerivedParameterNameTests.ServerError>(() => elsewhere.Run(["@region"], Region, Rejected()));
			elsewhere.Run(["@company"], Company);
			throw Rejected();
		}));

		var after = new Procedure("dbo.replaced_meanwhile", procedure.Probe);
		after.Run(["@never"], Company);
		Assert.Equal(0, after.Lookups);
	}

	[Fact]
	public static void AFailure_OfOneProcedure_DoesNotTouchAnother()
	{
		var procedure = new Procedure("dbo.one");
		var other = new Procedure("dbo.two", procedure.Probe);

		procedure.Run(["@region"], Region);
		other.Run(["@region"], Region);
		Assert.Throws<DerivedParameterNameTests.ServerError>(() => other.Run(["@region"], Region, Rejected()));
		procedure.Run(["@region"], Region);

		Assert.Equal(1, procedure.Lookups);
	}

	// A lookup that fails keeps nothing: the next call looks again.
	sealed class FailingLookup(IDbConnection connection, string procedureName, Func<ImmutableArray<string>> lookup)
		: ExpressiveCommand(connection, CommandType.StoredProcedure, procedureName)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(IDbConnection connection, string procedure) => lookup();
	}

	[Fact]
	public static void ALookupThatFails_KeepsNothing()
	{
		var probe = new ConnectionProbe(ConnectionState.Open);
		int lookups = 0;
		bool fail = true;
		ImmutableArray<string> Lookup()
		{
			lookups++;
			return fail ? throw Rejected() : ["@region"];
		}

		void Run() => new FailingLookup(probe.Connection, "dbo.failing_lookup", Lookup).AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();

		Assert.Throws<DerivedParameterNameTests.ServerError>(Run);
		fail = false;
		Run();
		Run();

		Assert.Equal(2, lookups);
		Assert.Equal(["@region", "@region"], probe.Parameters.Select(p => p.ParameterName));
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
	public static void NamesReadInsideATransaction_AreKeptByTheConnection_EvenIfItRollsBack()
	{
		var probe = new ConnectionProbe(ConnectionState.Open);
		var transaction = Substitute.For<IDbTransaction>();
		transaction.Connection.Returns(probe.Connection);

		var inside = new TransactionCommand(transaction, "dbo.rolled_back", "@region");
		inside.AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();
		Assert.Equal(1, inside.Lookups);
		Assert.Same(transaction, inside.LookedUpIn); // the lookup ran inside the transaction
		transaction.Rollback();                     // whatever the transaction created or changed is gone, and nothing here is told

		// The next command on that connection finds the names kept: the provider is not asked, and the answer is what the rolled-back transaction saw.
		var after = new DerivedParameterNameTests.ProcCommand(probe.Connection, CommandType.StoredProcedure, "dbo.rolled_back", "@something_else");
		after.AddParam(value: 1, expression: "filter.Region").ExecuteNonQuery();

		Assert.Equal(0, after.Lookups);
		Assert.Equal(["@region", "@region"], probe.Parameters.Select(p => p.ParameterName));
	}

	// ---- what a name is kept under ----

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
	public static void KeptNames_AreKeyedByServerDatabaseAndProcedure_OnOneFactory()
	{
		string server = "alpha", database = "sales";
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var factory = DbConnectionFactory.Create<DbConnection>(() => new ServerConnection(server, database, db));

		Assert.Equal(1, Lookups(factory, "dbo.p")); // the first read
		Assert.Equal(0, Lookups(factory, "dbo.p")); // kept

		server = "beta";
		Assert.Equal(1, Lookups(factory, "dbo.p")); // the same name on another server is another procedure
		Assert.Equal(0, Lookups(factory, "dbo.p"));

		server = "alpha";
		database = "hr";
		Assert.Equal(1, Lookups(factory, "dbo.p")); // another database on the first server

		database = "sales";
		Assert.Equal(0, Lookups(factory, "dbo.p")); // back on the first: still kept

		server = "ALPHA";
		database = "SALES";
		Assert.Equal(0, Lookups(factory, "dbo.p")); // server and database ignore case
		Assert.Equal(1, Lookups(factory, "DBO.P")); // the procedure does not: a case-sensitive database can hold both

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
