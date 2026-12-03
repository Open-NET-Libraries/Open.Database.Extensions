extern alias mssql;

using System.Data.Common;
using Microsoft.Data.SqlClient;
using MsCommand = mssql::Open.Database.Extensions.ExpressiveSqlCommand;
using MsExtensions = mssql::Open.Database.Extensions.SqlConnectionExtensions;
using LegacyCommand = global::Open.Database.Extensions.ExpressiveSqlCommand;
using LegacyExtensions = global::Open.Database.Extensions.SqlConnectionExtensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A procedure's parameter names are read once per source of connections
// (the factory, the pool or the function a command is made from) and then
// kept. Commands made from the same source share what it kept, so only the
// first run pays for the read. Reads are counted at the provider: each one is
// a GetSchema call on the connection.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class NameCacheSourceTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	sealed class Reads
	{
		public int Count { get; set; }

		// A server name of its own, so what a test shares under a procedure name with a
		// schema is not found by another test.
		public string DataSource { get; } = NameServer.Unique();

		// What every command run on a connection of this source throws, when set.
		public Exception? Failure { get; set; }
	}

	sealed class FakeDbException(string message) : DbException(message);

	sealed class SchemaConnection(Reads reads) : DbConnection
	{
		readonly DerivedParameterNameTests.RecordingDbCommand _command = new() { Failure = reads.Failure };

		[AllowNull]
		public override string ConnectionString { get; set; } = "";
		public override string Database
			=> "fake";
		public override string DataSource
			=> reads.DataSource;
		public override string ServerVersion
			=> "1.0";
		public override ConnectionState State
			=> ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
			=> throw new NotSupportedException();
		protected override DbCommand CreateDbCommand()
			=> _command;

		public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
		{
			reads.Count++;
			var table = new DataTable("ProcedureParameters");
			table.Columns.Add("SPECIFIC_SCHEMA", typeof(string));
			table.Columns.Add("SPECIFIC_NAME", typeof(string));
			table.Columns.Add("ORDINAL_POSITION", typeof(int));
			table.Columns.Add("PARAMETER_NAME", typeof(string));
			table.Rows.Add("dbo", "proc", 1, "@region");
			return table;
		}
	}

	// Implements only the non-generic interface: no IDbConnectionFactory<T>.
	sealed class PlainFactory(Reads reads) : IDbConnectionFactory
	{
		public IDbConnection Create()
			=> new SchemaConnection(reads);
	}

	// Implements only the non-generic interface: no IDbConnectionPool<T>.
	sealed class PlainPool(Reads reads) : IDbConnectionPool
	{
		public IDbConnection Take()
			=> new SchemaConnection(reads);

		public void Give(IDbConnection connection)
			=> connection.Dispose();
	}

	sealed class TypedFactory(Reads reads) : IDbConnectionFactory<SchemaConnection>
	{
		public SchemaConnection Create()
			=> new(reads);

		IDbConnection IDbConnectionFactory.Create()
			=> Create();
	}

	// Two delegates on one object: instance methods that create connections.
	sealed class Maker(Reads reads)
	{
		public SchemaConnection Create()
			=> new(reads);

		public SchemaConnection CreateAnother()
			=> new(reads);
	}

	static readonly Reads Shared = new();

	static IDbConnection CreateShared()
		=> new SchemaConnection(Shared);

	static Func<IDbConnection> NonCapturingA()
		=> () => new SchemaConnection(Shared);

	static Func<IDbConnection> NonCapturingB()
		=> () => new SchemaConnection(Shared);

	// Captures reads: each call makes a closure of its own.
	static Func<IDbConnection> Capturing(Reads reads)
		=> () => new SchemaConnection(reads);

	static void Run(ExpressiveCommand command)
		=> command.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQuery();

	static async Task RunAsync(ExpressiveDbCommand command)
		=> await command.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQueryAsync(Token);

	static async Task RunAsync(MsCommand command)
		=> await command.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQueryAsync(Token);

#pragma warning disable CS0618 // System.Data.SqlClient is obsolete; it is one of the two packages under test
	static async Task RunAsync(LegacyCommand command)
		=> await command.AddParam(value: 1, expression: "filter.Region")
			.ExecuteNonQueryAsync(Token);
#pragma warning restore CS0618

	static string Procedure()
		=> ParameterNameHarness.NewProcedure();

	// A name with a schema is shared by server and database whatever its source is
	// (NameCacheSharedTierTests); one without stays with its source, which is what the
	// tests of distinct sources need.
	static string Unqualified()
		=> Procedure()["dbo.".Length..];

	// ---- a non-generic factory ----

	[Fact]
	public static void TwoCommands_FromOneNonGenericFactory_ReadTheNamesOnce()
	{
		var reads = new Reads();
		var factory = new PlainFactory(reads);
		string procedure = Procedure();

		Run(new ExpressiveCommand(factory, CommandType.StoredProcedure, procedure));
		Run(new ExpressiveCommand(factory, CommandType.StoredProcedure, procedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static void TwoCommands_FromOneNonGenericFactoryExtensions_ReadTheNamesOnce()
	{
		var reads = new Reads();
		var factory = new PlainFactory(reads);
		string procedure = Procedure();

		Run(factory.StoredProcedure(procedure));
		Run(factory.Command(procedure, CommandType.StoredProcedure));

		Assert.Equal(1, reads.Count);
	}

	// ---- a non-generic pool ----

	[Fact]
	public static void TwoCommands_FromOneNonGenericPool_ReadTheNamesOnce()
	{
		var reads = new Reads();
		var pool = new PlainPool(reads);
		string procedure = Procedure();

		Run(new ExpressiveCommand(pool, CommandType.StoredProcedure, procedure));
		Run(new ExpressiveCommand(pool, CommandType.StoredProcedure, procedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static void TwoCommands_FromOneNonGenericPoolExtensions_ReadTheNamesOnce()
	{
		var reads = new Reads();
		var pool = new PlainPool(reads);
		string procedure = Procedure();

		Run(pool.StoredProcedure(procedure));
		Run(pool.Command(procedure, CommandType.StoredProcedure));

		Assert.Equal(1, reads.Count);
	}

	// ---- a function ----

	[Fact]
	public static void TwoCommands_FromOneFunctionConstructor_ReadTheNamesOnce()
	{
		var reads = new Reads();
		Func<IDbConnection> create = Capturing(reads);
		string procedure = Procedure();

		Run(new ExpressiveCommand(create, CommandType.StoredProcedure, procedure));
		Run(new ExpressiveCommand(create, CommandType.StoredProcedure, procedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static void TwoCommands_FromOneFunctionStoredProcedure_ReadTheNamesOnce()
	{
		var reads = new Reads();
		Func<IDbConnection> create = Capturing(reads);
		string procedure = Procedure();

		Run(create.StoredProcedure(procedure));
		Run(create.StoredProcedure(procedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static void TwoCommands_FromOneFunctionCommand_ReadTheNamesOnce()
	{
		var reads = new Reads();
		Func<IDbConnection> create = Capturing(reads);
		string procedure = Procedure();

		Run(create.Command(procedure, CommandType.StoredProcedure));
		Run(create.Command(procedure, CommandType.StoredProcedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static void TwoCommands_FromOneFunctionAsPool_ReadTheNamesOnce()
	{
		var reads = new Reads();
		Func<IDbConnection> create = Capturing(reads);
		string procedure = Procedure();

		IDbConnectionPool first = create.AsPool();
		IDbConnectionPool second = create.AsPool();

		Run(first.StoredProcedure(procedure));
		Run(second.StoredProcedure(procedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static async Task TwoCommands_FromOneTypedFunction_ReadTheNamesOnce()
	{
		var reads = new Reads();
		Func<SchemaConnection> create = () => new(reads);
		string procedure = Procedure();

		await RunAsync(create.StoredProcedure(procedure));
		await RunAsync(create.StoredProcedure(procedure));

		Assert.Equal(1, reads.Count);
	}

	[Fact]
	public static async Task TwoCommands_FromOneTypedFactory_ReadTheNamesOnce()
	{
		var reads = new Reads();
		var factory = new TypedFactory(reads);
		string procedure = Procedure();

		await RunAsync(factory.StoredProcedure(procedure));
		await RunAsync(factory.StoredProcedure(procedure));

		Assert.Equal(1, reads.Count);
	}

	// ---- SQL Server packages: the second run of a command from one function
	// is cheaper by the schema read ----

	// Round trips the connections of one function made, summed when each
	// closes; reset by Take.
	sealed class Trips
	{
		long _sum;

		public long Take()
			=> Interlocked.Exchange(ref _sum, 0);

		public void Add(long trips)
			=> Interlocked.Add(ref _sum, trips);
	}

	static Func<SqlConnection> CountingMs(Trips trips)
		=> () =>
		{
			SqlConnection connection = LocalDbFixture.Create();
			connection.StatisticsEnabled = true;
			connection.StateChange += (_, e) =>
			{
				if (e.CurrentState == ConnectionState.Closed)
				{
					trips.Add((long)connection.RetrieveStatistics()["ServerRoundtrips"]!);
				}
			};
			return connection;
		};

#pragma warning disable CS0618 // System.Data.SqlClient is obsolete; it is one of the two packages under test
	static Func<System.Data.SqlClient.SqlConnection> CountingLegacy(Trips trips)
		=> () =>
		{
			var connection = new System.Data.SqlClient.SqlConnection(LocalDbFixture.ConnectionString)
			{
				StatisticsEnabled = true,
			};
			connection.StateChange += (_, e) =>
			{
				if (e.CurrentState == ConnectionState.Closed)
				{
					trips.Add((long)connection.RetrieveStatistics()["ServerRoundtrips"]!);
				}
			};
			return connection;
		};
#pragma warning restore CS0618

	[Fact]
	public static async Task TwoCommands_FromOneSqlServerFunction_ReadTheNamesOnce()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = LocalDbFixture.CreateProcedure("@region int");
		string name = "dbo." + procedure.Name;
		var trips = new Trips();
		Func<SqlConnection> create = CountingMs(trips);

		await RunAsync(MsExtensions.StoredProcedure(create, name));
		long first = trips.Take();
		await RunAsync(MsExtensions.StoredProcedure(create, name));
		long second = trips.Take();
		await RunAsync(
			MsExtensions.Command(create, name, CommandType.StoredProcedure));
		long third = trips.Take();

		Assert.True(first > 0);
		Assert.True(second < first, $"The second command paid for the names again: {first} round trips, then {second}.");
		Assert.Equal(second, third);
	}

#pragma warning disable CS0618 // System.Data.SqlClient is obsolete; it is one of the two packages under test
	[Fact]
	public static async Task TwoCommands_FromOneLegacySqlServerFunction_ReadTheNamesOnce()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = LocalDbFixture.CreateProcedure("@region int");
		string name = "dbo." + procedure.Name;
		var trips = new Trips();
		Func<System.Data.SqlClient.SqlConnection> create = CountingLegacy(trips);

		await RunAsync(LegacyExtensions.StoredProcedure(create, name));
		long first = trips.Take();
		await RunAsync(LegacyExtensions.StoredProcedure(create, name));
		long second = trips.Take();
		await RunAsync(
			LegacyExtensions.Command(create, name, CommandType.StoredProcedure));
		long third = trips.Take();

		Assert.True(first > 0);
		Assert.True(second < first, $"The second command paid for the names again: {first} round trips, then {second}.");
		Assert.Equal(second, third);
	}
#pragma warning restore CS0618

	// ---- distinct sources stay distinct (for a name without a schema) ----

	[Fact]
	public static void CommandsFromDifferentNonGenericFactories_DoNotShareTheirNames()
	{
		var reads = new Reads();
		string procedure = Unqualified();

		Run(new ExpressiveCommand(new PlainFactory(reads), CommandType.StoredProcedure, procedure));
		Run(new ExpressiveCommand(new PlainFactory(reads), CommandType.StoredProcedure, procedure));

		Assert.Equal(2, reads.Count);
	}

	[Fact]
	public static void CommandsFromDifferentNonGenericPools_DoNotShareTheirNames()
	{
		var reads = new Reads();
		string procedure = Unqualified();

		Run(new ExpressiveCommand(new PlainPool(reads), CommandType.StoredProcedure, procedure));
		Run(new ExpressiveCommand(new PlainPool(reads), CommandType.StoredProcedure, procedure));

		Assert.Equal(2, reads.Count);
	}

	[Fact]
	public static void CommandsFromDifferentFunctions_DoNotShareTheirNames()
	{
		var reads = new Reads();
		string procedure = Unqualified();

		Run(Capturing(reads).StoredProcedure(procedure));
		Run(Capturing(reads).StoredProcedure(procedure));

		Assert.Equal(2, reads.Count);
	}

	// ---- limits of the function identity, pinned as they are ----

	// A function built twice over a captured local or parameter is two
	// sources: its target is a closure made per build.
	[Fact]
	public static void ACapturingLambdaBuiltTwice_IsTwoSources()
	{
		var reads = new Reads();
		string procedure = Unqualified();

		Run(Capturing(reads).StoredProcedure(procedure));
		Run(Capturing(reads).StoredProcedure(procedure));

		Assert.Equal(2, reads.Count);
	}

	// Lambdas that capture nothing are instance methods of one class the
	// compiler makes, so that object is their target and they are one source,
	// whatever they connect to: the same procedure name through two of them
	// is read once. This pins what the compiler does today, not a contract.
	[Fact]
	public static void TwoNonCapturingLambdasOfOneClass_ShareOneSource()
	{
		Shared.Count = 0;
		string procedure = Procedure();

		Run(NonCapturingA().StoredProcedure(procedure));
		Run(NonCapturingB().StoredProcedure(procedure));

		Assert.Equal(1, Shared.Count);
	}

	// A method group of a static method has no target, so the delegate itself
	// is the source. The compiler currently reuses one delegate for the same
	// static method, so converting it twice gives one source; that is the
	// compiler's behavior today, not a contract.
	[Fact]
	public static void AStaticMethodGroupConvertedTwice_IsOneSource()
	{
		Shared.Count = 0;
		string procedure = Procedure();

		Func<IDbConnection> first = CreateShared;
		Func<IDbConnection> second = CreateShared;

		Run(first.StoredProcedure(procedure));
		Run(second.StoredProcedure(procedure));

		Assert.Equal(1, Shared.Count);
	}

	// Two delegates of one object are one source: the object is the identity, not the method.
	[Fact]
	public static void TwoInstanceMethodsOfOneObject_ShareOneSource()
	{
		var reads = new Reads();
		var maker = new Maker(reads);
		string procedure = Procedure();

		Run(new ExpressiveCommand(maker.Create, CommandType.StoredProcedure, procedure));
		Run(new ExpressiveCommand(maker.CreateAnother, CommandType.StoredProcedure, procedure));

		Assert.Equal(1, reads.Count);
	}

	// A DbException from the database forgets the names the shared set holds,
	// so the next command, from any command of that source, reads again.
	[Fact]
	public static void ADbException_ForgetsTheSharedNames()
	{
		var reads = new Reads();
		var factory = new PlainFactory(reads);
		string procedure = Procedure();

		Run(new ExpressiveCommand(factory, CommandType.StoredProcedure, procedure));
		Assert.Equal(1, reads.Count);

		reads.Failure = new FakeDbException("rejected");
		Assert.Throws<FakeDbException>(
			() => Run(new ExpressiveCommand(factory, CommandType.StoredProcedure, procedure)));

		reads.Failure = null;
		Run(new ExpressiveCommand(factory, CommandType.StoredProcedure, procedure));

		Assert.Equal(2, reads.Count);
	}

	// ---- what a source that is gone leaves behind ----

	static WeakReference RunFromAFactory(string procedure)
	{
		var factory = new PlainFactory(new Reads());
		Run(new ExpressiveCommand(factory, CommandType.StoredProcedure, procedure));
		Run(factory.StoredProcedure(procedure));
		return new WeakReference(factory);
	}

	[Fact]
	public static void AFactory_IsNotKeptAliveByItsRememberedNames()
	{
		WeakReference weak = RunFromAFactory(Procedure());
		for (int i = 0; i < 3 && weak.IsAlive; i++)
		{
			GC.Collect();
			GC.WaitForPendingFinalizers();
			GC.Collect();
		}

		Assert.False(weak.IsAlive);
	}

	// ---- a null source, as each entry point answers it ----

	static string Refusal(Action act)
	{
		Exception ex = Assert.ThrowsAny<Exception>(act);
		return ex is ArgumentNullException named
			? $"{nameof(ArgumentNullException)}:{named.ParamName}"
			: ex.GetType().Name;
	}

	[Fact]
	public static void ANullSource_IsRefused_ByNamingTheParameter()
	{
		Assert.Equal("ArgumentNullException:connectionFactory", Refusal(() => _ = new ExpressiveCommand((IDbConnectionFactory)null!, CommandType.StoredProcedure, "proc")));
		Assert.Equal("ArgumentNullException:source", Refusal(() => _ = new ExpressiveCommand((IDbConnectionPool)null!, CommandType.StoredProcedure, "proc")));
		Assert.Equal("ArgumentNullException:connFactory", Refusal(() => _ = new ExpressiveCommand((Func<IDbConnection>)null!, CommandType.StoredProcedure, "proc")));
	}

	[Fact]
	public static void ANullSource_IsRefused_ByTheCoreExtensions()
	{
		Assert.Equal("ArgumentNullException:factory", Refusal(() => ((Func<IDbConnection>)null!).StoredProcedure("proc")));
		Assert.Equal("ArgumentNullException:factory", Refusal(() => ((Func<IDbConnection>)null!).Command("proc", CommandType.StoredProcedure)));
		Assert.Equal("ArgumentNullException:factory", Refusal(() => ((Func<SchemaConnection>)null!).StoredProcedure("proc")));
		Assert.Equal("ArgumentNullException:factory", Refusal(() => ((Func<SchemaConnection>)null!).Command("proc", CommandType.StoredProcedure)));
	}

	[Fact]
	public static void ANullFunction_IsRefused_BySqlServerExtensions()
	{
		Assert.Equal("ArgumentNullException:factory", Refusal(() => MsExtensions.StoredProcedure((Func<SqlConnection>)null!, "proc")));
		Assert.Equal("ArgumentNullException:factory", Refusal(() => MsExtensions.Command((Func<SqlConnection>)null!, "proc", CommandType.StoredProcedure)));
#pragma warning disable CS0618 // System.Data.SqlClient is obsolete; it is one of the two packages under test
		Assert.Equal("ArgumentNullException:factory", Refusal(() => LegacyExtensions.StoredProcedure((Func<System.Data.SqlClient.SqlConnection>)null!, "proc")));
		Assert.Equal("ArgumentNullException:factory", Refusal(() => LegacyExtensions.Command((Func<System.Data.SqlClient.SqlConnection>)null!, "proc", CommandType.StoredProcedure)));
#pragma warning restore CS0618
	}
}
