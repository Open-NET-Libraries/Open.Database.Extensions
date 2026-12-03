using System.Data.Common;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Tests;

#nullable enable

/// <summary>
/// What a repeat execution costs when the parameter names are derived (<c>AddParam(value)</c>, <c>AddParams(object)</c>) compared with the hand-written
/// <c>AddParam("@name", value)</c> measured in the same run, and the behaviour that the cost work must not change. Everything runs on in-memory fakes.
/// </summary>
[Collection("Heap measurements")]
[ExcludeFromCodeCoverage]
public static class DerivedNameCostTests
{
	// ---- measuring ----

	// Bytes per call: after a warm-up, the smallest of three rounds of 1,000 calls (the allocated-bytes counter of this thread is exact, so only a stray JIT or GC adds noise).
	internal static long BytesPerCall(Action call)
	{
		for (int i = 0; i < 100; i++) call();
		long best = long.MaxValue;
		for (int round = 0; round < 3; round++)
		{
			long before = GC.GetAllocatedBytesForCurrentThread();
			for (int i = 0; i < 1000; i++) call();
			best = Math.Min(best, (GC.GetAllocatedBytesForCurrentThread() - before) / 1000);
		}

		return best;
	}

	// What the derived version may cost beyond the hand-written one: the two differ by no more than a rounding of the measurement.
	const int Slack = 16;

	// The numbers are carried by the failure message; when ODE_ALLOC_LOG names a file they are also appended there, so a passing run can be read too.
	static void Report(string label, long derived, long explicitName)
	{
		string line = $"{label}: derived {derived} B, explicit {explicitName} B, difference {derived - explicitName} B";
		if (Environment.GetEnvironmentVariable("ODE_ALLOC_LOG") is { Length: > 0 } path) File.AppendAllText(path, line + Environment.NewLine);
	}

	internal static void AssertWithinBudget(string label, long derived, long explicitName)
	{
		Report(label, derived, explicitName);
		Assert.True(derived <= explicitName + Slack, $"{label}: derived {derived} B per call, explicit {explicitName} B, budget explicit + {Slack}.");
	}

	// ---- the fakes ----

	sealed class Filter
	{
		public int OrderId { get; set; } = 5;
		public int CustomerId { get; set; } = 7;
		public DateTime StartDate { get; set; } = new(2026, 1, 2);
	}

	sealed class Args
	{
		public int OrderId { get; set; } = 5;
		public int CustomerId { get; set; } = 7;
		public DateTime StartDate { get; set; } = new(2026, 1, 2);
	}

	sealed class NamedDbCommand(DbConnection connection, CommandType type, string text, ImmutableArray<string> names)
		: ExpressiveDbCommand(connection, type, text)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure) => names;

		protected override ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(DbConnection connection, string procedure, CancellationToken cancellationToken) => new(names);
	}

	// One connection and one procedure for the whole measurement, so the names are read once and every later run is a repeat.
	sealed class Rig
	{
		static readonly ImmutableArray<string> Real =
		[
			"@order_id", "@customer_id", "@start_date", "@end_date", "@status", "@page", "@page_size", "@sort", "@region", "@flag",
		];

		readonly DerivedParameterNameTests.RecordingDbCommand _db = new();
		readonly DbConnection _connection;
		readonly CommandType _type;
		readonly string _procedure = ParameterNameHarness.NewProcedure();

		public Rig(CommandType type)
		{
			_type = type;
			_connection = new DerivedParameterNameTests.OpenDbConnection(_db);
		}

		public NamedDbCommand Command() => new(_connection, _type, _procedure, Real);

		public NamedDbCommand Command(string text) => new(_connection, _type, text, Real);

		public string[] Sent => [.. _db.Sent.Select(p => p.ParameterName)];

		public void Run(ExpressiveDbCommand command)
		{
			command.ExecuteNonQuery();
			_db.Sent.Clear();
		}

		// Runs the command and returns the names it sent.
		public string[] RunAndRead(ExpressiveDbCommand command)
		{
			command.ExecuteNonQuery();
			string[] sent = Sent;
			_db.Sent.Clear();
			return sent;
		}

		public void RunThroughAsyncApi(ExpressiveDbCommand command)
		{
			command.ExecuteNonQueryAsync().AsTask().GetAwaiter().GetResult();
			_db.Sent.Clear();
		}
	}

	const string Sql = "select * from orders where order_id = @order_id and customer_id = @customer_id and start_date >= @start_date";

	// ---- stored procedure, AddParam(value) ----

	[Fact]
	public static void StoredProcedure_PlainLocals_DerivedCostsNoMoreThanExplicit()
	{
		var rig = new Rig(CommandType.StoredProcedure);
		const int orderId = 5, customerId = 7;
		var startDate = new DateTime(2026, 1, 2);

		long derived = BytesPerCall(() => rig.Run(rig.Command().AddParam(orderId).AddParam(customerId).AddParam(startDate)));
		long explicitName = BytesPerCall(() => rig.Run(rig.Command().AddParam("@order_id", orderId).AddParam("@customer_id", customerId).AddParam("@start_date", startDate)));

		AssertWithinBudget("stored procedure, three plain locals", derived, explicitName);
	}

	[Fact]
	public static void StoredProcedure_MemberChains_DerivedCostsNoMoreThanExplicit()
	{
		var rig = new Rig(CommandType.StoredProcedure);
		var filter = new Filter();

		long derived = BytesPerCall(() => rig.Run(rig.Command().AddParam(filter.OrderId).AddParam(filter.CustomerId).AddParam(filter.StartDate)));
		long explicitName = BytesPerCall(() => rig.Run(rig.Command().AddParam("@order_id", filter.OrderId).AddParam("@customer_id", filter.CustomerId).AddParam("@start_date", filter.StartDate)));

		AssertWithinBudget("stored procedure, three member chains", derived, explicitName);
	}

	// ---- stored procedure, AddParams(object) ----

	[Fact]
	public static void StoredProcedure_AddParamsObject_CostsNoMoreThanExplicit()
	{
		var rig = new Rig(CommandType.StoredProcedure);
		var args = new Args();

		long derived = BytesPerCall(() => rig.Run(rig.Command().AddParams(args)));
		long explicitName = BytesPerCall(() => rig.Run(rig.Command().AddParam("@order_id", args.OrderId).AddParam("@customer_id", args.CustomerId).AddParam("@start_date", args.StartDate)));

		AssertWithinBudget("stored procedure, AddParams with three members", derived, explicitName);
	}

	// ---- text command ----

	[Fact]
	public static void Text_LiteralSql_DerivedCostsNoMoreThanExplicit()
	{
		var rig = new Rig(CommandType.Text);
		const int orderId = 5, customerId = 7;
		var startDate = new DateTime(2026, 1, 2);

		long derived = BytesPerCall(() => rig.Run(rig.Command(Sql).AddParam(orderId).AddParam(customerId).AddParam(startDate)));
		long explicitName = BytesPerCall(() => rig.Run(rig.Command(Sql).AddParam("@order_id", orderId).AddParam("@customer_id", customerId).AddParam("@start_date", startDate)));

		AssertWithinBudget("text command, literal SQL", derived, explicitName);
	}

	// The SQL text is a new string object on every call (same characters), as when a query is put together at run time.
	// A derived name must cost no more than the hand-written one there too: a text that is not interned is scanned on every call, with nothing allocated or stored.
	// (Both versions build the text each call, so the difference is the cost of the names alone.)
	[Theory]
	[InlineData(1)]
	[InlineData(2)]
	[InlineData(4)]
	public static void Text_SqlBuiltOnEveryCall_DerivedCostsNoMoreThanExplicit(int count)
	{
		var rig = new Rig(CommandType.Text);
		string sql = BuiltSql(count);
		const int p0 = 42, p2 = 7, p3 = 9;
		const long p1 = 1234567890123L;

		void Derived()
		{
			ExpressiveDbCommand command = rig.Command(new string(sql.AsSpan())).AddParam(p0);
			if (count >= 2) command.AddParam(p1);
			if (count >= 4) command.AddParam(p2).AddParam(p3);
			rig.Run(command);
		}

		void Explicit()
		{
			ExpressiveDbCommand command = rig.Command(new string(sql.AsSpan())).AddParam("@p0", p0);
			if (count >= 2) command.AddParam("@p1", p1);
			if (count >= 4) command.AddParam("@p2", p2).AddParam("@p3", p3);
			rig.Run(command);
		}

		AssertWithinBudget($"text command, SQL built on every call, {count} parameters", BytesPerCall(Derived), BytesPerCall(Explicit));

		ExpressiveDbCommand check = rig.Command(new string(sql.AsSpan())).AddParam(p0);
		if (count >= 2) check.AddParam(p1);
		if (count >= 4) check.AddParam(p2).AddParam(p3);
		string[] sent = rig.RunAndRead(check);
		Assert.Equal(Enumerable.Range(0, count).Select(i => "@p" + i), sent);
	}

	static string BuiltSql(int count)
	{
		string sql = "select * from t where @p0 > 0";
		for (int i = 1; i < count; i++) sql += " and @p" + i + " > 0";
		return sql;
	}

	// Many different texts (a query with a changing filter list, or with values written into it) are each resolved correctly,
	// however many there are: nothing is remembered about a short text.
	[Fact]
	public static void Text_ManyDistinctTexts_EachResolvesItsOwnNames()
	{
		var rig = new Rig(CommandType.Text);
		const int orderId = 5;
		for (int i = 0; i < 3000; i++)
		{
			ExpressiveDbCommand command = rig.Command($"select * from t{i} where order_id = @order_id").AddParam(orderId);
			Assert.Equal(["@order_id"], rig.RunAndRead(command));
		}
	}

	// ---- the scan of a text built at run time and the remembered set of an interned one answer the same ----

	// Each row: the text, an object whose members are the arguments, and the names that must be sent in order (null: the arguments are ambiguous and must throw).
	readonly record struct ParityRow(string Sql, object Args, string[]? Expected);

	static readonly ParityRow[] ParityRows =
	[
		new("select @id, @idx", new { id = 1, idx = 2 }, ["@id", "@idx"]),
		new("select @idx", new { id = 1 }, []),
		new("select @idx", new { id = 1, idx = 2 }, ["@idx"]),
		new("where a = @Id", new { id = 1 }, ["@Id"]),
		new("where a = @ID and b = @id and c = @Id", new { id = 1 }, ["@ID"]),
		new("where a = '@zz' and b = @b", new { zz = 1, b = 2 }, ["@b"]),
		new("where a = \"@zz\" and b = [@zz] and c = @b", new { zz = 1, b = 2 }, ["@b"]),
		new("-- @zz\nwhere b = @b", new { zz = 1, b = 2 }, ["@b"]),
		new("/* @zz */ where b = @b", new { zz = 1, b = 2 }, ["@b"]),
		new("select @@rowcount, @b", new { rowcount = 1, b = 2 }, ["@b"]),
		new("@a = 1 and 2 = @b", new { a = 1, b = 2 }, ["@a", "@b"]),
		new("where x = @company_serial_num", new { CompanySerialNum = 1 }, ["@company_serial_num"]),
		new("where x = @p_author and y = @pTitle", new { Author = 1, Title = 2 }, ["@p_author", "@pTitle"]),
		new("where x = @ab and y = @a_b", new { _ab = 1 }, null),
		new("where x = @ab and y = @AB and z = @c", new { ab = 1, c = 2 }, ["@ab", "@c"]),
		new("where x = 5", new { id = 1 }, ["id"]),
	];

	static (string[]? Sent, string? Error) Send(string sql, object args)
	{
		var rig = new Rig(CommandType.Text);
		try
		{
			return (rig.RunAndRead(rig.Command(sql).AddParams(args)), null);
		}
		catch (InvalidOperationException e)
		{
			return (null, e.Message);
		}
	}

	[Fact]
	public static void ScanAndRememberedSet_ResolveTheSameNames()
	{
		foreach (ParityRow row in ParityRows)
		{
			try
			{
				CheckParity(row.Sql, row.Args, row.Expected);
			}
			catch (Xunit.Sdk.XunitException e)
			{
				throw new InvalidOperationException($"Row '{row.Sql}': {e.Message}", e);
			}
		}
	}

	static void CheckParity(string sql, object args, string[]? expected)
	{
		// A new string is not interned, so it is scanned; the interned copy is parsed once and remembered.
		string built = new(sql.AsSpan());
		string interned = string.Intern(sql);
		Assert.False(ReferenceEquals(string.IsInterned(built), built));
		Assert.True(ReferenceEquals(string.IsInterned(interned), interned));

		(string[]? scanned, string? scanError) = Send(built, args);
		(string[]? remembered, string? rememberedError) = Send(interned, args);

		Assert.Equal(remembered, scanned);
		Assert.Equal(expected is null, scanError is not null);
		if (expected is null)
		{
			Assert.Equal(rememberedError, scanError);
			return;
		}

		Assert.Equal(expected, scanned);
	}

	// ---- interning: what decides between the two ----

	// The compiler marks its assemblies NoStringInterning, so that a literal is an interned object is checked here, not assumed.
	const string ConstSql = "select * from orders where order_id = @order_id";
	const string StaticLiteralSql = "select * from orders where order_id = @order_id and x = @x";
	static readonly string StaticBuiltSql = new("select * from orders where order_id = @order_id and y = @y".AsSpan());

	[Fact]
	public static void ALiteralAConstAndAStaticFieldOfOne_AreInternedObjects_AtRunTime()
	{
		const string literal = "select * from orders where order_id = @order_id and z = @z";
		Assert.Same(literal, string.IsInterned(literal));
		Assert.Same(ConstSql, string.IsInterned(ConstSql));
		Assert.Same(StaticLiteralSql, string.IsInterned(StaticLiteralSql));
		Assert.Same(Sql, string.IsInterned(Sql));
		Assert.Same(literal, string.IsInterned(Pass(literal)));

		// The same characters in another object are found by IsInterned, but are not the interned object.
		string copy = new(literal.AsSpan());
		Assert.NotSame(literal, copy);
		Assert.Same(literal, string.IsInterned(copy));
		Assert.False(ReferenceEquals(string.IsInterned(copy), copy));
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	static string Pass(string value) => value;

	[Fact]
	public static void AStaticReadonlyTextThatIsNotInterned_StillResolvesItsNames_ByTheScan()
	{
		var rig = new Rig(CommandType.Text);
		const int orderId = 5, y = 6;
		Assert.False(ReferenceEquals(string.IsInterned(StaticBuiltSql), StaticBuiltSql));
		int before = Remembered();

		for (int i = 0; i < 3; i++)
			Assert.Equal(["@order_id", "@y"], rig.RunAndRead(rig.Command(StaticBuiltSql).AddParam(orderId).AddParam(y)));

		Assert.Equal(before, Remembered());
	}

	// ---- what is remembered ----

	static int Remembered()
	{
		Type cache = typeof(DataRecordExtensions).Assembly.GetType("Open.Database.Extensions.TextNameCache", throwOnError: true)!;
		object table = cache.GetField("ByReference", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
		int count = 0;
		foreach (object _ in (System.Collections.IEnumerable)table) count++;
		return count;
	}

	[Fact]
	public static void ATextBuiltAtRunTime_AddsNoEntryToWhatIsRemembered_NoMatterHowOftenItRuns()
	{
		var rig = new Rig(CommandType.Text);
		const int orderId = 5;
		int before = Remembered();

		// A new string every time, with the characters of a literal.
		for (int i = 0; i < 200; i++) rig.Run(rig.Command(new string(Sql.AsSpan())).AddParam(orderId));

		Assert.Equal(before, Remembered());
	}

	[Fact]
	public static void AnInternedText_IsRememberedOnce_ByItsObject()
	{
		var rig = new Rig(CommandType.Text);
		const int orderId = 5;
		const string unique = "select * from orders where order_id = @order_id and remembered_once = 1";
		int before = Remembered();

		for (int i = 0; i < 5; i++) rig.Run(rig.Command(unique).AddParam(orderId));

		Assert.Equal(before + 1, Remembered());
	}

	// The lookup and the scan allocate nothing: reached through delegates, so the call itself is not what is measured.
	[Fact]
	public static void TheScanPath_AllocatesNothing()
	{
		Type cache = typeof(DataRecordExtensions).Assembly.GetType("Open.Database.Extensions.TextNameCache", throwOnError: true)!;
		var get = cache.GetMethod("Get", BindingFlags.Static | BindingFlags.Public)!.CreateDelegate<Func<string, object?>>();
		var scan = cache.GetMethod("Scan", BindingFlags.Static | BindingFlags.Public)!.CreateDelegate<Func<string, string, string?>>();
		string built = new("select * from orders where order_id = @order_id and customer_id = @customer_id and start_date >= @start_date".AsSpan());
		const string expression = "customerId";

		Assert.Null(get(built));
		Assert.Equal("@customer_id", scan(built, expression));

		long lookup = DerivedNameCostTests.BytesPerCall(() => get(built));
		long scanned = DerivedNameCostTests.BytesPerCall(() => scan(built, expression));
		long scannedWithPrefixes = DerivedNameCostTests.BytesPerCall(() => scan(built, "startDate"));

		Assert.Equal(0, lookup);
		Assert.Equal(0, scanned);
		Assert.Equal(0, scannedWithPrefixes);
	}

	// ---- the asynchronous twins (the fake completes synchronously, so the per-thread counter sees all of it) ----

	[Fact]
	public static void StoredProcedureAsync_PlainLocals_DerivedCostsNoMoreThanExplicit()
	{
		var rig = new Rig(CommandType.StoredProcedure);
		const int orderId = 5, customerId = 7;
		var startDate = new DateTime(2026, 1, 2);

		long derived = BytesPerCall(() => rig.RunThroughAsyncApi(rig.Command().AddParam(orderId).AddParam(customerId).AddParam(startDate)));
		long explicitName = BytesPerCall(() => rig.RunThroughAsyncApi(rig.Command().AddParam("@order_id", orderId).AddParam("@customer_id", customerId).AddParam("@start_date", startDate)));

		AssertWithinBudget("stored procedure async, three plain locals", derived, explicitName);
	}

	[Fact]
	public static void StoredProcedureAsync_AddParamsObject_CostsNoMoreThanExplicit()
	{
		var rig = new Rig(CommandType.StoredProcedure);
		var args = new Args();

		long derived = BytesPerCall(() => rig.RunThroughAsyncApi(rig.Command().AddParams(args)));
		long explicitName = BytesPerCall(() => rig.RunThroughAsyncApi(rig.Command().AddParam("@order_id", args.OrderId).AddParam("@customer_id", args.CustomerId).AddParam("@start_date", args.StartDate)));

		AssertWithinBudget("stored procedure async, AddParams with three members", derived, explicitName);
	}

	// A plain command object: the size of what conn.Command(sql) allocates, reported for the record (the field that marks derived parameters must not grow it).
	[Fact]
	public static void PlainCommand_SizeIsReported()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var connection = new DerivedParameterNameTests.OpenDbConnection(db);
		long bytes = BytesPerCall(() => connection.Command("select 1"));
		if (Environment.GetEnvironmentVariable("ODE_ALLOC_LOG") is { Length: > 0 } path)
			File.AppendAllText(path, $"plain command, bytes per conn.Command(sql): {bytes}" + Environment.NewLine);

		Assert.True(bytes > 0);
	}

	// ---- behaviour that must not change ----

	// A fake connection that can be switched to another server or database, as one pooled connection or one factory can be.
	sealed class SwitchableConnection(DerivedParameterNameTests.RecordingDbCommand command) : DbConnection
	{
		public string Server = "";
		public string CurrentDatabase = "";

		[AllowNull]
		public override string ConnectionString { get; set; } = "";
		public override string Database => CurrentDatabase;
		public override string DataSource => Server;
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) => CurrentDatabase = databaseName;
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => command;
	}

	// A procedure whose names the test can change, on a connection the test can switch.
	sealed class ProcRig(params string[] initial)
	{
		readonly DerivedParameterNameTests.RecordingDbCommand _db = new();
		public string[] Names = initial;
		public int Lookups;
		public string Procedure { get; } = ParameterNameHarness.NewProcedure();
		public SwitchableConnection Connection => field ??= new(_db);

		sealed class Cmd(DbConnection connection, string procedure, ProcRig owner) : ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
		{
			protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure)
			{
				owner.Lookups++;
				return [.. owner.Names];
			}
		}

		public string[] Run(Action<ExpressiveDbCommand> add)
		{
			_db.Sent.Clear();
			var command = new Cmd(Connection, Procedure, this);
			add(command);
			command.ExecuteNonQuery();
			return [.. _db.Sent.Select(p => p.ParameterName)];
		}
	}

	// The same procedure name on another database, and on another server, is read on its own: the parts of the key are not mixed.
	[Fact]
	public static void TheSameProcedureOnAnotherDatabaseOrServer_ResolvesAgainstItsOwnNames()
	{
		var rig = new ProcRig("@order_id");
		const int orderId = 1;

		rig.Connection.Server = "srv1";
		rig.Connection.CurrentDatabase = "dbA";
		Assert.Equal(["@order_id"], rig.Run(c => c.AddParam(orderId)));

		rig.Names = ["@orderid"];
		rig.Connection.CurrentDatabase = "dbB";
		Assert.Equal(["@orderid"], rig.Run(c => c.AddParam(orderId)));

		rig.Names = ["@p_order_id"];
		rig.Connection.Server = "srv2";
		rig.Connection.CurrentDatabase = "dbA";
		Assert.Equal(["@p_order_id"], rig.Run(c => c.AddParam(orderId)));
		Assert.Equal(3, rig.Lookups);

		// Back on the first server and database (written in another case): its own names, remembered, not read again.
		rig.Names = ["@never_read"];
		rig.Connection.Server = "SRV1";
		rig.Connection.CurrentDatabase = "DBA";
		Assert.Equal(["@order_id"], rig.Run(c => c.AddParam(orderId)));
		Assert.Equal(3, rig.Lookups);
	}

	// The remembered names no longer fit: they are read again and the call succeeds, and what the old set answered is not used for the new one.
	[Fact]
	public static void StaleNames_FailOnce_AndTheOldSetsAnswersAreNotReused()
	{
		var rig = new ProcRig("@order_id");
		const int orderId = 1, customerId = 2;

		Assert.Equal(["@order_id"], rig.Run(c => c.AddParam(orderId)));
		Assert.Equal(1, rig.Lookups);

		rig.Names = ["@orderid", "@customer_id"]; // the procedure changed after the first read
		Assert.Throws<InvalidOperationException>(() => rig.Run(c => c.AddParam(orderId).AddParam(customerId))); // forgotten
		Assert.Equal(["@orderid", "@customer_id"], rig.Run(c => c.AddParam(orderId).AddParam(customerId)));
		Assert.Equal(2, rig.Lookups);

		// The new set is remembered now: no more reads.
		Assert.Equal(["@orderid", "@customer_id"], rig.Run(c => c.AddParam(orderId).AddParam(customerId)));
		Assert.Equal(2, rig.Lookups);
	}

	// An ambiguous argument throws on every call, not only the first.
	[Fact]
	public static void AmbiguousArgument_ThrowsOnEveryCall()
	{
		var rig = new ProcRig("@company_serial_num", "@companyserial_num");
		const int companySerialNum = 1;

		for (int i = 0; i < 3; i++)
		{
			var ex = Assert.Throws<InvalidOperationException>(() => rig.Run(c => c.AddParam(companySerialNum)));
			Assert.Equal(
				$"The argument 'companySerialNum' matches both '@company_serial_num' and '@companyserial_num' of '{rig.Procedure}'. Its candidate name 'companySerialNum' fits each of them ignoring case and underscores. "
				+ "The procedure declares: @company_serial_num, @companyserial_num. Name the parameter explicitly: AddParam(\"name\", value).",
				ex.Message);
		}
	}

	sealed class Item
	{
		public int Id { get; set; } = 1;
		public string Junk { get; set; } = "x";
		public string Name { get; set; } = "n";
	}

	// A member of an object that the procedure does not take is not sent, on every call.
	[Fact]
	public static void ObjectMemberTheProcedureDoesNotDeclare_IsDropped_OnEveryCall()
	{
		var rig = new ProcRig("@id", "@name");
		var item = new Item();

		for (int i = 0; i < 3; i++)
			Assert.Equal(["@id", "@name"], rig.Run(c => c.AddParams(item)));
	}

	// A parameter named by the caller wins over an object member that resolves to the same name.
	[Fact]
	public static void CallerNamedParameter_WinsOverAnObjectMember()
	{
		var rig = new ProcRig("@id", "@name");
		var item = new Item();

		for (int i = 0; i < 3; i++)
			Assert.Equal(["@ID", "@name"], rig.Run(c => c.AddParam("@ID", 99).AddParams(item)));
	}

	sealed class Regional
	{
		public int Region { get; set; } = 3;
	}

	// Two arguments that resolve to one parameter: the messages are pinned.
	[Fact]
	public static void Collision_MessagesArePinned()
	{
		var rig = new ProcRig("@region");
		const int region = 1, Region = 2;
		string tail = $" The procedure '{rig.Procedure}' declares: @region. Name one of them explicitly: AddParam(\"name\", value).";

		var twoArguments = Assert.Throws<InvalidOperationException>(() => rig.Run(c => c.AddParam(region).AddParam(Region)));
		Assert.Equal("Two parameters resolve to '@region': the argument 'region' and the argument 'Region'." + tail, twoArguments.Message);

		var named = Assert.Throws<InvalidOperationException>(() => rig.Run(c => c.AddParam("@REGION", 1).AddParam(region)));
		Assert.Equal("Two parameters resolve to '@REGION': the name '@REGION' you passed and the argument 'region'." + tail, named.Message);

		var member = Assert.Throws<InvalidOperationException>(() => rig.Run(c => c.AddParams(new Regional()).AddParams(new Regional())));
		Assert.Equal("Two parameters resolve to '@region': the member 'Region' of the AddParams object and the member 'Region' of the AddParams object." + tail, member.Message);
	}

	// The message of an argument that matches nothing.
	[Fact]
	public static void NoMatch_MessageIsPinned()
	{
		var rig = new ProcRig("@a", "@b");
		const int orderId = 1;

		var ex = Assert.Throws<InvalidOperationException>(() => rig.Run(c => c.AddParam(orderId)));
		Assert.Equal($"The argument 'orderId' matches none of the parameters of '{rig.Procedure}' (tried orderId). The procedure declares: @a, @b. Name the parameter explicitly: AddParam(\"name\", value).", ex.Message);
	}

	sealed class Keyword
	{
		[SuppressMessage("Naming", "IDE1006:Naming Styles", Justification = "The member is named like a keyword on purpose: its name cannot be derived.")]
		public int @default { get; set; } = 1;
	}

	// A member of an AddParams object whose name cannot be derived (a verbatim keyword) reaches the match without a description and fails the same way on every call.
	[Fact]
	public static void ObjectMemberThatCannotBeDerived_ThrowsArgumentException_OnEveryCall()
	{
		var rig = new ProcRig("@id", "@name");
		var item = new Keyword();

		for (int i = 0; i < 2; i++)
		{
			var ex = Assert.Throws<ArgumentException>(() => rig.Run(c => c.AddParams(item)));
			Assert.Equal("expression", ex.ParamName);
			Assert.Equal("Cannot derive a parameter name from the expression 'default'. (Parameter 'expression')", ex.Message);
		}
	}

	// A text command whose SQL has no @name marker: the names are not known, each argument keeps its last member, and two that read as one name collide.
	[Fact]
	public static void TextCommandWithoutMarkers_CollisionMessageSaysTheNamesAreNotKnown()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var connection = new DerivedParameterNameTests.OpenDbConnection(db);
		const int region = 1, Region = 2;

		var ex = Assert.Throws<InvalidOperationException>(
			() => new ExpressiveDbCommand(connection, CommandType.Text, "select 1").AddParam(region).AddParam(Region).ExecuteNonQuery());
		Assert.Equal(
			"Two parameters resolve to 'region': the argument 'region' and the argument 'Region'. "
			+ "The parameter names are not known, so each argument is used under its last member as written. "
			+ "Name one of them explicitly: AddParam(\"name\", value).",
			ex.Message);
	}

	// ---- text commands ----

	[Fact]
	public static void TwoStringObjectsWithTheSameSql_BothResolve()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var connection = new DerivedParameterNameTests.OpenDbConnection(db);
		const int orderId = 1;

		for (int i = 0; i < 3; i++)
		{
			string sql = new("select * from t where order_id = @order_id".AsSpan());
			db.Sent.Clear();
			new ExpressiveDbCommand(connection, CommandType.Text, sql).AddParam(orderId).ExecuteNonQuery();
			Assert.Equal(["@order_id"], db.Sent.Select(p => p.ParameterName));
		}

		for (int i = 0; i < 3; i++) // a literal is one object for every call
		{
			db.Sent.Clear();
			new ExpressiveDbCommand(connection, CommandType.Text, "select * from t where order_id = @order_id").AddParam(orderId).ExecuteNonQuery();
			Assert.Equal(["@order_id"], db.Sent.Select(p => p.ParameterName));
		}
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	static WeakReference RunWithADynamicText()
	{
		var db = new DerivedParameterNameTests.RecordingDbCommand();
		var connection = new DerivedParameterNameTests.OpenDbConnection(db);
		string sql = new("select * from t where order_id = @order_id and x = @leak_check_marker".AsSpan());
		const int orderId = 1;
		new ExpressiveDbCommand(connection, CommandType.Text, sql).AddParam(orderId).ExecuteNonQuery();
		Assert.Equal(["@order_id"], db.Sent.Select(p => p.ParameterName));
		return new WeakReference(sql);
	}

	// What is remembered about a text command does not keep its text alive.
	[Fact]
	public static void ATextCommandsSql_IsNotKeptAliveByWhatIsRemembered()
	{
		WeakReference weak = RunWithADynamicText();
		for (int i = 0; i < 3 && weak.IsAlive; i++)
		{
			GC.Collect();
			GC.WaitForPendingFinalizers();
			GC.Collect();
		}

		Assert.False(weak.IsAlive);
	}

	// ---- concurrency ----

	// One connection object serves every thread (so they share one remembered name set); each thread has its own fake database command.
	sealed class ThreadConnection : DbConnection
	{
		public readonly ThreadLocal<DerivedParameterNameTests.RecordingDbCommand> Commands = new(() => new());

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
		protected override DbCommand CreateDbCommand() => Commands.Value!;
	}

	sealed class SharedCommand(DbConnection connection, string procedure, ImmutableArray<string> names) : ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
	{
		protected override ImmutableArray<string> GetProcedureParameterNames(DbConnection connection, string procedure) => names;
	}

	[Fact]
	public static void ConcurrentExecutions_ShareOneNameSet_AndAllResolveTheSame()
	{
		string procedure = ParameterNameHarness.NewProcedure();
		ImmutableArray<string> names = ["@order_id", "@customer_id", "@start_date"];
		var results = new System.Collections.Concurrent.ConcurrentBag<string>();
		using var connection = new ThreadConnection();

		Parallel.For(0, 1000, i =>
		{
			DerivedParameterNameTests.RecordingDbCommand db = connection.Commands.Value!;
			db.Sent.Clear();
			int orderId = i, customerId = i, startDate = i;
			new SharedCommand(connection, procedure, names).AddParam(orderId).AddParam(customerId).AddParam(startDate).ExecuteNonQuery();
			results.Add(string.Join(",", db.Sent.Select(p => p.ParameterName)));
		});

		Assert.Equal(1000, results.Count);
		Assert.All(results, r => Assert.Equal("@order_id,@customer_id,@start_date", r));
	}

	// ---- a shared set ----

	// A schema-qualified procedure of the librarys own command type is found in the tier shared by every connection to its server and database: a repeat
	// run costs what the hand-written names cost, as it does with the names kept by one connection.
	[Fact]
	public static void StoredProcedure_ASharedSet_DerivedCostsNoMoreThanExplicit()
	{
		var server = new NameServer(NameServer.Unique()) { Names = ["@order_id", "@customer_id", "@start_date"] };
		NameServer.NameConnection connection = server.Connect();
		string procedure = ParameterNameHarness.NewProcedure();
		const int orderId = 5, customerId = 7;
		var startDate = new DateTime(2026, 1, 2);

		void Derived()
			=> new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
				.AddParam(orderId)
				.AddParam(customerId)
				.AddParam(startDate)
				.ExecuteNonQuery();
		void Explicit()
			=> new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
				.AddParam("@order_id", orderId)
				.AddParam("@customer_id", customerId)
				.AddParam("@start_date", startDate)
				.ExecuteNonQuery();

		long derived = BytesPerCall(Derived);
		long explicitName = BytesPerCall(Explicit);

		Assert.Equal(1, server.Reads);
		AssertWithinBudget("stored procedure, shared set, three plain locals", derived, explicitName);
	}

	// The lookup itself, apart from building a command: a shared set is found, and so is a set a source keeps for an unqualified name (a miss in the
	// shared entries first), without allocating.
	[Fact]
	public static void FindingAKeptSet_SharedOrOfItsSource_AllocatesNothing()
	{
		object source = new();
		string server = NameServer.Unique();
		var qualified = new ProcedureKey(server, "db", "dbo.find");
		var unqualified = new ProcedureKey(server, "db", "find");
		NameSet shared = ProcedureParameterNames.RememberShared(source, qualified, ["@a"]);
		NameSet owned = ProcedureParameterNames.RememberShared(source, unqualified, ["@a"]);
		NameSet? found = null;

		try
		{
			Assert.Same(shared, ProcedureParameterNames.FindShared(new object(), qualified));
			Assert.Null(ProcedureParameterNames.FindShared(new object(), unqualified));
			Assert.Same(owned, ProcedureParameterNames.FindShared(source, unqualified));

			Assert.Equal(0, BytesPerCall(() => found = ProcedureParameterNames.FindShared(source, qualified)));
			Assert.Equal(0, BytesPerCall(() => found = ProcedureParameterNames.FindShared(source, unqualified)));
			GC.KeepAlive(found);
		}
		finally
		{
			ProcedureParameterNames.Forget(shared);
			ProcedureParameterNames.Forget(owned);
		}
	}
}
