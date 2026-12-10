namespace Open.Database.Extensions.Tests;

#nullable enable

// The 0 B rows of design section 7 that need a procedure: each is the difference from the same call without the thing
// measured, on the same fake server. Release only.
[Collection(ParamTypeProcedureCollection.Name)]
[ExcludeFromCodeCoverage]
public static class ParamTypeGateAllocationTests
{
#if !DEBUG
	const string Value = "value";

	// AddParams sends the member's name as the parameter's name. Nothing reads the member in C#.
	// ReSharper disable once NotAccessedPositionalProperty.Local
	sealed record Args(string _);

	static readonly Args Values = new(Value);

	// The parameter's name when it comes from Values: taken from the member, so the two cannot differ.
	const string Member = nameof(Args._);

	static string Proc()
		=> ParameterNameHarness.NewProcedure();

	static string Unqualified()
		=> Proc()["dbo.".Length..];

	// A row the provider knows nothing of, and one it answers with a type and a size.
	static FactServer Declined(string name = "data")
		=> new(new FactRow("@" + name, "unknown"), new FactRow("@other", "unknown"));

	static FactServer Answered(string name = "data")
		=> new(FactRow.Of("@" + name, DbType.String, 20), new FactRow("@other", "unknown"));

	// Bytes per call: after a warm-up, the smallest of five rounds of 2,000 calls.
	static long BytesPerCall(Action call)
	{
		for (int i = 0; i < 300; i++) call();
		long best = long.MaxValue;
		for (int round = 0; round < 5; round++)
		{
			long before = GC.GetAllocatedBytesForCurrentThread();
			for (int i = 0; i < 2000; i++) call();
			best = Math.Min(best, (GC.GetAllocatedBytesForCurrentThread() - before) / 2000);
		}

		return best;
	}

	static void Same(long expected, long actual)
	{
		TestContext.Current.TestOutputHelper?.WriteLine($"Bytes per call: {expected} without, {actual} with.");
		Assert.InRange(actual, expected - 7, expected + 7);
	}

	// Measures one call of a new definition on a new server, and checks what the last run sent.
	static long Measure(
		FactServer server,
		DbNonQuery definition,
		Func<DbNonQuery, FactConnection, BoundCall<NonQueryKind>> call,
		DbType? type,
		int size,
		string name = "data")
	{
		FactConnection connection = server.Connect();
		long bytes = BytesPerCall(() => call(definition, connection).Run());

		Assert.Equal(type, server.Sent(name).Type);
		Assert.Equal(size, server.Sent(name).Size);
		Assert.Equal(1, server.Reads);
		return bytes;
	}

	// An explicit-name call, on the rows path (synchronous) or the non-query path (asynchronous).
	static Action Written(bool rows, string procedure, bool declared, object source, out Func<bool?> asked)
	{
		if (rows)
		{
			DbQuery query = declared
				? DbQuery.Procedure(procedure).ParamType("data", DbType.String, 20)
				: DbQuery.Procedure(procedure);
			asked = () => query.NamesAsked;
			return source is FactTransaction transaction
				? () => _ = query.Using(transaction).AddParam("data", Value).Map(static r => r.GetInt32(0)).FirstOrDefault()
				: () => _ = query.Using((FactConnection)source).AddParam("data", Value).Map(static r => r.GetInt32(0)).FirstOrDefault();
		}

		DbNonQuery nonQuery = declared
			? DbNonQuery.Procedure(procedure).ParamType("data", DbType.String, 20)
			: DbNonQuery.Procedure(procedure);
		asked = static () => null;
		return source is FactTransaction used
			? () => nonQuery.Using(used).AddParam("data", Value).Run()
			: () => nonQuery.Using((FactConnection)source).AddParam("data", Value).Run();
	}

	// What the ParamType line adds to an explicit-name call: the same call of a definition without it is taken away.
	static (long Plain, long Declared) ExplicitName(bool rows, Func<string> procedure, bool inTransaction, int reads, bool asked)
	{
		long Bytes(bool declared)
		{
			var server = new FactServer(FactRow.Of("@data", DbType.String, 20));
			FactConnection connection = server.Connect();
			object source = inTransaction ? connection.BeginTransaction() : connection;
			Action call = Written(rows, procedure(), declared, source, out Func<bool?> namesAsked);
			long bytes = BytesPerCall(call);

			Assert.Equal(declared ? reads : 0, server.Reads);
			if (declared && namesAsked() is { } written) Assert.Equal(asked, written);
			return bytes;
		}

		return (Bytes(false), Bytes(true));
	}
#endif

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static void TheTypeAndFactsTheProcedureGives_AddNothing(bool derived)
	{
#if DEBUG
		Assert.Skip($"Release only (derived: {derived}).");
#else
		using var provider = new ProviderScope(new FactProvider());
		// AddParam(data) sends the argument's own name as the parameter's name: do not inline or rename it.
		// ReSharper disable once InlineTemporaryVariable
		const string data = Value;
		Func<DbNonQuery, FactConnection, BoundCall<NonQueryKind>> call = derived
			? static (d, c) => d.Using(c).AddParam(data)
			: static (d, c) => d.Using(c).AddParams(Values);

		string name = derived ? nameof(data) : Member;
		long plain = Measure(Declined(name), DbNonQuery.Procedure(Proc()), call, null, 0, name);
		long given = Measure(Answered(name), DbNonQuery.Procedure(Proc()), call, DbType.String, 20, name);

		Same(plain, given);
#endif
	}

	[Fact]
	public static void ASizeTheProcedureFillsIntoAParamType_AddsNothing()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using var provider = new ProviderScope(new FactProvider());
		static DbNonQuery Definition()
			=> DbNonQuery.Procedure(Proc()).ParamType(Member, DbType.String);

		long unfilled = Measure(Declined(Member), Definition(), static (d, c) => d.Using(c).AddParams(Values), DbType.String, 0, Member);
		long filled = Measure(Answered(Member), Definition(), static (d, c) => d.Using(c).AddParams(Values), DbType.String, 20, Member);

		Same(unfilled, filled);
#endif
	}

	[Fact]
	public static void ASizeTheProcedureFillsIntoATypeStatedOnTheCall_AddsNothing()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using var provider = new ProviderScope(new FactProvider());
		// AddParam(other) sends the argument's own name as the parameter's name: do not inline or rename it.
		// ReSharper disable once InlineTemporaryVariable
		const string other = Value;
		static BoundCall<NonQueryKind> call
			(DbNonQuery d, FactConnection c) => d.Using(c).AddParam("data", Value, DbType.String).AddParam(other);

		long unfilled = Measure(Declined(), DbNonQuery.Procedure(Proc()), call, DbType.String, 0);
		long filled = Measure(Answered(), DbNonQuery.Procedure(Proc()), call, DbType.String, 20);

		Same(unfilled, filled);
#endif
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static void AnExplicitNameCall_AfterTheOutcomeIsWritten_AddsNothing(bool rows)
	{
#if DEBUG
		Assert.Skip($"Release only (rows: {rows}).");
#else
		using var provider = new ProviderScope(new FactProvider());

		(long plain, long declared) = ExplicitName(rows, Proc, inTransaction: false, reads: 1, asked: true);

		Same(plain, declared);
#endif
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static void AnExplicitNameCall_InATransactionBeforeTheOutcomeIsWritten_AddsNothing(bool rows)
	{
#if DEBUG
		Assert.Skip($"Release only (rows: {rows}).");
#else
		using var provider = new ProviderScope(new FactProvider());

		(long plain, long declared) = ExplicitName(rows, Proc, inTransaction: true, reads: 0, asked: false);

		Same(plain, declared);
#endif
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static void AnExplicitNameCall_OfAnUnqualifiedNameOnABareConnection_AddsNothing(bool rows)
	{
#if DEBUG
		Assert.Skip($"Release only (rows: {rows}).");
#else
		using var provider = new ProviderScope(new FactProvider());

		(long plain, long declared) = ExplicitName(rows, Unqualified, inTransaction: false, reads: 0, asked: false);

		Same(plain, declared);
#endif
	}
}
