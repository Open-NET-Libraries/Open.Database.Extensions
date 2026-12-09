extern alias mssql;
using Microsoft.Data.SqlClient;
using mssql::Open.Database.Extensions;
using Open.Database.Extensions.Benchmarks;
using System.Data.Common;
using SqlTypes = mssql::Open.Database.Extensions.SqlParamTypes;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The allocation rows of design section 7 that need no procedure: what a stated type adds to a call, measured as the difference
// from the same call without one, on the synthetic provider. Values are strings, so nothing is boxed. Release only.
[Collection("Heap measurements")]
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleAllocationTests
{
#if !DEBUG
	const string Value = "value";

	const string Sql = "update t set a = @p0, b = @p1, c = @p2";

	static readonly DbNonQuery Plain = DbNonQuery.Text(Sql);

	static readonly DbNonQuery Declared = Plain
		.ParamType("p0", DbType.AnsiString, 32)
		.ParamType("p1", DbType.Decimal, precision: 10, scale: 2)
		.ParamType("p2", static p => p.Size = 64);

	static readonly DbNonQuery DeclaredSql = Plain
		.ParamType("p0", SqlDbType.VarChar, 32)
		.ParamType("p1", SqlDbType.NVarChar, -1)
		.ParamType("p2", SqlDbType.Char, 8);

	static readonly DbNonQuery Called = DbNonQuery.Text(Sql);

	static readonly DbNonQuery CalledSql = DbNonQuery.Text(Sql);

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

	static SyntheticConnection NewConnection()
		=> new(SyntheticTable.Create(5, 1), new SyntheticOptions());

	static long Untyped(DbConnection c, DbNonQuery definition)
		=> BytesPerCall(() => definition.Using(c).AddParam("p0", Value).AddParam("p1", Value).AddParam("p2", Value).Run());

	static void Same(long expected, long actual)
		=> Assert.InRange(actual, expected - 7, expected + 7);
#endif

	[Fact]
	public static void ParamTypeOnAStoredDefinition_AddsNothing()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using SyntheticConnection c = NewConnection();
		long plain = Untyped(c, Plain);

		Same(plain, Untyped(c, Declared));
		Same(plain, Untyped(c, DeclaredSql));
#endif
	}

	[Fact]
	public static void ADeclarationForOnlyOneName_AddsNothingToTheOthers()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using SyntheticConnection c = NewConnection();
		DbNonQuery one = Plain.ParamType("p1", DbType.AnsiString, 32);

		Same(Untyped(c, Plain), Untyped(c, one));
#endif
	}

	[Fact]
	public static void ATypedCallOnAStoredDefinition_AddsNothingOnceThePairIsRemembered()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using SyntheticConnection c = NewConnection();
		long plain = Untyped(c, Plain);
		long dbType = BytesPerCall(() => Called.Using(c)
			.AddParam("p0", Value, DbType.AnsiString, 32)
			.AddParam("p1", Value, DbType.String, -1)
			.AddParam("p2", Value, DbType.Decimal, precision: 10, scale: 2)
			.Run());
		long sqlType = BytesPerCall(() => CalledSql.Using(c)
			.AddParam("p0", Value, SqlDbType.VarChar, 32)
			.AddParam("p1", Value, SqlDbType.NVarChar, -1)
			.AddParam("p2", Value, SqlDbType.Char, 8)
			.Run());

		Same(plain, dbType);
		// The SqlDbType forms go through the hook to a parameter that is not a SqlParameter.
		Same(plain, sqlType);
#endif
	}

	[Fact]
	public static void PuttingASqlDbTypeOnASqlParameter_AllocatesNothing()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		var definition = DbQuery.Text(Sql);
		var parameter = new SqlParameter("p0", Value);
		ParamSpec spec = SqlTypes.Instance.Spec(SqlDbType.VarChar, 32);

		long bytes = BytesPerCall(() =>
		{
			BindState state = default;
			ParamTypeRules.Apply(parameter, "p0", Value, typeof(string), spec, null, null, definition, ref state);
		});

		Assert.Equal(SqlDbType.VarChar, parameter.SqlDbType);
		Assert.Equal(32, parameter.Size);
		Assert.Equal(0, bytes);
#endif
	}

	[Fact]
	public static void PastThePairsADefinitionKeeps_EachTypedParameterCosts48Bytes()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using SyntheticConnection c = NewConnection();
		var full = DbNonQuery.Text(Sql);
		for (int size = 100; size < 100 + DbQuery.MaxPairs; size++)
		{
			_ = full.Using(c).AddParam("p0", Value, DbType.AnsiString, size);
		}

		// A definition of its own, so the untyped call is kept as the typed one is, whatever the other tests ran on Plain:
		// a definition that has run keeps only the values of a call with the same keys, in an array the size of those keys.
		var untyped = DbNonQuery.Text(Sql);
		long one = BytesPerCall(() => full.Using(c).AddParam("p0", Value, DbType.AnsiString, 32).Run());
		long plain = BytesPerCall(() => untyped.Using(c).AddParam("p0", Value).Run());

		Same(plain + 48, one);
#endif
	}

	[Fact]
	public static void ADefinitionMadePerCall_CostsThePairAndItsOneElementArray()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using SyntheticConnection c = NewConnection();
		long plain = BytesPerCall(() => DbNonQuery.Text(Sql).Using(c).AddParam("p0", Value).Run());
		long typed = BytesPerCall(() => DbNonQuery.Text(Sql).Using(c).AddParam("p0", Value, DbType.AnsiString, 32).Run());

		// 48 B for the pair, 32 B for the array of one.
		Same(plain + 80, typed);
#endif
	}

	[Fact]
	public static void TheFluentCommand_PaysNoMoreForSizePrecisionAndScale()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using SyntheticConnection c = NewConnection();
		long typeOnly = BytesPerCall(() => c.Command(Sql)
			.AddParam("p0", Value, DbType.AnsiString)
			.AddParam("p1", Value, DbType.String)
			.AddParam("p2", Value, DbType.Decimal)
			.ExecuteNonQuery());
		long facts = BytesPerCall(() => c.Command(Sql)
			.AddParam("p0", Value, DbType.AnsiString, 32)
			.AddParam("p1", Value, DbType.String, -1)
			.AddParam("p2", Value, DbType.Decimal, precision: 10, scale: 2)
			.ExecuteNonQuery());

		Same(typeOnly, facts);
#endif
	}
}
