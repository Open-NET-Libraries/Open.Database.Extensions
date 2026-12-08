extern alias mssql;

using mssql::Open.Database.Extensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The typed AddParam of all nine call types and of MappedQuery<T>, with a DbType (Core) and with a SqlDbType (MSSqlClient):
// each puts the same facts on the parameter, refuses the same things on its own line, and keeps the definition's declarations.
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleCallTypeTests
{
	const string Sql = "update t set a = @v, b = @first, c = @d where x = @o";

	public enum CallType
	{
		DbQueryUsing,
		DbQueryCall,
		BoundCall,
		PendingCall,
		DbNonQuery,
		ScalarDbQuery,
		MappedDbQuery,
		UnboundCall,
		OutputDbNonQuery,
		MappedQuery,
	}

	public static TheoryData<CallType> All => [.. Enum.GetValues<CallType>()];

	// What one typed AddParam is given.
	readonly record struct Arg(object Value, bool Sql, int Size, byte? Precision = null, byte? Scale = null)
	{
		public DbType Type { get; init; } = DbType.AnsiString;

		public SqlDbType SqlType { get; init; } = SqlDbType.VarChar;
	}

	// Builds the call of a type, adds "v" with the typed AddParam of that type, and returns what runs it.
	static Action Add(CallType kind, ParamTypeRuleConnection c, in Arg a)
	{
		DbQuery query = DbQuery.Text(Sql).ParamType("d", DbType.Decimal, precision: 9, scale: 3);
		DbNonQuery nonQuery = DbNonQuery.Text(Sql).ParamType("d", DbType.Decimal, precision: 9, scale: 3);
		(object v, bool sql, int size, byte? p, byte? s) = a;
		DbType t = a.Type;
		SqlDbType st = a.SqlType;

		switch (kind)
		{
			case CallType.DbQueryUsing:
				{
					var call = sql ? query.Using(c).AddParam("v", v, st, size, p, s) : query.Using(c).AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Map<int>(r => r.GetInt32(0)).ToList();
				}

			case CallType.DbQueryCall:
				{
					var start = query.Using(c).AddParam("first", 1);
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Map<int>(r => r.GetInt32(0)).ToList();
				}

			case CallType.BoundCall:
				{
					var start = nonQuery.Using(c);
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Run();
				}

			case CallType.PendingCall:
				{
					var start = nonQuery.AddParam("first", 1);
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Using(c).Run();
				}

			case CallType.DbNonQuery:
				{
					var call = sql ? nonQuery.AddParam("v", v, st, size, p, s) : nonQuery.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Using(c).Run();
				}

			case CallType.ScalarDbQuery:
				{
					var start = query.Scalar<int>();
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Using(c).Run();
				}

			case CallType.MappedDbQuery:
				{
					var start = query.Map<int>(r => r.GetInt32(0));
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Using(c).ToList();
				}

			case CallType.UnboundCall:
				{
					var start = query.Map<int>(r => r.GetInt32(0)).AddParam("first", 1);
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Using(c).ToList();
				}

			case CallType.OutputDbNonQuery:
				{
					var start = nonQuery.Output<int>("o");
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.Using(c).ExecuteOutputAsync(TestContext.Current.CancellationToken).AsTask().GetAwaiter().GetResult();
				}

			default:
				{
					var start = query.Using(c).Map<int>(r => r.GetInt32(0));
					var call = sql ? start.AddParam("v", v, st, size, p, s) : start.AddParam("v", v, t, size, p, s);
					var next = call.AddParam("d", 1m);
					return () => next.ToList();
				}
		}
	}

#pragma warning disable xUnit1031 // The calls are built and run through one synchronous delegate; the provider completes synchronously.

	[Theory]
	[MemberData(nameof(All))]
	public static void ADbTypeCall_PutsEveryFactOnTheParameter(CallType kind)
	{
		using var c = new ParamTypeRuleConnection();

		Add(kind, c, new("abc", false, 32))();

		ParamTypeRuleParameter v = c.Recorded("v");
		Assert.Equal(DbType.AnsiString, v.GivenType);
		Assert.Equal(32, v.GivenSize);
		Assert.Null(v.GivenPrecision);
		Assert.Null(v.GivenScale);
		// The definition's declaration for another parameter is kept.
		Assert.Equal((byte)9, c.Recorded("d").GivenPrecision);
		Assert.Equal((byte)3, c.Recorded("d").GivenScale);

		Add(kind, c, new(1.5m, false, 0, 18, 4) { Type = DbType.Decimal })();

		v = c.Recorded("v");
		Assert.Equal(DbType.Decimal, v.GivenType);
		Assert.Null(v.GivenSize);
		Assert.Equal((byte)18, v.GivenPrecision);
		Assert.Equal((byte)4, v.GivenScale);
	}

	[Theory]
	[MemberData(nameof(All))]
	public static void ASqlDbTypeCall_SetsSqlClientsOwnTypeAndFacts(CallType kind)
	{
		using var c = new ParamTypeRuleConnection(sqlParameters: true);

		Add(kind, c, new("abc", true, 32) { SqlType = SqlDbType.Text })();

		Assert.Equal(SqlDbType.Text, c.Sql("v").SqlDbType);
		Assert.Equal(32, c.Sql("v").Size);

		Add(kind, c, new(1.5m, true, 0, 18, 4) { SqlType = SqlDbType.SmallMoney })();

		Assert.Equal(SqlDbType.SmallMoney, c.Sql("v").SqlDbType);
		Assert.Equal(18, c.Sql("v").Precision);
		Assert.Equal(4, c.Sql("v").Scale);
	}

	[Theory]
	[MemberData(nameof(All))]
	public static void ASqlDbTypeCall_OnAForeignParameter_TakesTheNearestDbType(CallType kind)
	{
		using var c = new ParamTypeRuleConnection();

		Add(kind, c, new("abc", true, 32) { SqlType = SqlDbType.Text })();

		Assert.Equal(DbType.AnsiString, c.Recorded("v").GivenType);
		Assert.Equal(32, c.Recorded("v").GivenSize);
	}

	[Theory]
	[MemberData(nameof(All))]
	public static void AValueLongerThanTheCallsSize_ThrowsFromTheAddParam(CallType kind)
	{
		foreach (bool sql in new[] { false, true })
		{
			using var c = new ParamTypeRuleConnection();

			// Thrown while the call is built: what would run it is never returned.
#pragma warning disable RCS1021 // Convert lambda expression body to expression body
			ParamException ex = Assert.Throws<ParamException>(() => { _ = Add(kind, c, new("abcde", sql, 4)); });
#pragma warning restore RCS1021 // Convert lambda expression body to expression body

			Assert.Equal(ParamTypeMessages.LongerThanCallSize("v", 5, 4, false), ex.Message);
			Assert.Equal("v", ex.ParameterName);
			Assert.Equal(4, ex.Size);
			Assert.Equal(5, ex.Length);
			Assert.Equal(0, c.Executed);
		}
	}

	[Theory]
	[MemberData(nameof(All))]
	public static void ASizeBelowMinusOne_ThrowsFromTheAddParam(CallType kind)
	{
		foreach (bool sql in new[] { false, true })
		{
			using var c = new ParamTypeRuleConnection();

#pragma warning disable RCS1021 // Convert lambda expression body to expression body
			Assert.Throws<ArgumentOutOfRangeException>("size", () => { _ = Add(kind, c, new("a", sql, -2)); });
#pragma warning restore RCS1021 // Convert lambda expression body to expression body
		}
	}

	[Theory]
	[MemberData(nameof(All))]
	public static void MaxSize_IsWritten_AndNeverThrows(CallType kind)
	{
		using var c = new ParamTypeRuleConnection();

		Add(kind, c, new(new string('x', 9_000), false, -1))();

		Assert.Equal(-1, c.Recorded("v").GivenSize);
	}

	[Fact]
	public static void AMappedQueryNotFromADefinition_RefusesTheTypedForm_AsTheUntypedOne()
	{
		using var c = new ParamTypeRuleConnection();
		var query = c.Command("select 1").Map(r => r.GetInt32(0));

		Assert.Throws<InvalidOperationException>(() => query.AddParam("v", "a", DbType.String));
		Assert.Throws<InvalidOperationException>(() => query.AddParam("v", "a", SqlDbType.VarChar));
	}
}
