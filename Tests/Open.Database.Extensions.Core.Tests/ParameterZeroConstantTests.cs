extern alias mssql;

using Microsoft.Data.SqlClient;
using ExpressiveSqlCommand = mssql::Open.Database.Extensions.ExpressiveSqlCommand;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A constant zero converts to any enum, so without an overload of its own type a 0d or (short)0 was ambiguous with the throwing AddParam(name, ParameterDirection) and AddParam(name, DbType).
// These assert that it is a value, sent as the same type a variable of that type is sent as.
public static class ParameterZeroConstantTests
{
	sealed class NoConnections : IDbConnectionFactory
	{
		public IDbConnection Create() => throw new NotSupportedException();
	}

	static ExpressiveCommand NewCommand()
		=> new(new NoConnections(), CommandType.Text, "select 1");

	static void Sends<TExpected>(TExpected expected, ExpressiveCommand command)
	{
		var param = Assert.Single(command.Params);
		Assert.Equal("x", param.Name);
		Assert.IsType<TExpected>(param.Value);
		Assert.Equal(expected, (TExpected)param.Value!);
		Assert.Null(param.Type);
	}

	[Fact]
	public static void AddParam_ConstantZero_IsSentAsAValue()
	{
		Sends(0f, NewCommand().AddParam("x", 0f));
		Sends(0d, NewCommand().AddParam("x", 0d));
		Sends(0m, NewCommand().AddParam("x", 0m));
		Sends((byte)0, NewCommand().AddParam("x", (byte)0));
		Sends(0, NewCommand().AddParam("x", (sbyte)0));
		Sends((short)0, NewCommand().AddParam("x", (short)0));
		Sends(0, NewCommand().AddParam("x", (ushort)0));
		Sends(0L, NewCommand().AddParam("x", 0u));
		Sends(0UL, NewCommand().AddParam("x", 0UL));
	}

	[Fact]
	public static void AddParamIf_ConstantZero_IsSentAsAValue()
	{
		Sends(0f, NewCommand().AddParamIf(true, "x", 0f));
		Sends(0d, NewCommand().AddParamIf(true, "x", 0d));
		Sends(0m, NewCommand().AddParamIf(true, "x", 0m));
		Sends((byte)0, NewCommand().AddParamIf(true, "x", (byte)0));
		Sends(0, NewCommand().AddParamIf(true, "x", (sbyte)0));
		Sends((short)0, NewCommand().AddParamIf(true, "x", (short)0));
		Sends(0, NewCommand().AddParamIf(true, "x", (ushort)0));
		Sends(0L, NewCommand().AddParamIf(true, "x", 0u));
		Sends(0UL, NewCommand().AddParamIf(true, "x", 0UL));
		Assert.Empty(NewCommand().AddParamIf(false, "x", 0d).Params);
	}

	[Fact]
	public static void AddParam_VariablesAndOtherShapes_AreSentAsAValue()
	{
		const float single = 1.5f;
		const double number = 1.5;
		const decimal money = 1.5m;
		const uint unsigned = 1;
		const ulong big = 1;

		Sends(single, NewCommand().AddParam("x", single));
		Sends(number, NewCommand().AddParam("x", number));
		Sends(money, NewCommand().AddParam("x", money));
		Sends(1L, NewCommand().AddParam("x", unsigned));
		Sends(big, NewCommand().AddParam("x", big));
		Sends(0, NewCommand().AddParam("x", 0));
		Sends(0L, NewCommand().AddParam("x", 0L));
		Sends('\0', NewCommand().AddParam("x", '\0'));
		Sends(0d, NewCommand().AddParam("x", (object)0d));
		Sends(DayOfWeek.Monday, NewCommand().AddParam("x", DayOfWeek.Monday));
		Assert.Equal(DBNull.Value, Assert.Single(NewCommand().AddParam("x", null).Params).Value);
		Assert.Equal(DBNull.Value, Assert.Single(NewCommand().AddParam("x", (double?)null).Params).Value);
	}

	[Fact]
	public static void AddParam_ByteAndShort_KeepTheirType()
	{
		const byte tiny = 1;
		const short small = 1;

		Sends(tiny, NewCommand().AddParam("x", (byte?)tiny));
		Sends(tiny, NewCommand().AddParam("x", tiny));
		Sends(tiny, NewCommand().AddParamIf(true, "x", tiny));
		Sends(small, NewCommand().AddParam("x", (short?)small));
		Sends(small, NewCommand().AddParam("x", small));
		Sends(small, NewCommand().AddParamIf(true, "x", small));
	}

	readonly struct WrappedId(int value)
	{
		public static implicit operator int(WrappedId id) => id.Value;

		int Value { get; } = value;
	}

	[Fact]
	public static void AddParam_ATypeThatConvertsToInt_IsStillSentAsTheInt()
		=> Sends(5, NewCommand().AddParam("x", new WrappedId(5)));

	[Fact]
	public static void AddParam_NumberTypes_ArriveAsTheirTypeOnSqlServer()
	{
		LocalDbFixture.SkipUnlessAvailable();
		const byte tiny = 1;
		const short small = 1;
		const sbyte signed = 1;
		const ushort unsignedSmall = 1;
		const uint unsigned = 1;

		using SqlConnection connection = LocalDbFixture.Create();
		connection.Open();

		Assert.Equal("tinyint", TypeOf(Query().AddParam("x", tiny)));
		Assert.Equal("tinyint", TypeOf(Query().AddParam("x", (byte)0)));
		Assert.Equal("smallint", TypeOf(Query().AddParam("x", small)));
		Assert.Equal("smallint", TypeOf(Query().AddParam("x", (short)0)));
		Assert.Equal("int", TypeOf(Query().AddParam("x", signed)));
		Assert.Equal("int", TypeOf(Query().AddParam("x", unsignedSmall)));
		Assert.Equal("bigint", TypeOf(Query().AddParam("x", unsigned)));
		Assert.Equal("real", TypeOf(Query().AddParam("x", 0f)));
		Assert.Equal("float", TypeOf(Query().AddParam("x", 0d)));
		Assert.Equal("decimal", TypeOf(Query().AddParam("x", 0m)));

		ExpressiveSqlCommand Query()
			=> new(connection, CommandType.Text, "select cast(sql_variant_property(@x, 'BaseType') as nvarchar(128))");

		static object? TypeOf(ExpressiveSqlCommand query) => query.ExecuteScalar();
	}
}
