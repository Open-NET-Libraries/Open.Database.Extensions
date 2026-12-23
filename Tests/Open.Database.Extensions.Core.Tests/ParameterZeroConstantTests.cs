namespace Open.Database.Extensions.Tests;

// A constant zero converts to any enum, so without an overload of its own type a 0d or (short)0 was ambiguous with the throwing AddParam(name, ParameterDirection) and AddParam(name, DbType).
// These assert that it is a value, and that the value is sent as the same type a variable of that type was sent as before.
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
		Sends(0, NewCommand().AddParam("x", (byte)0));
		Sends(0, NewCommand().AddParam("x", (sbyte)0));
		Sends(0, NewCommand().AddParam("x", (short)0));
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
		Sends(0, NewCommand().AddParamIf(true, "x", (byte)0));
		Sends(0, NewCommand().AddParamIf(true, "x", (sbyte)0));
		Sends(0, NewCommand().AddParamIf(true, "x", (short)0));
		Sends(0, NewCommand().AddParamIf(true, "x", (ushort)0));
		Sends(0L, NewCommand().AddParamIf(true, "x", 0u));
		Sends(0UL, NewCommand().AddParamIf(true, "x", 0UL));
		Assert.Empty(NewCommand().AddParamIf(false, "x", 0d).Params);
	}

	[Fact]
	public static void AddParam_VariablesAndOtherShapes_AreSentAsBefore()
	{
		float single = 1.5f;
		double number = 1.5;
		decimal money = 1.5m;
		byte tiny = 1;
		short small = 1;
		uint unsigned = 1;
		ulong big = 1;

		Sends(single, NewCommand().AddParam("x", single));
		Sends(number, NewCommand().AddParam("x", number));
		Sends(money, NewCommand().AddParam("x", money));
		Sends(1, NewCommand().AddParam("x", tiny));
		Sends(1, NewCommand().AddParam("x", small));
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
}
