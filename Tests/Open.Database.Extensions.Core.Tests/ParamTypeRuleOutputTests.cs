extern alias mssql;

using mssql::Open.Database.Extensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A name that is both an input and a declared output (design 5, and 9.2 item 5): one InputOutput parameter that keeps the input's
// type, sized for the output, with the value going in still checked against a stated size.
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleOutputTests
{
	const string Sql = "set @v = @v";

	static readonly string Long = new('y', 500);

	public sealed record Model(string V);

	static CancellationToken Token => TestContext.Current.CancellationToken;

	static OutputDbNonQuery<string> Output(DbNonQuery definition)
		=> definition.Output<string>("v");

	static void Merged(ParamTypeRuleConnection c, DbType type)
	{
		ParamTypeRuleParameter v = c.Recorded("v");
		Assert.Single(c.Parameters);
		Assert.Equal(ParameterDirection.InputOutput, v.Direction);
		Assert.Equal(type, v.GivenType);
		Assert.Equal(-1, v.GivenSize);
	}

	[Fact]
	public static async Task ATypedCall_KeepsItsType_IsSentAsMax_AndTakesALongerValueBack()
	{
		await using var c = new ParamTypeRuleConnection { Returns = Long };

		string back = await Output(DbNonQuery.Text(Sql)).AddParam("v", "ab", DbType.AnsiString, 4).Using(c).ExecuteOutputAsync(Token);

		Assert.Equal(Long, back);
		Merged(c, DbType.AnsiString);
	}

	[Fact]
	public static async Task ADeclaredType_IsKept_AndTheValueBackMayBeLonger()
	{
		await using var c = new ParamTypeRuleConnection { Returns = Long };
		DbNonQuery definition = DbNonQuery.Text(Sql).ParamType("v", DbType.AnsiString, 4);

		Assert.Equal(Long, await Output(definition).AddParam("v", "ab").Using(c).ExecuteOutputAsync(Token));
		Merged(c, DbType.AnsiString);

		Assert.Equal(Long, await Output(definition).Using(c).AddParams(new Model("ab")).ExecuteOutputAsync(Token));
		Merged(c, DbType.AnsiString);
	}

	[Fact]
	public static async Task AnUntypedInput_TakesTheOutputsType()
	{
		await using var c = new ParamTypeRuleConnection { Returns = "z" };

		await Output(DbNonQuery.Text(Sql)).AddParam("v", "ab").Using(c).ExecuteOutputAsync(Token);

		Merged(c, DbType.String);
	}

	[Fact]
	public static async Task TheValueGoingIn_IsStillCheckedAgainstAStatedSize()
	{
		await using var c = new ParamTypeRuleConnection { Returns = "z" };
		DbNonQuery definition = DbNonQuery.Text(Sql).ParamType("v", DbType.AnsiString, 4);

		Assert.Throws<ParamException>(() => Output(DbNonQuery.Text(Sql)).AddParam("v", "abcde", DbType.AnsiString, 4));
		ParamException named = await Assert.ThrowsAsync<ParamException>(
			async () => await Output(definition).AddParam("v", "abcde").Using(c).ExecuteOutputAsync(Token));
		ParamException members = await Assert.ThrowsAsync<ParamException>(
			async () => await Output(definition).Using(c).AddParams(new Model("abcde")).ExecuteOutputAsync(Token));

		Assert.Equal(ParamTypeMessages.LongerThanDeclaredSize(named.ParameterName, Sql, 5, 4, false), named.Message);
		Assert.Equal(4, members.Size);
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static async Task ASqlDbType_IsKeptOnTheSqlParameter()
	{
		await using var c = new ParamTypeRuleConnection(sqlParameters: true) { Returns = "z" };

		await Output(DbNonQuery.Text(Sql)).AddParam("v", "ab", SqlDbType.Text, 4).Using(c).ExecuteOutputAsync(Token);

		Assert.Equal(ParameterDirection.InputOutput, c.Sql("v").Direction);
		Assert.Equal(SqlDbType.Text, c.Sql("v").SqlDbType);
		Assert.Equal(-1, c.Sql("v").Size);

		await Output(DbNonQuery.Text(Sql).ParamType("v", SqlDbType.Char, 4)).AddParam("v", "ab").Using(c).ExecuteOutputAsync(Token);

		Assert.Equal(SqlDbType.Char, c.Sql("v").SqlDbType);
		Assert.Equal(-1, c.Sql("v").Size);
	}

	[Fact]
	public static async Task TheOutputsPrecisionAndScale_ReplaceTheStatedOnesOnTheWire()
	{
		await using var c = new ParamTypeRuleConnection { Returns = 2m };

		await DbNonQuery.Text(Sql)
			.Output<decimal>("v", 19, 4)
			.AddParam("v", 1m, DbType.Decimal, precision: 10, scale: 2)
			.Using(c)
			.ExecuteOutputAsync(Token);

		Assert.Equal(ParameterDirection.InputOutput, c.Recorded("v").Direction);
		Assert.Equal((byte)19, c.Recorded("v").GivenPrecision);
		Assert.Equal((byte)4, c.Recorded("v").GivenScale);
	}

	[Fact]
	public static async Task TheDelegate_RunsAfterTheOutputIsSetUp()
	{
		var seen = new List<(ParameterDirection Direction, int Size)>();
		DbNonQuery definition = DbNonQuery.Text(Sql).ParamType("v", p =>
		{
			seen.Add((p.Direction, p.Size));
			p.Size = 77;
		});
		await using var c = new ParamTypeRuleConnection { Returns = "z" };

		await Output(definition).AddParam("v", "ab").Using(c).ExecuteOutputAsync(Token);

		Assert.Equal([(ParameterDirection.InputOutput, -1)], seen);
		Assert.Equal(77, c.Recorded("v").GivenSize);
	}

	[Fact]
	public static async Task AnotherInput_BesideAnOutput_KeepsItsStatedFacts()
	{
		await using var c = new ParamTypeRuleConnection { Returns = 3 };

		await DbNonQuery.Text("set @o = len(@v)")
			.ParamType("v", DbType.AnsiString, 8)
			.Output<int>("o")
			.AddParam("v", "ab")
			.Using(c)
			.ExecuteOutputAsync(Token);

		Assert.Equal(DbType.AnsiString, c.Recorded("v").GivenType);
		Assert.Equal(8, c.Recorded("v").GivenSize);
		Assert.Equal(ParameterDirection.Input, c.Recorded("v").Direction);
		Assert.Equal(ParameterDirection.Output, c.Recorded("o").Direction);
	}
}
