extern alias mssql;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using ExpressiveSqlCommand = mssql::Open.Database.Extensions.ExpressiveSqlCommand;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Every way of adding a parameter sends the same number as the same type. SQL Server has no sbyte, ushort or uint and SqlClient
// refuses them: with the MSSqlClient package each goes as the int or bigint that AddParam(name, value) on a command always sent.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class NumberParameterTests
{
	const string TypeAndValue
		= "select concat(cast(sql_variant_property(@x, 'BaseType') as nvarchar(128)), ':', @x)";

	const string IsNull = "select case when @x is null then 'null' else 'value' end";

	static readonly ScalarDbQuery<string?> TypeAndValueQuery = DbQuery.Text(TypeAndValue).Scalar<string?>();

	static readonly ScalarDbQuery<string?> IsNullQuery = DbQuery.Text(IsNull).Scalar<string?>();

	enum Unsigned : uint
	{
		None,
		Large = uint.MaxValue,
	}

	static CancellationToken Token => TestContext.Current.CancellationToken;

	[Fact]
	public static Task AnSByte_ArrivesAsAnInt() => EveryWay(sbyte.MinValue, "int:-128");

	[Fact]
	public static Task AUShort_ArrivesAsAnInt() => EveryWay(ushort.MaxValue, "int:65535");

	[Fact]
	public static Task AUInt_ArrivesAsABigInt() => EveryWay(uint.MaxValue, "bigint:4294967295");

	[Fact]
	public static Task AnEnumOfUInt_ArrivesAsABigInt() => EveryWay(Unsigned.Large, "bigint:4294967295");

	[Fact]
	public static Task TheOtherIntegers_KeepTheirType()
		=> Task.WhenAll(
			EveryWay((byte)200, "tinyint:200"),
			EveryWay((short)-5, "smallint:-5"),
			EveryWay(5, "int:5"),
			EveryWay(5L, "bigint:5"));

	static async Task EveryWay<T>(T x, string expected)
		where T : struct
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		T? nullable = x;
		T? none = null;

		Assert.Equal(expected, await Sql(TypeAndValue).AddParam(x).ExecuteScalarAsync<string>(Token));
		Assert.Equal(expected, await Sql(TypeAndValue).AddParam("x", nullable).ExecuteScalarAsync<string>(Token));
		Assert.Equal(expected, await Sql(TypeAndValue).AddParams(new { x }).ExecuteScalarAsync<string>(Token));
		Assert.Equal("null", await Sql(IsNull).AddParam("x", none).ExecuteScalarAsync<string>(Token));

		Assert.Equal(expected, await Db(TypeAndValue).AddParam(x).ExecuteScalarAsync<string>(Token));
		Assert.Equal(expected, await Db(TypeAndValue).AddParam("x", nullable).ExecuteScalarAsync<string>(Token));
		Assert.Equal("null", await Db(IsNull).AddParam("x", none).ExecuteScalarAsync<string>(Token));

		Assert.Equal(expected, await TypeAndValueQuery.Using(connection).AddParam(x).ExecuteScalarAsync(Token));
		Assert.Equal(expected, await TypeAndValueQuery.Using(connection).AddParam("x", x).ExecuteScalarAsync(Token));
		Assert.Equal(expected, await TypeAndValueQuery.Using(connection).AddParam("x", nullable).ExecuteScalarAsync(Token));
		Assert.Equal(expected, await TypeAndValueQuery.Using(connection).AddParams(new { x }).ExecuteScalarAsync(Token));
		Assert.Equal("null", await IsNullQuery.Using(connection).AddParam("x", none).ExecuteScalarAsync(Token));

		ExpressiveSqlCommand Sql(string text) => new(connection, CommandType.Text, text);
		ExpressiveDbCommand Db(string text) => new(connection, CommandType.Text, text);
	}

	[Fact]
	public static async Task AStatedType_IsTheTypeSent()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);

		Assert.Equal("int:5", await TypeAndValueQuery.Using(connection).AddParam("x", 5u, DbType.Int32).ExecuteScalarAsync(Token));
		Assert.Equal("null", await IsNullQuery.Using(connection).AddParam("x", (uint?)null, DbType.Int32).ExecuteScalarAsync(Token));
	}

	[Fact]
	public static async Task ADelegateThatStatesNoType_DoesNotStopTheWidening()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		int calls = 0;
		ScalarDbQuery<string?> query = DbQuery.Text(TypeAndValue)
			.ParamType("x", _ => calls++)
			.Scalar<string?>();

		Assert.Equal("bigint:4294967295", await query.Using(connection).AddParam("x", uint.MaxValue).ExecuteScalarAsync(Token));
		Assert.Equal(1, calls);
	}

	[Fact]
	public static async Task UnsignedOutputs_AreRead()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = LocalDbFixture.CreateProcedureWithBody(
			"@big bigint output, @small int output",
			"set nocount on; set @big = isnull(@big, 0) + 4294967290; set @small = 65535;",
			"ode_unsigned");
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);

		await DbNonQuery.Procedure("dbo." + procedure.Name)
			.Using(connection)
			.AddParam("big", 5u)
			.CaptureOutput(out DbCapture<uint> big, "big")
			.CaptureOutput(out DbCapture<ushort> small, "small")
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(uint.MaxValue, await big);
		Assert.Equal(ushort.MaxValue, await small);
	}

	[Fact]
	public static async Task AULong_IsStillRefusedBySqlClient()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		await using SqlCommand raw = connection.CreateCommand();
		raw.CommandText = TypeAndValue;
		raw.AddParameter("@x", 5ul);

		await Assert.ThrowsAsync<ArgumentException>(
			async () => await TypeAndValueQuery.Using(connection).AddParam("x", 5ul).ExecuteScalarAsync(Token));
		Assert.Throws<ArgumentException>(() => raw.ExecuteScalar());
	}

	[Fact]
	public static void AnotherProvider_IsGivenTheNumberItself()
	{
		Assert.Equal(5u, Assert.IsType<uint>(WiderNumbers.Value(5u, typeof(SqliteCommand))));
		Assert.Equal(DbType.UInt32, WiderNumbers.DbTypeOf(DbType.UInt32, typeof(SqliteCommand)));
	}

	[Fact]
	public static void AddParameter_SendsAByteAFloatAndAULongAsThemselves()
	{
		using var command = new SqliteCommand();

		Assert.Equal((byte)7, Assert.IsType<byte>(command.AddParameter("@byte", (byte)7).Value));
		Assert.Equal(1.1f, Assert.IsType<float>(command.AddParameter("@float", 1.1f).Value));
		Assert.Equal(7ul, Assert.IsType<ulong>(command.AddParameter("@ulong", 7ul).Value));
	}
}
