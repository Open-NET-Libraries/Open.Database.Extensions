using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A char converts implicitly to int: without its own overload, AddParameter("@a", 'x') sends the number 120.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class AddParameterCharTests
{
	[Fact]
	public static void AChar_IsSentAsACharacter()
	{
		using var command = new SqliteCommand();

		IDbDataParameter p = command.AddParameter("@a", 'x');

		Assert.Equal('x', Assert.IsType<char>(p.Value));
		Assert.Equal(DbType.String, p.DbType);
		Assert.Same(p, Assert.Single(command.Parameters));
	}

	[Theory]
	[InlineData('x')]
	[InlineData('é')]
	[InlineData('Ω')]
	public static void AChar_RoundTripsOnSqlite(char value)
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		using SqliteCommand command = connection.CreateCommand();
		command.CommandText = "select typeof(@a) || ':' || @a";

		command.AddParameter("@a", value);

		Assert.Equal($"text:{value}", command.ExecuteScalar());
	}

	[Theory]
	[InlineData('x')]
	[InlineData('é')]
	[InlineData('Ω')]
	public static void AChar_RoundTripsOnSqlServer(char value)
	{
		LocalDbFixture.SkipUnlessAvailable();

		using SqlConnection connection = LocalDbFixture.Create();
		connection.Open();
		using SqlCommand command = connection.CreateCommand();
		command.CommandText = "select concat(cast(sql_variant_property(@a, 'BaseType') as nvarchar(128)), ':', @a)";

		IDbDataParameter p = command.AddParameter("@a", value);

		Assert.Equal(DbType.String, p.DbType);
		Assert.Equal($"nvarchar:{value}", command.ExecuteScalar());
	}

	[Fact]
	public static void OtherArguments_KeepTheirOverload()
	{
		using var command = new SqliteCommand();
		char? nullable = 'x';
		char? none = null;
		const byte small = 8;
		const ushort unsigned = 9;

		Check(command.AddParameter("@int", 5), DbType.Int32, 5);
		Check(command.AddParameter("@short", (short)6), DbType.Int16, (short)6);
		Check(command.AddParameter("@byte", small), DbType.Byte, small);
		Check(command.AddParameter("@float", 1.5f), DbType.Single, 1.5f);
		Check(command.AddParameter("@double", 2.5d), DbType.Double, 2.5d);
		Check(command.AddParameter("@ushort", unsigned), DbType.Int32, 9);
		Check(command.AddParameter("@long", 7L), DbType.Int64, 7L);
		Check(command.AddParameter("@string", "a"), DbType.String, "a");
		Check(command.AddParameter("@typed", 'x', DbType.StringFixedLength), DbType.StringFixedLength, 'x');
		Assert.Equal('x', Assert.IsType<char>(command.AddParameter("@nullable", nullable).Value));
		Assert.Null(command.AddParameter("@none", none).Value);
		Assert.Null(command.AddParameter("@null", null).Value);

		static void Check(IDbDataParameter p, DbType type, object value)
		{
			Assert.Equal(type, p.DbType);
			Assert.Equal(value.GetType(), p.Value!.GetType());
			Assert.Equal(value, p.Value);
		}
	}
}
