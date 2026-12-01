using Microsoft.Data.Sqlite;

namespace Open.Database.Extensions.Generator.Tests;

// What the provider does with a column of another kind is the provider's. The one example the documentation gives, on SQLite.

public sealed class SqliteFlag
{
	public bool Flag { get; set; }
}

public sealed class SqliteRequired
{
	public int Id { get; set; }
	public string Name { get; set; } = "";
}

public sealed class SqliteLink
{
	public Uri Link { get; set; } = null!;
}

public class SqliteReadTests
{
	[Theory]
	[InlineData("select NULL as Id, 'a' as Name")]
	[InlineData("select 1 as Id, NULL as Name")]
	public void Sqlite_NULL_into_a_non_nullable_number_or_string_fails(string sql)
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();

		var start = Counts.Now();
		Assert.Throws<ValueMappingException>(() => connection.Command(sql).Map<SqliteRequired>().ToList());
		Assert.Equal(1, Counts.Now().Since(start).Served);
	}

	[Fact]
	public void Sqlite_NULL_into_a_class_member_read_by_GetFieldValue_fails()
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();

		var start = Counts.Now();
		Assert.Throws<ValueMappingException>(() => connection.Command("select NULL as Link").Map<SqliteLink>().ToList());
		Assert.Equal(1, Counts.Now().Since(start).Served);
	}

	[Fact]
	public void Sqlite_reads_the_text_true_into_a_bool_as_false()
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();

		var start = Counts.Now();
		SqliteFlag row = connection.Command("select 'true' as Flag").Map<SqliteFlag>().ToList().Single();
		Assert.Equal(1, Counts.Now().Since(start).Served);

		Assert.False(row.Flag);
	}
}
