using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using System.Data;

namespace Open.Database.Extensions.Generator.Tests;

// A NULL cell by the member's type, on real providers: the generated reader and the runtime map give the same row, or both fail the row.

public sealed class NullableKinds
{
	public int Id { get; set; }
	public string? Text { get; set; }
	public byte[]? Blob { get; set; }
	public Uri? Link { get; set; }
	public DateTimeOffset? At { get; set; }
	public int? Number { get; set; }
}

public sealed class RequiredText
{
	public string Value { get; set; } = "";
}

public sealed class RequiredBytes
{
	public byte[] Value { get; set; } = [];
}

public sealed class RequiredUri
{
	public Uri Value { get; set; } = null!;
}

public sealed class RequiredOffset
{
	public DateTimeOffset Value { get; set; }
}

public class NullByTypeTests
{
	const string SqliteNulls = "select 1 as Id, NULL as Text, NULL as Blob, NULL as Link, NULL as At, NULL as Number";

	const string SqlServerNulls = """
		SELECT 1 AS Id, CAST(NULL AS nvarchar(10)) AS Text, CAST(NULL AS varbinary(10)) AS Blob, CAST(NULL AS nvarchar(100)) AS Link,
			CAST(NULL AS datetimeoffset) AS At, CAST(NULL AS int) AS Number
		""";

	static void SameNulls(IDbCommand command, string sql)
	{
		command.CommandText = sql;
		var start = Counts.Now();
		var generated = command.Map<NullableKinds>().ToList();
		Assert.Equal(1, Counts.Now().Since(start).Served);

		Parity.SameRows(command.Map(RowMap<NullableKinds>.Default).ToList(), generated);
		NullableKinds row = generated.Single();
		Assert.Null(row.Text);
		Assert.Null(row.Blob);
		Assert.Null(row.Link);
		Assert.Null(row.At);
		Assert.Null(row.Number);
	}

	// The generated call is written at each caller: a call over a type parameter is not intercepted.
	static string Fails<T>(Func<object> read, Func<object> runtimeRead)
	{
		var start = Counts.Now();
		var generated = Assert.Throws<ValueMappingException>(read);
		Assert.Equal(1, Counts.Now().Since(start).Served);

		var runtime = Assert.Throws<ValueMappingException>(runtimeRead);
		Assert.Equal(typeof(T), generated.TargetType);
		Assert.Equal(typeof(T), runtime.TargetType);
		return $"{typeof(T).Name}: runtime {runtime.InnerException?.GetType().Name}, generated {generated.InnerException?.GetType().Name}";
	}

	static string[] Failures(IDbCommand command, string nullAsValue)
	{
		command.CommandText = nullAsValue;
		return
		[
			Fails<RequiredText>(() => command.Map<RequiredText>().ToList(), () => command.Map(RowMap<RequiredText>.Default).ToList()),
			Fails<RequiredBytes>(() => command.Map<RequiredBytes>().ToList(), () => command.Map(RowMap<RequiredBytes>.Default).ToList()),
			Fails<RequiredUri>(() => command.Map<RequiredUri>().ToList(), () => command.Map(RowMap<RequiredUri>.Default).ToList()),
			Fails<RequiredOffset>(() => command.Map<RequiredOffset>().ToList(), () => command.Map(RowMap<RequiredOffset>.Default).ToList()),
		];
	}

	[Fact]
	public void Sqlite_NULL_in_a_nullable_member_of_each_kind_is_null_as_in_the_runtime_map()
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		using SqliteCommand command = connection.CreateCommand();
		SameNulls(command, SqliteNulls);
	}

	[Fact]
	public void SqlServer_NULL_in_a_nullable_member_of_each_kind_is_null_as_in_the_runtime_map()
	{
		LocalDb.SkipUnlessAvailable();
		using var connection = new SqlConnection(LocalDb.ConnectionString);
		connection.Open();
		using SqlCommand command = connection.CreateCommand();
		SameNulls(command, SqlServerNulls);
	}

	[Fact]
	public void Sqlite_NULL_in_a_non_nullable_member_of_each_kind_fails_as_in_the_runtime_map()
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		using SqliteCommand command = connection.CreateCommand();
		// Microsoft.Data.Sqlite's getters throw InvalidOperationException on a NULL; byte[] is a plain cast (README, Known differences).
		Assert.Equal(
			[
				"RequiredText: runtime SqlNullValueException, generated InvalidOperationException",
				"RequiredBytes: runtime SqlNullValueException, generated InvalidCastException",
				"RequiredUri: runtime SqlNullValueException, generated InvalidOperationException",
				"RequiredOffset: runtime SqlNullValueException, generated InvalidOperationException",
			],
			Failures(command, "select NULL as Value"));
	}

	[Fact]
	public void SqlServer_NULL_in_a_non_nullable_member_of_each_kind_fails_as_in_the_runtime_map()
	{
		LocalDb.SkipUnlessAvailable();
		using var connection = new SqlConnection(LocalDb.ConnectionString);
		connection.Open();
		using SqlCommand command = connection.CreateCommand();
		// SqlClient's getters throw SqlNullValueException, as the runtime map does; byte[] is a plain cast (README, Known differences).
		Assert.Equal(
			[
				"RequiredText: runtime SqlNullValueException, generated SqlNullValueException",
				"RequiredBytes: runtime SqlNullValueException, generated InvalidCastException",
				"RequiredUri: runtime SqlNullValueException, generated SqlNullValueException",
				"RequiredOffset: runtime SqlNullValueException, generated SqlNullValueException",
			],
			Failures(command, "SELECT CAST(NULL AS nvarchar(100)) AS Value"));
	}
}
