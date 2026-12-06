using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using System.ComponentModel.DataAnnotations.Schema;
using System.Data;
using System.Data.Common;
#if ODX_GENERATED
using Open.Database.Extensions.Generated;
#endif

[assembly: Xunit.v3.Parallelization(Mode = Xunit.Sdk.ParallelMode.None)]

namespace Open.Database.Extensions.PackageConsumer.Tests;

public enum PostState
{
	Draft,
	Active,
	Archived,
}

/// <summary>No annotations: matched by name.</summary>
public sealed class Post
{
	public int Id { get; set; }
	public string Title { get; set; } = "";
	public DateTime Created { get; set; }
	public PostState State { get; set; }
	public int? Rank { get; set; }
	public string? Note { get; set; }
}

/// <summary>No annotations, with a Guid.</summary>
public sealed class KeyedPost
{
	public int Id { get; set; }
	public Guid Key { get; set; }
}

/// <summary>Every column's ordinal declared: read by position.</summary>
public sealed class OrderedPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public string Title { get; set; } = "";

	[Column(Order = 2)]
	public Guid Key { get; set; }

	[Column(Order = 3)]
	public PostState State { get; set; }

	[Column(Order = 4)]
	public int? Rank { get; set; }
}

public sealed class Tag
{
	public int Id { get; set; }
	public string Name { get; set; } = "";
}

/// <summary>
/// Each <c>Map&lt;T&gt;()</c> against a hand-written read of the same rows, and, in a build with the generator on, that generated code served it.
/// </summary>
public class ConsumerTests
{
	const string PostColumns = "Id, Title, Created, State, Rank, Note";
	const string OrderedColumns = "Id, Title, [Key], State, Rank";

	// A parameter type the generated file cannot name. Written out: a positional record needs an init accessor, which net472 lacks.
	readonly record struct AfterId
	{
		public AfterId(int id) => Id = id;

		public int Id { get; }
	}

	// ---- what the generator did ----

	static long Served()
#if ODX_GENERATED
		=> Interlocked.Read(ref OdxGeneratedCounters.Served);
#else
		=> 0;
#endif

	static long Declined()
#if ODX_GENERATED
		=> Interlocked.Read(ref OdxGeneratedCounters.Declined);
#else
		=> 0;
#endif

	/// <summary>Runs <paramref name="map"/> and, with the generator on, asserts generated code served that many result sets.</summary>
	static T ServedBy<T>(Func<T> map, int sets = 1)
	{
		long served = Served(), declined = Declined();
		T result = map();
#if ODX_GENERATED
		Assert.Equal((sets, 0L), ((int)(Served() - served), Declined() - declined));
#else
		_ = (served, declined, sets);
#endif
		return result;
	}

	[Fact]
	public void The_generator_is_in_the_build_only_when_it_is_on()
	{
		bool generated = typeof(ConsumerTests).Assembly.GetTypes().Any(t => t.Namespace == "Open.Database.Extensions.Generated");
#if ODX_GENERATED
		Assert.True(generated);
#else
		Assert.False(generated);
#endif
	}

	// ---- hand-written reads ----

	static List<T> Read<T>(DbConnection connection, string sql, Func<DbDataReader, T> row)
	{
		using DbCommand command = connection.CreateCommand();
		command.CommandText = sql;
		using DbDataReader reader = command.ExecuteReader();
		var rows = new List<T>();
		while (reader.Read()) rows.Add(row(reader));
		return rows;
	}

	static (int, string, DateTime, PostState, int?, string?) Row(Post p) => (p.Id, p.Title, p.Created, p.State, p.Rank, p.Note);

	static (int, string, Guid, PostState, int?) Row(OrderedPost p) => (p.Id, p.Title, p.Key, p.State, p.Rank);

	static List<(int, string, DateTime, PostState, int?, string?)> HandPosts(DbConnection connection, string sql)
		=> Read(connection, sql, r => (
			Convert.ToInt32(r.GetValue(0)),
			r.GetString(1),
			r.GetDateTime(2),
			(PostState)Convert.ToInt32(r.GetValue(3)),
			r.IsDBNull(4) ? (int?)null : Convert.ToInt32(r.GetValue(4)),
			r.IsDBNull(5) ? null : r.GetString(5)));

	static List<(int, string, Guid, PostState, int?)> HandOrdered(DbConnection connection, string sql)
		=> Read(connection, sql, r => (
			Convert.ToInt32(r.GetValue(0)),
			r.GetString(1),
			r.GetGuid(2),
			(PostState)Convert.ToInt32(r.GetValue(3)),
			r.IsDBNull(4) ? (int?)null : Convert.ToInt32(r.GetValue(4))));

	static void Check(DbConnection connection, string table)
	{
		string posts = $"select {PostColumns} from {table} order by Id";
		List<Post> unannotated = ServedBy(() => connection.Command(posts).Map<Post>().ToList());
		Assert.Equal(2, unannotated.Count);
		Assert.Equal(HandPosts(connection, posts), unannotated.Select(Row));

		string ordered = $"select {OrderedColumns} from {table} order by Id";
		List<OrderedPost> annotated = ServedBy(() => connection.Command(ordered).Map<OrderedPost>().ToList());
		Assert.Equal(2, annotated.Count);
		Assert.Equal(HandOrdered(connection, ordered), annotated.Select(Row));

		// The query types' own Map<T>(): a definition, a typed definition, a bound query and a bound call.
		DbQuery all = DbQuery.Text(posts);
		List<Post> defined = ServedBy(() => all.Map<Post>().Using(connection).ToList());
		Assert.Equal(unannotated.Select(Row), defined.Select(Row));
		List<Post> bound = ServedBy(() => all.Using(connection).Map<Post>().ToList());
		Assert.Equal(unannotated.Select(Row), bound.Select(Row));

		DbQuery after = DbQuery.Text($"select {PostColumns} from {table} where Id > @id order by Id");
		List<Post> called = ServedBy(() => after.Using(connection).AddParam("id", 1).Map<Post>().ToList());
		Assert.Equal(unannotated.Skip(1).Select(Row), called.Select(Row));
		List<Post> typed = ServedBy(() => after.Params<AfterId>().Map<Post>().Using(connection).AddParams(new(1)).ToList());
		Assert.Equal(unannotated.Skip(1).Select(Row), typed.Select(Row));

		// Two result sets from one reader, each mapped where the reader stands.
		using DbCommand command = connection.CreateCommand();
		command.CommandText = $"select Id, Title as Name from {table} order by Id; select Id, Note as Name from {table} where Note is not null";
		using DbDataReader reader = command.ExecuteReader();
		List<Tag> first = ServedBy(() => reader.Map<Tag>().ToList());
		Assert.True(reader.NextResult());
		List<Tag> second = ServedBy(() => reader.Map<Tag>().ToList());
		Assert.Equal([(1, "first"), (2, "second")], first.Select(t => (t.Id, t.Name)));
		Assert.Equal([(1, "note")], second.Select(t => (t.Id, t.Name)));
	}

	// ---- SQLite, a file ----

	[Fact]
	public void Sqlite_file()
	{
		string path = Path.Combine(AppContext.BaseDirectory, $"consumer_{Guid.NewGuid():N}.db");
		var key = Guid.NewGuid();
		try
		{
			using var connection = new SqliteConnection($"Data Source={path};Pooling=False");
			connection.Open();
			using (SqliteCommand create = connection.CreateCommand())
			{
				create.CommandText = "create table Posts (Id integer, Title text, Created text, State integer, Rank integer, Note text, [Key] text);"
					+ $"insert into Posts values (1, 'first', '2026-11-30 10:00:00', 2, 7, 'note', '{key}'), (2, 'second', '2026-12-01 00:00:00', 0, null, null, '{key}')";
				create.ExecuteNonQuery();
			}

			Check(connection, "Posts");

			// SQLite stores a Guid as text: the member's getter, GetGuid, reads it.
			List<KeyedPost> keyed = ServedBy(() => connection.Command("select Id, [Key] from Posts order by Id").Map<KeyedPost>().ToList());
			Assert.Equal([(1, key), (2, key)], keyed.Select(p => (p.Id, p.Key)));
		}
		finally
		{
			File.Delete(path);
		}
	}

	// ---- SQL Server LocalDB ----

	const string LocalDb = @"Server=(localdb)\MSSQLLocalDB;Database=tempdb;Integrated Security=true;Encrypt=False;Connect Timeout=20";

	static SqlConnection OpenSqlServer()
	{
		var connection = new SqlConnection(LocalDb);
		try
		{
			connection.Open();
			return connection;
		}
		catch (Exception ex) when (ex is SqlException or InvalidOperationException or PlatformNotSupportedException or TimeoutException or ArgumentException)
		{
			connection.Dispose();
			if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("ODX_REQUIRE_SQL")))
				Assert.Fail($"ODX_REQUIRE_SQL is set, so a missing SQL Server is a failure, not a skip ({ex.GetType().Name}).");

			Assert.Skip($"SQL Server LocalDB is not available on this machine ({ex.GetType().Name}).");
			throw;
		}
	}

	static void Execute(SqlConnection connection, string sql)
	{
		using SqlCommand command = connection.CreateCommand();
		command.CommandText = sql;
		command.ExecuteNonQuery();
	}

	[Fact]
	public void SqlServer_LocalDB()
	{
		using SqlConnection connection = OpenSqlServer();
		string name = $"odx_consumer_{Guid.NewGuid():N}";
		string table = $"#{name}";
		string procedure = $"dbo.[{name}]";
		var key = Guid.NewGuid();

		Execute(connection, $"create table {table} (Id int not null, Title nvarchar(50) not null, Created datetime2 not null, State int not null, Rank int null, Note nvarchar(50) null, [Key] uniqueidentifier not null)");
		Execute(connection, $"insert into {table} values (1, 'first', '2026-11-30T10:00:00', 2, 7, 'note', '{key}'), (2, 'second', '2026-12-01T00:00:00', 0, null, null, '{key}')");

		Check(connection, table);

		List<KeyedPost> keyed = ServedBy(() => connection.Command($"select Id, [Key] from {table} order by Id").Map<KeyedPost>().ToList());
		Assert.Equal([(1, key), (2, key)], keyed.Select(p => (p.Id, p.Key)));

		Execute(connection, $"create procedure {procedure} @id int as select @id as Id, N'from a procedure' as Name");
		try
		{
			List<Tag> tags = ServedBy(() => connection.StoredProcedure(procedure).AddParam("id", 5).Map<Tag>().ToList());
			Assert.Equal([(5, "from a procedure")], tags.Select(t => (t.Id, t.Name)));
		}
		finally
		{
			Execute(connection, $"drop procedure if exists {procedure}");
		}
	}
}
