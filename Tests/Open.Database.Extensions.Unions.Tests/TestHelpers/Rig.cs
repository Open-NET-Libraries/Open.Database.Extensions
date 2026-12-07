using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Unions.Tests;

/// <summary>The kinds of query that <c>.Try()</c> starts from.</summary>
public enum Start
{
	/// <summary>A <see cref="MappedQuery{T}"/>.</summary>
	Query,

	/// <summary>The view after <c>Skip(n)</c>.</summary>
	Skip,

	/// <summary>The view after <c>Take(n)</c>.</summary>
	Take,

	/// <summary>The view after <c>Skip(n).Take(m)</c>.</summary>
	SkipTake,

	/// <summary>A <see cref="MappedCommand{T}"/>.</summary>
	Command,

	/// <summary>A <see cref="MappedTable{T}"/>.</summary>
	Table,
}

/// <summary>What the query finds.</summary>
public enum Scenario
{
	/// <summary>Exactly one row.</summary>
	One,

	/// <summary>Exactly two rows.</summary>
	Two,

	/// <summary>No row.</summary>
	Empty,

	/// <summary>The read fails with an exception of the provider (or of the mapping).</summary>
	Failing,
}

/// <summary>
/// One query of the blog database, started from one of the starting points of <c>.Try()</c>, and the ids of the posts it reads.
/// </summary>
[ExcludeFromCodeCoverage]
public sealed class Rig : IDisposable
{
	const string Columns
		= "select id, author_id as AuthorId, title, is_published as IsPublished from posts";

	readonly BlogDatabase _db = new();
	readonly List<IDisposable> _owned = [];

	public Rig(Start start, Scenario scenario)
	{
		PostCommands posts = new(
			scenario == Scenario.Failing
				? BlogDatabase.Broken
				: _db.Factory);

		(Query, Expected) = start switch
		{
			Start.Query => (
				QueryOf(posts, scenario).Try(),
				Ids(scenario, [1], [1, 2])),
			Start.Skip => (
				SkipOf(posts, scenario).Try(),
				Ids(scenario, [2], [3, 4])),
			Start.Take => (
				TakeOf(posts, scenario).Try(),
				Ids(scenario, [1], [1, 2])),
			Start.SkipTake => (
				SkipTakeOf(posts, scenario).Try(),
				Ids(scenario, [2], [2, 3])),
			Start.Command => (
				CommandOf(scenario).Try(),
				Ids(scenario, [1], [1, 2])),
			_ => (
				TableOf(scenario).Map<Post>().Try(),
				Ids(scenario, [1], [1, 2])),
		};
	}

	/// <summary>The query, after <c>.Try()</c>.</summary>
	public TryQuery<Post> Query { get; }

	/// <summary>The ids of the posts the query reads, in order.</summary>
	public int[] Expected { get; }

	static int[] Ids(Scenario scenario, int[] one, int[] two)
		=> scenario switch
		{
			Scenario.One => one,
			Scenario.Two => two,
			_ => [],
		};

	static MappedQuery<Post> QueryOf(PostCommands posts, Scenario scenario)
		=> scenario switch
		{
			Scenario.One => posts.ById(1),
			Scenario.Two => posts.ByAuthor(1),
			Scenario.Empty => posts.ById(99),
			_ => posts.All(),
		};

	static MappedQueryWithSkip<Post> SkipOf(PostCommands posts, Scenario scenario)
		=> scenario switch
		{
			Scenario.One => posts.ByAuthor(1).Skip(1),
			Scenario.Two => posts.All().Skip(2),
			Scenario.Empty => posts.All().Skip(10),
			_ => posts.All().Skip(1),
		};

	static MappedQueryWithTake<Post> TakeOf(PostCommands posts, Scenario scenario)
		=> scenario switch
		{
			Scenario.One => posts.All().Take(1),
			Scenario.Two => posts.All().Take(2),
			Scenario.Empty => posts.ByAuthor(99).Take(2),
			_ => posts.All().Take(2),
		};

	static MappedQueryWithTake<Post> SkipTakeOf(PostCommands posts, Scenario scenario)
		=> scenario switch
		{
			Scenario.One => posts.All().Skip(1).Take(1),
			Scenario.Two => posts.All().Skip(1).Take(2),
			Scenario.Empty => posts.All().Skip(10).Take(2),
			_ => posts.All().Skip(1).Take(2),
		};

	MappedCommand<Post> CommandOf(Scenario scenario)
	{
		SqliteConnectionHolder holder = new(_db);
		_owned.Add(holder);
		holder.Command.CommandText = scenario switch
		{
			Scenario.One => Columns + " where id = 1",
			Scenario.Two => Columns + " where author_id = 1 order by id",
			Scenario.Empty => Columns + " where id = 99",
			_ => "select * from no_such_table",
		};

		return holder.Command.Map<Post>();
	}

	DataTable TableOf(Scenario scenario)
	{
		DataTable table = new();
		_owned.Add(table);

		if (scenario == Scenario.Failing)
		{
			// The id is text, which does not convert to the int of the post.
			table.Columns.Add("Id", typeof(string));
			table.Columns.Add("AuthorId", typeof(int));
			table.Columns.Add("Title", typeof(string));
			table.Columns.Add("IsPublished", typeof(bool));
			table.Rows.Add("not a number", 1, "x", true);
			return table;
		}

		table.Columns.Add("Id", typeof(int));
		table.Columns.Add("AuthorId", typeof(int));
		table.Columns.Add("Title", typeof(string));
		table.Columns.Add("IsPublished", typeof(bool));

		int rows = scenario switch
		{
			Scenario.One => 1,
			Scenario.Two => 2,
			_ => 0,
		};

		for (int id = 1; id <= rows; id++)
		{
			table.Rows.Add(id, 1, $"Post {id}", true);
		}

		return table;
	}

	public void Dispose()
	{
		foreach (IDisposable owned in _owned)
		{
			owned.Dispose();
		}

		_db.Dispose();
	}

	/// <summary>A command on a connection of the blog database; both go when it does.</summary>
	sealed class SqliteConnectionHolder : IDisposable
	{
		readonly Microsoft.Data.Sqlite.SqliteConnection _connection;

		public SqliteConnectionHolder(BlogDatabase db)
		{
			_connection = db.Open();
			Command = _connection.CreateCommand();
		}

		public DbCommand Command { get; }

		public void Dispose()
		{
			Command.Dispose();
			_connection.Dispose();
		}
	}
}
