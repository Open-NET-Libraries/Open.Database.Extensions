using Microsoft.Data.Sqlite;

namespace Open.Database.Extensions.Unions.Tests;

public sealed record Post(int Id, int AuthorId, string Title, bool IsPublished);

public sealed record Author(int Id, string Name);

/// <summary>
/// An in-memory blog database on SQLite: authors, posts and post_stats.
/// Author 1 has posts 1 and 2, author 2 has posts 3 and 4, so a query for an author gives two rows.
/// Post 1 has 7 comments, post 3 has a NULL count, and posts 2 and 4 have no statistics row.
/// </summary>
[ExcludeFromCodeCoverage]
public sealed class BlogDatabase : IDisposable
{
	readonly SqliteConnection _keeper;

	public BlogDatabase()
	{
		ConnectionString = $"Data Source=file:blog{Guid.NewGuid():N}?mode=memory&cache=shared";
		_keeper = new SqliteConnection(ConnectionString);
		_keeper.Open();
		using SqliteCommand cmd = _keeper.CreateCommand();
		cmd.CommandText = """
			create table authors (id integer primary key, name text not null);
			create table posts (id integer primary key, author_id integer not null, title text not null, is_published integer not null);
			create table post_stats (post integer primary key, comment_count integer);
			insert into authors values (1, 'Ada'), (2, 'Grace');
			insert into posts values (1, 1, 'First post', 1), (2, 1, 'Draft', 0), (3, 2, 'Second post', 1), (4, 2, 'Third post', 1);
			insert into post_stats values (1, 7), (3, null);
			""";
		cmd.ExecuteNonQuery();
	}

	public string ConnectionString { get; }

	/// <summary>A new connection to this database.</summary>
	public SqliteConnection Open()
	{
		SqliteConnection connection = new(ConnectionString);
		connection.Open();
		return connection;
	}

	public IDbConnectionFactory<SqliteConnection> Factory
		=> DbConnectionFactory.Create(() => new SqliteConnection(ConnectionString));

	/// <summary>A factory whose connections cannot open: every call through it fails with a provider exception.</summary>
	public static IDbConnectionFactory<SqliteConnection> Broken { get; }
		= DbConnectionFactory.Create(
			static () => new SqliteConnection(
				"Data Source=unions-missing/x.db;Mode=ReadOnly"));

	public void Dispose() => _keeper.Dispose();
}

/// <summary>The definitions of the blog's queries, each declared once and bound where it runs.</summary>
[ExcludeFromCodeCoverage]
public sealed class PostCommands(IDbConnectionFactory<SqliteConnection> connectionFactory)
{
	const string Columns
		= "select id, author_id as AuthorId, title, is_published as IsPublished from posts";

	static readonly MappedDbQuery<Post> ByIdQuery
		= DbQuery.Text(Columns + " where id = @id").Map<Post>();

	static readonly MappedDbQuery<Post> ByAuthorQuery
		= DbQuery.Text(Columns + " where author_id = @authorId order by id").Map<Post>();

	static readonly MappedDbQuery<Post> AllQuery
		= DbQuery.Text(Columns + " order by id").Map<Post>();

	static readonly ScalarDbQuery<int?> CommentCountQuery
		= DbQuery.Text("select comment_count from post_stats where post = @id").Scalar<int?>();

	static readonly ScalarDbQuery<int> CommentCountOfIntQuery
		= DbQuery.Text("select comment_count from post_stats where post = @id").Scalar<int>();

	static readonly ScalarDbQuery<object> CommentCountOfObjectQuery
		= DbQuery.Text("select comment_count from post_stats where post = @id").Scalar<object>();

	static readonly DbNonQuery DeleteQuery
		= DbNonQuery.Text("delete from posts where id = @id");

	public MappedQuery<Post> ById(int id)
		=> ByIdQuery
			.Using(connectionFactory)
			.AddParam(id);

	public MappedQuery<Post> ByAuthor(int authorId)
		=> ByAuthorQuery
			.Using(connectionFactory)
			.AddParam(authorId);

	public MappedQuery<Post> All()
		=> AllQuery.Using(connectionFactory);

	/// <summary>The count as <c>int?</c>: a NULL is a value holding null, no row is None.</summary>
	public BoundCall<ScalarKind<int?>> CommentCount(int id)
		=> CommentCountQuery
			.Using(connectionFactory)
			.AddParam(id);

	/// <summary>The same read as <c>int</c>: a NULL cannot be held.</summary>
	public BoundCall<ScalarKind<int>> CommentCountAsInt(int id)
		=> CommentCountOfIntQuery
			.Using(connectionFactory)
			.AddParam(id);

	public BoundCall<ScalarKind<object>> CommentCountAsObject(int id)
		=> CommentCountOfObjectQuery
			.Using(connectionFactory)
			.AddParam(id);

	public BoundCall<NonQueryKind> Delete(int id)
		=> DeleteQuery
			.Using(connectionFactory)
			.AddParam(id);
}

[ExcludeFromCodeCoverage]
public sealed class AuthorCommands(IDbConnectionFactory<SqliteConnection> connectionFactory)
{
	static readonly MappedDbQuery<Author> ByIdQuery
		= DbQuery.Text("select id, name from authors where id = @id").Map<Author>();

	public MappedQuery<Author> ById(int id)
		=> ByIdQuery
			.Using(connectionFactory)
			.AddParam(id);
}
