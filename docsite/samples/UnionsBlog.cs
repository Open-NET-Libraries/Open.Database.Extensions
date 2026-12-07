using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using Open.Database.Extensions.Synchronous;

namespace Samples.Unions;

// The blog the Unions samples read: posts, authors and post statistics, in an in-memory SQLite database.
public sealed record Post(int Id, int AuthorId, string Title, bool IsPublished);

public sealed record Author(int Id, string Name);

// A union of the two states a post is read as: the Unions article shows it as the type of a result.
public sealed record Published(int Id, string Title);

public sealed record Draft(int Id);

public readonly union PostState(Published, Draft);

/// <summary>An in-memory blog database: authors, posts, former slugs and post statistics.</summary>
public sealed class BlogDatabase : IDisposable
{
	readonly SqliteConnection _keeper;

	public BlogDatabase()
	{
		ConnectionString = $"Data Source=UnionsBlog{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
		_keeper = new SqliteConnection(ConnectionString);
		_keeper.Open();

		// Post 2 is a draft, post 3 has a statistics row whose count is NULL, and posts 2 and 4 have no statistics row.
		Factory
			.Command("""
				create table authors (id integer primary key, name text not null);
				create table posts (id integer primary key, author_id integer not null, title text not null, is_published integer not null, slug text null);
				create table former_slugs (slug text primary key, post integer not null);
				create table post_stats (post integer primary key, comment_count integer null);
				insert into authors values (1, 'Ada'), (2, 'Grace');
				insert into posts values (1, 1, 'First post', 1, 'first-post'), (2, 1, 'Draft', 0, 'draft'), (3, 2, 'Second post', 1, 'second-post'), (4, 2, 'Third post', 1, 'third-post');
				insert into former_slugs values ('old-first-post', 1);
				insert into post_stats values (1, 7), (3, null);
				""")
			.ExecuteNonQuery();
	}

	public string ConnectionString { get; }

	/// <summary>A connection factory: each command built from it opens its own connection and disposes it afterwards.</summary>
	public IDbConnectionFactory<SqliteConnection> Factory
		=> field ??= new DbConnectionFactory<SqliteConnection>(
			() => new SqliteConnection(ConnectionString));

	/// <summary>A factory whose connections cannot open (a read-only database that does not exist): every call through it fails.</summary>
	public static IDbConnectionFactory<SqliteConnection> BrokenFactory
		=> field ??= new DbConnectionFactory<SqliteConnection>(
			static () => new SqliteConnection("Data Source=unions-missing.db;Mode=ReadOnly"));

	public void Dispose() => _keeper.Dispose();
}

/// <summary>The command factory of the posts: each query is defined once and bound where it runs.</summary>
public sealed class PostCommands(IDbConnectionFactory<SqliteConnection> connectionFactory)
{
	const string PostColumns = "id, author_id as AuthorId, title, is_published as IsPublished";

	static readonly MappedDbQuery<Post> ByIdQuery
		= DbQuery.Text($"select {PostColumns} from posts where id = @id").Map<Post>();

	static readonly MappedDbQuery<Post> BySlugQuery
		= DbQuery.Text($"select {PostColumns} from posts where slug = @slug").Map<Post>();

	static readonly MappedDbQuery<Post> ByFormerSlugQuery
		= DbQuery.Text($"select p.id, p.author_id as AuthorId, p.title, p.is_published as IsPublished from posts p join former_slugs f on f.post = p.id where f.slug = @slug").Map<Post>();

	static readonly MappedDbQuery<Post> ByAuthorQuery
		= DbQuery.Text($"select {PostColumns} from posts where author_id = @authorId order by id").Map<Post>();

	static readonly MappedDbQuery<Post> DraftsQuery
		= DbQuery.Text($"select {PostColumns} from posts where is_published = 0 order by id").Map<Post>();

	static readonly MappedDbQuery<PostState> StateByIdQuery
		= DbQuery.Text("select id, title, is_published from posts where id = @id")
			.Map<PostState>(static row => row.GetBoolean(2)
				? new Published(row.GetInt32(0), row.GetString(1))
				: new Draft(row.GetInt32(0)));

	// A post without statistics has no row, and a post whose count is not known has a NULL one.
	static readonly ScalarDbQuery<int?> CommentCountQuery
		= DbQuery.Text("select comment_count from post_stats where post = @id").Scalar<int?>();

	// A post added without a slug has a NULL one, and a post that does not exist has no row.
	static readonly ScalarDbQuery<string?> SlugOfQuery
		= DbQuery.Text("select slug from posts where id = @id").Scalar<string?>();

	static readonly DbNonQuery AddQuery
		= DbNonQuery.Text("insert into posts (id, author_id, title, is_published) values (@id, @authorId, @title, @isPublished)");

	static readonly DbNonQuery DeleteQuery
		= DbNonQuery.Text("delete from posts where id = @id");

	// Bound, not run: the caller picks the terminal, with or without .Try().
	public MappedQuery<Post> ById(int id)
		=> ByIdQuery
			.Using(connectionFactory)
			.AddParam(id);

	public MappedQuery<Post> BySlug(string slug)
		=> BySlugQuery
			.Using(connectionFactory)
			.AddParam(slug);

	public MappedQuery<Post> ByFormerSlug(string slug)
		=> ByFormerSlugQuery
			.Using(connectionFactory)
			.AddParam(slug);

	public MappedQuery<Post> ByAuthor(int authorId)
		=> ByAuthorQuery
			.Using(connectionFactory)
			.AddParam(authorId);

	public MappedQuery<Post> Drafts()
		=> DraftsQuery
			.Using(connectionFactory);

	// Reads the post as one of two cases of its own union.
	public MappedQuery<PostState> StateById(int id)
		=> StateByIdQuery
			.Using(connectionFactory)
			.AddParam(id);

	public BoundCall<ScalarKind<int?>> CommentCount(int id)
		=> CommentCountQuery
			.Using(connectionFactory)
			.AddParam(id);

	public BoundCall<ScalarKind<string?>> SlugOf(int id)
		=> SlugOfQuery
			.Using(connectionFactory)
			.AddParam(id);

	public BoundCall<NonQueryKind> Add(Post post)
		=> AddQuery
			.Using(connectionFactory)
			.AddParam("id", post.Id)
			.AddParam("authorId", post.AuthorId)
			.AddParam("title", post.Title)
			.AddParam("isPublished", post.IsPublished);

	public BoundCall<NonQueryKind> Delete(int id)
		=> DeleteQuery
			.Using(connectionFactory)
			.AddParam(id);
}

public sealed class AuthorCommands(IDbConnectionFactory<SqliteConnection> connectionFactory)
{
	static readonly MappedDbQuery<Author> ByIdQuery
		= DbQuery.Text("select id, name from authors where id = @id").Map<Author>();

	public MappedQuery<Author> ById(int id)
		=> ByIdQuery
			.Using(connectionFactory)
			.AddParam(id);
}
