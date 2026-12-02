using System.Data.Common;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using static Samples.Sql;

namespace Samples;

// The same queries as the ad hoc samples, declared once: the recommended way
// to write the call an application makes again and again. A query is
// immutable and holds no connection, so it lives in a static field; the
// source and the values are bound where it runs.
// The ad hoc samples beside them show how little code a one-off needs.

#region defined_list
public class DefinedPostQueries(
	IDbConnectionFactory<SqliteConnection> connectionFactory)
{
	// Declared once: immutable, with no connection, safe in a static field.
	static readonly MappedDbQuery<Post> ByAuthor
		= DbQuery.Text(ListSql).Map<Post>();

	public ValueTask<List<Post>> ByAuthorAsync(
		int author,
		CancellationToken cancellationToken)
		=> ByAuthor
			.Using(connectionFactory)
			.AddParam(author) // name and type inferred from the variable
			.ToListAsync(cancellationToken);
}
#endregion

public static class DefinedOwnConnection
{
	#region defined_list_own
	static readonly MappedDbQuery<Post> ByAuthor
		= DbQuery.Text(ListSql).Map<Post>();

	public static async Task<List<Post>> ByAuthorAsync(
		string connectionString,
		int author,
		CancellationToken cancellationToken)
	{
		// A connection you own: the call opens it only if it is closed,
		// closes only what it opened, and never disposes it.
		await using var connection = new SqliteConnection(connectionString);
		return await ByAuthor
			.Using(connection)
			.AddParam(author) // name and type inferred from the variable
			.ToListAsync(cancellationToken);
	}
	#endregion
}

public static class DefinedTransactions
{
	#region defined_transaction
	// A write is a DbNonQuery: declared once, like a query.
	static readonly DbNonQuery InsertTemporary = DbNonQuery.Text(InsertSql);

	public static ValueTask InsertInTransactionAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> connectionFactory.UsingAsync(connection
			=> connection.ExecuteTransactionAsync(async transaction =>
			{
				// The definition runs on the transaction. Using takes a
				// DbTransaction; the callback's is an IDbTransaction.
				await InsertTemporary
					.Using((DbTransaction)transaction)
					.AddParam("id", 100)
					.ExecuteNonQueryAsync(cancellationToken);
			}, cancellationToken));
	#endregion
}

public static class DefinedTerminals
{
	#region defined_queries
	// Declared once, next to the rest of the data layer.
	static readonly MappedDbQuery<Post> Latest
		= DbQuery.Text("select * from posts order by id").Map<Post>();

	static readonly MappedDbQuery<Post> ById
		= DbQuery.Text(OneSql).Map<Post>();

	// The insert and a select of the new id in one command
	// (SQLite: last_insert_rowid()). A write that returns a value is declared
	// as a query, so that its result can be mapped.
	static readonly MappedDbQuery<long> AddDraft
		= DbQuery.Text("""
			insert into posts (author, title, body, views)
			values (@author, 'Draft', null, 0);
			select last_insert_rowid()
			""").Map<long>();
	#endregion

	#region defined_first_single
	public static async Task<(Post? First, Post? Single)> FirstAndSingleAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
	{
		Post? first = await Latest
			.Using(connectionFactory)
			.FirstOrDefaultAsync(cancellationToken);

		// SingleOrDefaultAsync returns null for no rows
		// and throws if there is more than one row.
		Post? single = await ById
			.Using(connectionFactory)
			.AddParam("id", 2)
			.SingleOrDefaultAsync(cancellationToken);

		return (first, single);
	}
	#endregion

	#region defined_new_id
	// SingleAsync throws unless exactly one row comes back,
	// so there is no handler and no check.
	public static ValueTask<long> AddDraftAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> AddDraft
			.Using(connectionFactory)
			.AddParam("author", 42)
			.SingleAsync(cancellationToken);
	#endregion

	#region defined_page
	// The page is chosen where the query runs, not where it is declared.
	// Skipped rows are advanced without being mapped,
	// and reading stops once the take is satisfied.
	public static ValueTask<Post[]> PageAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int skip,
		int take,
		CancellationToken cancellationToken)
		=> Latest
			.Using(connectionFactory)
			.Skip(skip)
			.Take(take)
			.ToArrayAsync(cancellationToken);
	#endregion

	#region defined_dictionary
	public static ValueTask<Dictionary<int, string>> BodiesAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		// A key selector and a value selector build the lookup in one pass:
		// no Post is kept, only the text.
		=> Latest
			.Using(connectionFactory)
			.ToDictionaryAsync(
				static post => post.Id,
				static post
					=> post.Body ?? "",
				cancellationToken: cancellationToken);
	#endregion

	#region defined_stream_early
	// Only to stop early: Stream holds the connection open while each row
	// is read. The timeout is the longest you may go without pulling the
	// next row. To read all the rows, use ToArrayAsync, the buffered way.
	public static async Task<int> StopAtAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		string title,
		CancellationToken cancellationToken)
	{
		int stoppedAt = 0;
		await foreach (Post post in Latest
			.Using(connectionFactory)
			.Stream(TimeSpan.FromSeconds(30), cancellationToken))
		{
			stoppedAt = post.Id;
			if (post.Title == title)
			{
				break;
			}
		}

		return stoppedAt;
	}
	#endregion
}

public static class DefinedBuffers
{
	#region defined_buffer_data_layer
	static readonly MappedDbQuery<Post> Latest
		= DbQuery.Text("select * from posts order by id").Map<Post>();

	// The data layer: it starts the read and returns at once.
	// Nothing here waits for the rows. The caller disposes the buffer.
	public static PooledBuffer<Post> LatestPosts(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> Latest
			.Using(connectionFactory)
			.ToPooledBuffer(cancellationToken);
	#endregion

	#region defined_buffer_page
	// The same terminals are on every query, whatever it was declared with.
	public static async Task<int[]> PageIdsAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
	{
		await using PooledBuffer<Post> buffer = Latest
			.Using(connectionFactory)
			.Skip(1).Take(2)
			.ToPooledBuffer(cancellationToken);

		PooledArray<Post> posts = await buffer.Items;
		return [.. posts.Select(static p => p.Id)];
	}
	#endregion

	#region defined_stream
	// The query is the producer: it reads the rows in the background,
	// in chunks, and the connection is free as soon as the last row
	// is read. Nothing runs until the first read.
	public static IAsyncEnumerable<Post> LatestStream(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> Latest
			.Using(connectionFactory)
			.ToPooledStream(cancellationToken);
	#endregion
}

public static class DefinedAsyncReads
{
	#region defined_async_reads
	// The opt-in is part of the declaration: every call of this query
	// reads its rows with ReadAsync.
	static readonly MappedDbQuery<Post> Latest
		= DbQuery.Text("select * from posts order by id")
			.Map<Post>()
			.AsyncReads();

	public static ValueTask<List<Post>> LatestAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> Latest
			.Using(connectionFactory)
			.ToListAsync(cancellationToken);
	#endregion
}

public static class DefinedShaping
{
	#region defined_shaped
	// The shape is declared with the query: a RowMap that leaves
	// City alone, kept in the same static field as the text.
	static readonly MappedDbQuery<Author> Authors
		= DbQuery
			.Text("select handle, city, editor from authors order by handle")
			.Map(ShapingMaps.NoCityMap);

	public static ValueTask<Author[]> AuthorsAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> Authors
			.Using(connectionFactory)
			.ToArrayAsync(cancellationToken);
	#endregion
}

public static class DefinedScalars
{
	#region defined_scalars
	// A scalar is read as a T the way Map<T>() reads a column: a SQLite
	// bigint as an int, and a value that does not fit throws
	// ValueMappingException. No rows and NULL are null for a type that
	// takes null, and throw for one that does not.
	static readonly ScalarDbQuery<int> PostCount
		= DbQuery.Text("select count(*) from posts").Scalar<int>();

	static readonly ScalarDbQuery<long> AuthorCount
		= DbQuery.Text(CountSql).Scalar<long>();

	// A write is a DbNonQuery: it returns the number of rows affected.
	static readonly DbNonQuery Touch = DbNonQuery.Text(TouchSql);

	public static async Task<(int Posts, long ByAuthor, int Touched)>
		CountsAsync(
			IDbConnectionFactory<SqliteConnection> connectionFactory,
			int author,
			CancellationToken cancellationToken)
	{
		int posts = await PostCount
			.Using(connectionFactory)
			.ExecuteScalarAsync(cancellationToken);

		long byAuthor = await AuthorCount
			.Using(connectionFactory)
			.AddParam(author)
			.ExecuteScalarAsync(cancellationToken);

		int touched = await Touch
			.Using(connectionFactory)
			.AddParam(author)
			.ExecuteNonQueryAsync(cancellationToken);

		return (posts, byAuthor, touched);
	}
	#endregion
}
