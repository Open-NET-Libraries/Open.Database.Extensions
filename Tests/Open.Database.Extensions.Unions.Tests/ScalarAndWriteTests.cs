using System.Data;
using Microsoft.Data.Sqlite;

namespace Open.Database.Extensions.Unions.Tests;

// The scalar, the non-query and the expressive command after .Try(), on SQLite.
// The output and return-code terminals need a server: see SqlServerTests.
[ExcludeFromCodeCoverage]
public static class ScalarAndWriteTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	const string ScalarWithCapture
		= "A scalar call with a capture cannot run after .Try(): the capture would not be filled. Remove .Try(), or remove the capture and declare the output with Output<TOut>().";

	// ---- a scalar ----

	[Fact]
	public static async Task Scalar_TheValue()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int?> count = await posts.CommentCount(1).Try().ExecuteScalarAsync(Ct);

		Assert.True(count.IsSuccess);
		Assert.Equal(7, count.OrThrow());
	}

	[Fact]
	public static async Task Scalar_NoRow_IsNone()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int?> count = await posts.CommentCount(99).Try().ExecuteScalarAsync(Ct);

		Assert.True(count.IsNone);
		Assert.False(count.IsSuccess);
		Assert.False(count.IsFailure);
	}

	[Fact]
	public static async Task Scalar_NoRow_IsNone_AlsoForANonNullableInt()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int> count = await posts.CommentCountAsInt(99).Try().ExecuteScalarAsync(Ct);

		Assert.True(count.IsNone);
	}

	[Fact]
	public static async Task Scalar_ANullIntoANullableInt_IsTheValueCaseHoldingNull()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int?> count = await posts.CommentCount(3).Try().ExecuteScalarAsync(Ct);

		Assert.True(count.IsSuccess);
		Assert.False(count.IsNone);
		Assert.False(count.IsFailure);
		Assert.False(count.TryGetValue(out int? _));
		string arm = count switch
		{
			int => "value",
			null => "found NULL",
			None => "none",
			Exception => "failure",
		};
		Assert.Equal("found NULL", arm);
		Assert.Null(count.OrDefault());
	}

	[Fact]
	public static async Task Scalar_ANullIntoANonNullableInt_IsAFailure_ValueMappingException()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int> count = await posts.CommentCountAsInt(3).Try().ExecuteScalarAsync(Ct);

		Assert.True(count.IsFailure);
		Assert.False(count.IsNone);
		Assert.False(count.IsSuccess);
		Assert.IsType<ValueMappingException>(count.Error);
	}

	[Fact]
	public static async Task Scalar_AValueIntoANonNullableInt_IsTheValue()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int> count = await posts.CommentCountAsInt(1).Try().ExecuteScalarAsync(Ct);

		Assert.Equal(7, count.OrThrow());
	}

	[Fact]
	public static async Task Scalar_AFailureOfTheProvider_IsTheFailure()
	{
		PostCommands posts = new(BlogDatabase.Broken);

		DbResult<int?> count = await posts.CommentCount(1).Try().ExecuteScalarAsync(Ct);

		Assert.True(count.IsFailure);
		Assert.IsType<SqliteException>(count.Error);
	}

	[Fact]
	public static void Scalar_ACaptureIsRefusedAtTry_WithTheFix()
	{
		using BlogDatabase db = new();
		BoundCall<ScalarKind<int>> call = DbQuery
			.Text("select comment_count from post_stats where post = @id")
			.Scalar<int>()
			.Using(db.Factory)
			.AddParam("id", 1)
			.CaptureReturn(out DbCapture<int> _);

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(
			() => call.Try());

		Assert.Equal(ScalarWithCapture, ex.Message);
	}

	// ---- a non-query ----

	[Fact]
	public static async Task NonQuery_RowsAffected_ThenZeroRows_IsAValue()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<int> first = await posts.Delete(4).Try().ExecuteNonQueryAsync(Ct);
		DbResult<int> again = await posts.Delete(4).Try().ExecuteNonQueryAsync(Ct);

		Assert.Equal(1, first.OrThrow());
		Assert.True(again.IsSuccess, "Zero rows is a value, never None.");
		Assert.False(again.IsNone);
		Assert.Equal(0, again.OrThrow());
	}

	[Fact]
	public static async Task NonQuery_AFailureOfTheProvider_IsTheFailure()
	{
		PostCommands posts = new(BlogDatabase.Broken);

		DbResult<int> deleted = await posts.Delete(1).Try().ExecuteNonQueryAsync(Ct);

		Assert.True(deleted.IsFailure);
		Assert.IsType<SqliteException>(deleted.Error);
	}

	[Fact]
	public static async Task NonQuery_AWriteThatTheDatabaseRefuses_IsTheFailure()
	{
		using BlogDatabase db = new();
		BoundCall<NonQueryKind> call = DbNonQuery
			.Text("insert into posts (id, author_id, title, is_published) values (1, 1, 'again', 1)")
			.Using(db.Factory);

		DbResult<int> inserted = await call.Try().ExecuteNonQueryAsync(Ct);

		Assert.True(inserted.IsFailure);
		Assert.IsType<SqliteException>(inserted.Error);
	}

	// ---- an expressive command ----

	[Fact]
	public static async Task ExpressiveCommand_RowsAffected_ThenZeroRows_IsAValue()
	{
		using BlogDatabase db = new();
		using SqliteConnection connection = db.Open();
		var command = new ExpressiveDbCommand(
			connection, CommandType.Text, "update posts set title = title where id = 1");
		var nothing = new ExpressiveDbCommand(
			connection, CommandType.Text, "update posts set title = title where id = 99");

		DbResult<int> one = await command.Try().ExecuteNonQueryAsync(Ct);
		DbResult<int> zero = await nothing.Try().ExecuteNonQueryAsync(Ct);

		Assert.Equal(1, one.OrThrow());
		Assert.True(zero.IsSuccess);
		Assert.Equal(0, zero.OrThrow());
	}

	[Fact]
	public static async Task ExpressiveCommand_AFailure_IsTheFailure()
	{
		using BlogDatabase db = new();
		using SqliteConnection connection = db.Open();
		var command = new ExpressiveDbCommand(
			connection, CommandType.Text, "update no_such_table set a = 1");

		DbResult<int> result = await command.Try().ExecuteNonQueryAsync(Ct);

		Assert.True(result.IsFailure);
		Assert.IsType<SqliteException>(result.Error);
	}

	[Fact]
	public static async Task ExpressiveCommand_Map_GivesAMappedCommand_WithItsOwnTry()
	{
		using BlogDatabase db = new();
		using SqliteConnection connection = db.Open();
		var command = new ExpressiveDbCommand(
			connection,
			CommandType.Text,
			"select id, author_id as AuthorId, title, is_published as IsPublished from posts order by id");

		DbResult<List<Post>> posts = await command.Map<Post>().Try().ToListAsync(Ct);

		Assert.Equal([1, 2, 3, 4], posts.OrThrow().Select(static p => p.Id));
	}
}
