namespace Open.Database.Extensions.Unions.Tests;

// The second cancellation decision: a token that is canceled after the read has finished is not seen. The result is the value that was read, never a cancellation.
// The first (a token already canceled throws at the call, on every terminal) is CanceledAtTheCallTests.
[ExcludeFromCodeCoverage]
public static class CancelAfterTheReadTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static async Task<DbResult<T>> CancelAfter<T>(CancellationTokenSource source, ValueTask<DbResult<T>> terminal)
	{
		// The cancel happens inside the chain, after the terminal's read: the step that follows must still see the value.
		DbResult<T> result = await terminal.OnSuccess(source, static (source, _) => source.Cancel());
		return result;
	}

	static async Task<DbTry<T>> CancelAfter<T>(CancellationTokenSource source, ValueTask<DbTry<T>> terminal)
	{
		DbTry<T> result = await terminal.OnSuccess(source, static (source, _) => source.Cancel());
		return result;
	}

	[Fact]
	public static async Task ATokenCanceledAfterTheRead_IsNotSeen_OnEveryTerminalThatSqliteRuns()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken token = Ct;

		var results = new List<(string Name, bool Success)>();

		async Task Add<TResult>(string name, Func<CancellationTokenSource, Task<TResult>> terminal, Func<TResult, bool> succeeded)
		{
			using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
			TResult result = await terminal(source);

			// The chain's own cancellation is canceled now, and the result is still the value.
			Assert.True(source.IsCancellationRequested, name);
			results.Add((name, succeeded(result)));
		}

		Task Run<T>(string name, Func<ValueTask<DbResult<T>>> terminal)
			=> Add(name, source => CancelAfter(source, terminal()), static result => result.IsSuccess);

		Task RunTry<T>(string name, Func<ValueTask<DbTry<T>>> terminal)
			=> Add(name, source => CancelAfter(source, terminal()), static result => result.IsSuccess);

		await Run("FirstAsync", () => posts.ById(1).Try().FirstAsync(token));
		await Run("SingleAsync", () => posts.ById(1).Try().SingleAsync(token));
		await RunTry("ToListAsync", () => posts.ByAuthor(1).Try().ToListAsync(token));
		await RunTry("ToArrayAsync", () => posts.ByAuthor(1).Try().ToArrayAsync(token));
		await RunTry("ToImmutableArrayAsync", () => posts.ByAuthor(1).Try().ToImmutableArrayAsync(token));
		await RunTry("ToHashSetAsync", () => posts.ByAuthor(1).Try().ToHashSetAsync(token));
		await RunTry("ToDictionaryAsync(key)", () => posts.ByAuthor(1).Try().ToDictionaryAsync(static p => p.Id, token));
		await RunTry("ToDictionaryAsync(key, value)", () => posts.ByAuthor(1).Try().ToDictionaryAsync(static p => p.Id, static p => p.Title, token));
		await RunTry("AnyAsync", () => posts.ByAuthor(1).Try().AnyAsync(token));
		await RunTry("CountAsync", () => posts.ByAuthor(1).Try().CountAsync(token));
		await Run("ExecuteScalarAsync", () => posts.CommentCount(1).Try().ExecuteScalarAsync(token));
		await RunTry("ExecuteNonQueryAsync", () => DbNonQuery.Text("insert into posts values (50, 1, 'later', 1)").Using(db.Factory).Try().ExecuteNonQueryAsync(token));

		Assert.Equal(12, results.Count);
		Assert.True(results.All(static r => r.Success), string.Join(", ", results.Where(static r => !r.Success).Select(static r => r.Name)));
	}

	[Fact]
	public static async Task ATokenCanceledAfterTheRead_StaysCanceled_AndALaterTerminalWithItThrowsAtTheCall()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		DbResult<List<Post>> read = await posts.ByAuthor(1).Try().ToListAsync(source.Token);
		await source.CancelAsync();

		// What was read is a value, and stays one; the token's cancellation is seen only by a call made after it.
		Assert.True(read.IsSuccess);
		Assert.Equal(2, read.OrThrow().Count);
#pragma warning disable CA2012 // The call throws before it returns a ValueTask; there is nothing to await.
#pragma warning disable RCS1021 // Convert lambda expression body to expression body
		Assert.Throws<OperationCanceledException>(() => { _ = posts.ByAuthor(1).Try().ToListAsync(source.Token); });
#pragma warning restore RCS1021 // Convert lambda expression body to expression body
#pragma warning restore CA2012
	}
}
