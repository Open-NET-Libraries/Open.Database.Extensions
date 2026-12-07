namespace Open.Database.Extensions.Unions.Tests;

// Cancellation (decision 2): the terminal's own token always throws, after .Try(), and is never a case.
// An OperationCanceledException while that token is not canceled is an ordinary failure.
[ExcludeFromCodeCoverage]
public static class CancellationTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	const string Canceled
		= "The call was canceled by its cancellation token.";

	static CancellationToken CanceledToken()
	{
		using CancellationTokenSource source = new();
		source.Cancel();
		return source.Token;
	}

	// ---- a token canceled during the read ----

	[Fact]
	public static async Task ATokenCanceledDuringASuspendedRead_ThrowsTheCancellation_OnEveryCollectingTerminal()
	{
		// The refill never ends by itself (its gate is never completed): the read is waiting when the token is canceled, and only the cancellation ends it.
		static MappedQuery<SynPost> Slow() => Synthetic.Rows(3, suspends: true, refillMicroseconds: 1, gate: new TaskCompletionSource().Task);

		await ThrowsWhenCanceledDuringTheRead(Slow(), static (query, token) => query.Try().ToListAsync(token).AsTaskValue().AsTask());
		await ThrowsWhenCanceledDuringTheRead(Slow(), static (query, token) => query.Try().ToArrayAsync(token).AsTaskValue().AsTask());
		await ThrowsWhenCanceledDuringTheRead(Slow(), static (query, token) => query.Try().CountAsync(token).AsTaskValue().AsTask());
		await ThrowsWhenCanceledDuringTheRead(Slow(), static (query, token) => query.Skip(1).Try().FirstAsync(token).AsTaskValue().AsTask());
		await ThrowsWhenCanceledDuringTheRead(Slow(), static (query, token) => query.Skip(1).Try().SingleAsync(token).AsTaskValue().AsTask());
		await ThrowsWhenCanceledDuringTheRead(Slow(), static (query, token) => query.Try().ToDictionaryAsync(static p => p.Id, token).AsTaskValue().AsTask());
	}

	static async Task ThrowsWhenCanceledDuringTheRead(
		MappedQuery<SynPost> query,
		Func<MappedQuery<SynPost>, CancellationToken, Task> terminal)
	{
		using CancellationTokenSource source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		Task running = terminal(query, source.Token);
		Assert.False(running.IsCompleted, "The read is waiting for the refill.");
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await running);

		Assert.True(ex.CancellationToken.IsCancellationRequested);
	}

	// ---- a provider that answers a cancellation with another exception ----

	[Fact]
	public static async Task ATokenCanceled_WhenTheProviderThrowsAnotherException_IsTheCancellation_WithTheProvidersExceptionInside()
	{
		var providerError = new InvalidOperationException("The provider says something else.");
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(
			new() { ThrowsWhenCanceled = providerError });
		using CancellationTokenSource source = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		ValueTask<DbResult<int>> running = DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(source.Token);
		Assert.False(running.IsCompleted);
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAsync<OperationCanceledException>(
			async () => await running);

		Assert.Equal(Canceled, ex.Message);
		Assert.Same(providerError, ex.InnerException);
		Assert.Equal(source.Token, ex.CancellationToken);
	}

	[Fact]
	public static async Task ATokenCanceled_WhenTheProviderThrowsAnotherException_OnAScalar_IsTheCancellation()
	{
		var providerError = new InvalidOperationException("The provider says something else.");
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(
			new() { ThrowsWhenCanceled = providerError });
		using CancellationTokenSource source = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		ValueTask<DbResult<int>> running = DbQuery
			.Text("select 1")
			.Scalar<int>()
			.Using(factory)
			.Try()
			.ExecuteScalarAsync(source.Token);
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAsync<OperationCanceledException>(
			async () => await running);

		Assert.Equal(Canceled, ex.Message);
		Assert.Same(providerError, ex.InnerException);
		Assert.Equal(source.Token, ex.CancellationToken);
	}

	[Fact]
	public static async Task ACanceledOperationCanceledException_ThatCarriesTheTerminalsToken_IsThrownAsItIs()
	{
		using CancellationTokenSource source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		var cancellation = new OperationCanceledException("The provider canceled it.", source.Token);
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(
			new() { ThrowsWhenCanceled = cancellation });

		ValueTask<DbResult<int>> running = DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(source.Token);
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await running);

		Assert.Same(cancellation, ex);
	}

	// ---- an OperationCanceledException while the terminal's token is not canceled ----

	static IDbConnectionFactory<StubConnection> ThrowsCancellation(OperationCanceledException cancellation)
		=> StubConnection.Factory(new() { Error = cancellation });

	[Fact]
	public static async Task AnOperationCanceledException_WithTheTokenNotCanceled_IsAFailure_AndCatchCatchesIt()
	{
		var timeout = new OperationCanceledException("The provider timed out.");
		IDbConnectionFactory<StubConnection> factory = ThrowsCancellation(timeout);

		DbResult<int> plain = await DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(Ct);
		DbResult<int> caught = await DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(Ct)
			.Catch(static _ => -1);
		DbResult<int> byType = await DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(Ct)
			.Catch(static (OperationCanceledException _) => -2);

		Assert.True(plain.IsFailure);
		Assert.Same(timeout, plain.Error);
		Assert.Equal(-1, caught.OrThrow());
		Assert.Equal(-2, byType.OrThrow());
	}

	[Fact]
	public static async Task AnOperationCanceledException_ThatCarriesAnotherCanceledToken_IsAFailure_WhenTheTerminalsTokenIsLive()
	{
		// The terminal goes by its own token, not by the exception's.
		var cancellation = new OperationCanceledException("Someone else's.", CanceledToken());
		IDbConnectionFactory<StubConnection> factory = ThrowsCancellation(cancellation);
		using CancellationTokenSource live = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		DbResult<int> result = await DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(live.Token);

		Assert.Same(cancellation, result.Error);
	}

	[Fact]
	public static async Task TheDefaultToken_MakesEveryFailureACase()
	{
		var error = new InvalidOperationException("x");
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new() { Error = error });
		var timeout = new OperationCanceledException("timed out");
		IDbConnectionFactory<StubConnection> timing = ThrowsCancellation(timeout);

#pragma warning disable xUnit1051 // This test is about a call without a token.
		DbResult<int> write = await DbNonQuery.Text("x").Using(factory).Try().ExecuteNonQueryAsync();
		DbResult<int> scalar = await DbQuery.Text("x").Scalar<int>().Using(factory).Try().ExecuteScalarAsync();
		DbResult<List<Post>> list = await DbQuery.Text("x").Map<Post>().Using(factory).Try().ToListAsync();
		DbResult<int> cancellation = await DbNonQuery.Text("x").Using(timing).Try().ExecuteNonQueryAsync();
#pragma warning restore xUnit1051

		Assert.Same(error, write.Error);
		Assert.Same(error, scalar.Error);
		Assert.Same(error, list.Error);
		Assert.Same(timeout, cancellation.Error);
	}

	// ---- a terminal inside an operator ----

	[Fact]
	public static async Task ATerminalInsideThen_WhoseTokenIsCanceled_ThrowsThroughTheChain()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		AuthorCommands authors = new(db.Factory);
		CancellationToken canceled = CanceledToken();

		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await posts.ById(1)
				.Try().SingleAsync(Ct)
				.Then(post => authors.ById(post.AuthorId)
					.Try().SingleAsync(canceled)
					.Then(author => $"{post.Title}, by {author.Name}")));

		Assert.True(ex.CancellationToken.IsCancellationRequested);
	}

	[Fact]
	public static async Task ATerminalInsideThen_WhoseTokenIsCanceled_ThrowsThroughTheChain_OnASuspendedFirstStep()
	{
		using BlogDatabase db = new();
		AuthorCommands authors = new(db.Factory);
		CancellationToken canceled = CanceledToken();
		TaskCompletionSource<DbResult<int>> gate = Modes.Gate<DbResult<int>>();

		ValueTask<DbResult<string>> chain = new ValueTask<DbResult<int>>(gate.Task)
			.Then(id => authors.ById(id)
				.Try().SingleAsync(canceled)
				.Then(author => author.Name));
		Assert.False(chain.IsCompleted);
		gate.SetResult(1);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await chain);
	}

	[Fact]
	public static async Task ACanceledToken_NeverMakesAFailureCase_AcrossAChain()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken canceled = CanceledToken();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await posts.ById(1)
				.Try().SingleAsync(canceled)
				.OnFailure(static _ => Assert.Fail("A cancellation is never a failure case."))
				.Catch(static _ => new Post(0, 0, "caught", false)));
	}
}
