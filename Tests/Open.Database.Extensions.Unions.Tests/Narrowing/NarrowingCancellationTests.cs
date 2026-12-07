namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 15 item 4 and 10.4 ("cancellation unchanged"): the DbTry twin of TryRun.Fail does exactly what the DbResult one does.
// When the terminal's token is canceled and the call fails, an OperationCanceledException whose own token is canceled is thrown again as it is;
// any other exception (a provider's, for the canceled command) is thrown wrapped, with the provider's exception as InnerException. It is never a case.
// When the token is not canceled, the same provider exception is an ordinary failure case.
// One test per new terminal family: collections, AnyAsync and CountAsync, ExecuteNonQueryAsync, ExecuteReturnAsync, ExecuteOutputAsync.
[ExcludeFromCodeCoverage]
public static class NarrowingCancellationTests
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

	// ---- a token canceled during a suspended read: the collecting terminals ----

	static MappedQuery<SynPost> Slow()
		=> Synthetic.Rows(3, suspends: true, refillMicroseconds: 1, gate: new TaskCompletionSource().Task);

	static async Task ThrowsWhenCanceledDuringTheRead(Func<MappedQuery<SynPost>, CancellationToken, Task> terminal)
	{
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		Task running = terminal(Slow(), source.Token);
		Assert.False(running.IsCompleted, "The read is waiting for the refill.");
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await running);

		Assert.True(ex.CancellationToken.IsCancellationRequested);
	}

	[Fact]
	public static async Task ACollectingTerminal_ThatReturnsADbTry_ThrowsTheCancellation_NeverACase()
	{
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Try().ToListAsync(t).AsTask());
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Try().ToArrayAsync(t).AsTask());
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Try().ToImmutableArrayAsync(t).AsTask());
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Try().ToHashSetAsync(t).AsTask());
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Try().ToDictionaryAsync(static p => p.Id, t).AsTask());
	}

	[Fact]
	public static async Task AnyAsyncAndCountAsync_ThatReturnADbTry_ThrowTheCancellation_NeverACase()
	{
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Skip(1).Try().AnyAsync(t).AsTask());
		await ThrowsWhenCanceledDuringTheRead(static (q, t) => q.Try().CountAsync(t).AsTask());
	}

	// ---- a provider that answers a cancellation with another exception ----

	static async Task AssertWrapped<T>(
		Func<IDbConnectionFactory<StubConnection>, CancellationToken, ValueTask<DbTry<T>>> terminal)
	{
		var providerError = new InvalidOperationException("The provider says something else.");
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new() { ThrowsWhenCanceled = providerError });
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		ValueTask<DbTry<T>> running = terminal(factory, source.Token);
		Assert.False(running.IsCompleted);
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAsync<OperationCanceledException>(async () => await running);

		Assert.Equal(Canceled, ex.Message);
		Assert.Same(providerError, ex.InnerException);
		Assert.Equal(source.Token, ex.CancellationToken);
	}

	[Fact]
	public static Task ExecuteNonQueryAsync_ReturningADbTry_WrapsTheProvidersException_WhenTheTokenIsCanceled()
		=> AssertWrapped(static (f, t) => DbNonQuery.Text("update x set y = 1").Using(f).Try().ExecuteNonQueryAsync(t));

	[Fact]
	public static Task ExecuteReturnAsync_ReturningADbTry_WrapsTheProvidersException_WhenTheTokenIsCanceled()
		=> AssertWrapped(static (f, t) => DbNonQuery.Text("update x set y = 1").Using(f).Try().ExecuteReturnAsync<int>(t));

	[Fact]
	public static Task ExecuteOutputAsync_ReturningADbTry_WrapsTheProvidersException_WhenTheTokenIsCanceled()
		=> AssertWrapped(static (f, t) => DbNonQuery.Procedure("dbo.P").Output<int?>("total").Using(f).Try().ExecuteOutputAsync(t));

	[Fact]
	public static async Task ACanceledOperationCanceledException_ThatCarriesTheTerminalsToken_IsThrownAsItIs_OnADbTryTerminal()
	{
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		var cancellation = new OperationCanceledException("The provider canceled it.", source.Token);
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new() { ThrowsWhenCanceled = cancellation });

		ValueTask<DbTry<int>> running = DbNonQuery.Text("update x set y = 1").Using(factory).Try().ExecuteNonQueryAsync(source.Token);
		await source.CancelAsync();

		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await running);

		Assert.Same(cancellation, ex);
	}

	// ---- the token is not canceled: the same exception is an ordinary failure case ----

	[Fact]
	public static async Task AProviderException_WithTheTokenNotCanceled_IsAFailureCase_OnEveryDbTryTerminalOfTheCalls()
	{
		var error = new InvalidOperationException("The provider says something else.");
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new() { Error = error });
		using var live = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		DbTry<int> write = await DbNonQuery.Text("x").Using(factory).Try().ExecuteNonQueryAsync(live.Token);
		DbTry<int> returned = await DbNonQuery.Text("x").Using(factory).Try().ExecuteReturnAsync<int>(live.Token);
		DbTry<int?> output = await DbNonQuery.Procedure("dbo.P").Output<int?>("total").Using(factory).Try().ExecuteOutputAsync(live.Token);
		DbTry<List<Post>> list = await DbQuery.Text("x").Map<Post>().Using(factory).Try().ToListAsync(live.Token);

		Assert.Same(error, write.Error);
		Assert.Same(error, returned.Error);
		Assert.Same(error, output.Error);
		Assert.Same(error, list.Error);
	}

	[Fact]
	public static async Task AnOperationCanceledException_WithTheTokenNotCanceled_IsAFailure_OnADbTry_AndCatchCatchesIt()
	{
		var timeout = new OperationCanceledException("The provider timed out.");
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new() { Error = timeout });

		DbTry<int> plain = await DbNonQuery.Text("x").Using(factory).Try().ExecuteNonQueryAsync(Ct);
		int caught = await DbNonQuery.Text("x").Using(factory).Try().ExecuteNonQueryAsync(Ct).Catch(static _ => -1);
		DbTry<int> byType = await DbNonQuery.Text("x").Using(factory).Try().ExecuteNonQueryAsync(Ct).Catch(static (OperationCanceledException _) => -2);

		Assert.True(plain.IsFailure);
		Assert.Same(timeout, plain.Error);
		Assert.Equal(-1, caught);
		Assert.Equal(-2, byType.OrThrow());
	}

	// ---- a canceled token is never a case across a chain on a DbTry ----

	[Fact]
	public static async Task ACanceledToken_NeverMakesAFailureCase_AcrossAChainOnADbTry()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken canceled = CanceledToken();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await posts.ByAuthor(1)
				.Try().ToListAsync(canceled)
				.OnFailure(static _ => Assert.Fail("A cancellation is never a failure case."))
				.Catch(static _ => []));
	}

	[Fact]
	public static async Task ATokenCanceledAfterTheRead_IsNotSeen_OnADbTryTerminal()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);

		DbTry<List<Post>> read = await posts.ByAuthor(1).Try().ToListAsync(source.Token);
		await source.CancelAsync();

		Assert.True(read.IsSuccess);
		Assert.Equal(2, read.OrThrow().Count);
	}
}
