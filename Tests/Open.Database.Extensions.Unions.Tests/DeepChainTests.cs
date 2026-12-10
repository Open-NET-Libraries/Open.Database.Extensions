namespace Open.Database.Extensions.Unions.Tests;

// A long chain, built in a loop, completes one operator from inside the one before it.
// The task of an async method moves on to a thread-pool thread when little stack is left; a source that runs the next operator inline without that check overflows.
// A StackOverflow cannot be caught and ends the test process: a failure here shows as a crashed run, "Stack overflow." with these operators in its trace, not as a failed test.
//
// The canceled and the faulted chains are shorter: each operator rethrows the same exception, whose stack trace grows with each one, so the cost is quadratic.
[ExcludeFromCodeCoverage]
public static class DeepChainTests
{
	const int SucceedingDepth = 100_000;
	const int ThrowingDepth = 10_000;

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// Whether the source completes only after the chain is built, and whether the function of each operator gives a task (one that has completed, so nothing starts a new stack).
	public static TheoryData<bool, bool> Chains
		=> new()
		{
			{ false, false },
			{ false, true },
			{ true, false },
			{ true, true },
		};

	[Theory]
	[MemberData(nameof(Chains))]
	public static async Task OfADbResult(bool suspends, bool stepGivesATask)
	{
		Func<ValueTask<DbResult<int>>, ValueTask<DbResult<int>>> link = stepGivesATask
			? static t => t.Then(static x => ValueTask.FromResult(x + 1))
			: static t => t.Then(static x => x + 1);

		DbResult<int> succeeded = await Run(SucceedingDepth, link, suspends, new DbResult<int>(0));
		Assert.Equal(SucceedingDepth, succeeded.OrThrow());

		var error = new InvalidOperationException("The source failed.");
		DbResult<int> faulted = await Run(ThrowingDepth, link, suspends, default, error);
		Assert.Same(error, faulted.Error);

		await IsCanceled(link, suspends);
	}

	[Theory]
	[MemberData(nameof(Chains))]
	public static async Task OfADbTry(bool suspends, bool stepGivesATask)
	{
		Func<ValueTask<DbTry<int>>, ValueTask<DbTry<int>>> link = stepGivesATask
			? static t => t.Then(static x => ValueTask.FromResult(x + 1))
			: static t => t.Then(static x => x + 1);

		DbTry<int> succeeded = await Run(SucceedingDepth, link, suspends, new DbTry<int>(0));
		Assert.Equal(SucceedingDepth, succeeded.OrThrow());

		var error = new InvalidOperationException("The source failed.");
		DbTry<int> faulted = await Run(ThrowingDepth, link, suspends, default, error);
		Assert.Same(error, faulted.Error);

		await IsCanceled(link, suspends);
	}

	// A DbOption has no failure case: a faulted source is rethrown by each operator.
	[Theory]
	[MemberData(nameof(Chains))]
	public static async Task OfADbOption(bool suspends, bool stepGivesATask)
	{
		Func<ValueTask<DbOption<int>>, ValueTask<DbOption<int>>> link = stepGivesATask
			? static t => t.Then(static x => ValueTask.FromResult(x + 1))
			: static t => t.Then(static x => x + 1);

		DbOption<int> succeeded = await Run(SucceedingDepth, link, suspends, new DbOption<int>(0));
		Assert.Equal(SucceedingDepth, succeeded.OrThrow());

		var error = new InvalidOperationException("The source failed.");
		InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Run(ThrowingDepth, link, suspends, default, error));
		Assert.Same(error, thrown);

		await IsCanceled(link, suspends);
	}

	static async Task IsCanceled<T>(
		Func<ValueTask<T>, ValueTask<T>> link,
		bool suspends)
	{
		var cancellation = new OperationCanceledException("The source was canceled.", new CancellationToken(canceled: true));
		Task<T> chain = Run(ThrowingDepth, link, suspends, default!, cancellation);

		OperationCanceledException thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await chain);

		Assert.Same(cancellation, thrown);
		Assert.True(chain.IsCanceled);
	}

	// Builds <depth> operators on a source and completes it: at once, or from a pool thread, where the operators then run.
	static Task<T> Run<T>(
		int depth,
		Func<ValueTask<T>, ValueTask<T>> link,
		bool suspends,
		T value,
		Exception? error = null)
	{
		var gate = new TaskCompletionSource();
		if (!suspends)
		{
			gate.SetResult();
		}

		ValueTask<T> chain = new(Source(gate.Task, value, error));
		for (int i = 0; i < depth; i++)
		{
			chain = link(chain);
		}

		Assert.True(!suspends || !chain.IsCompleted, "The chain should be waiting for its source.");
		Task<T> end = chain.AsTask();
		if (suspends)
		{
			ThreadPool.QueueUserWorkItem(static g => g.SetResult(), gate, preferLocal: false);
		}

		return end.WaitAsync(TimeSpan.FromMinutes(5), Ct);
	}

	// An async method, so an OperationCanceledException leaves the task canceled and not faulted.
	static async Task<T> Source<T>(Task start, T value, Exception? error)
	{
		await start.ConfigureAwait(false);
		return error is null ? value : throw error;
	}
}
