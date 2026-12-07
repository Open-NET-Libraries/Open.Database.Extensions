using System.Data;

namespace Open.Database.Extensions.Unions.Tests;

// Each terminal on a read that completes at once and on one that suspends (the synthetic provider, with AsyncReads):
// the same result either way, and the task the terminal returns is complete in the first case and not complete in the second.
// The scalar and the write are driven by a stub provider that answers after a wait.
[ExcludeFromCodeCoverage]
public static class PathTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// A suspended read waits on another thread for the refill of the provider's buffer.
	static async Task<T> Settle<T>(bool suspends, ValueTask<T> task)
	{
		Assert.Equal(!suspends, task.IsCompleted);
		return await task;
	}

	static TryQuery<SynPost> Rows(int rows, bool suspends, int skip = 0)
		=> skip == 0
			? Synthetic.Rows(rows, suspends).Try()
			: Synthetic.Rows(rows, suspends).Skip(skip).Try();

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task FirstAsync(bool suspends)
	{
		// Rows after the first are the ones that wait, so the first row is skipped.
		DbResult<SynPost> result = await Settle(
			suspends, Rows(2, suspends, skip: 1).FirstAsync(Ct));

		Assert.Equal(2, result.OrThrow().Id);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task FirstAsync_NoRow(bool suspends)
	{
		DbResult<SynPost> result = await Settle(
			suspends, Rows(2, suspends, skip: 2).FirstAsync(Ct));

		Assert.True(result.IsNone);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task SingleAsync(bool suspends)
	{
		DbResult<SynPost> result = await Settle(
			suspends, Rows(2, suspends, skip: 1).SingleAsync(Ct));

		Assert.Equal(2, result.OrThrow().Id);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task SingleAsync_TwoRows_IsTheFailure(bool suspends)
	{
		DbResult<SynPost> result = await Settle(
			suspends, Rows(3, suspends, skip: 1).SingleAsync(Ct));

		Assert.True(result.IsFailure);
		Assert.Equal("Sequence contains more than one element.", result.Error!.Message);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToListAsync(bool suspends)
	{
		DbResult<List<SynPost>> result = await Settle(
			suspends, Rows(3, suspends).ToListAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToArrayAsync(bool suspends)
	{
		DbResult<SynPost[]> result = await Settle(
			suspends, Rows(3, suspends).ToArrayAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToImmutableArrayAsync(bool suspends)
	{
		DbResult<ImmutableArray<SynPost>> result = await Settle(
			suspends, Rows(3, suspends).ToImmutableArrayAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToHashSetAsync(bool suspends)
	{
		DbResult<HashSet<SynPost>> result = await Settle(
			suspends, Rows(3, suspends).ToHashSetAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id).Order());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToDictionaryAsync_KeyOnly(bool suspends)
	{
		DbResult<Dictionary<int, SynPost>> result = await Settle(
			suspends, Rows(3, suspends).ToDictionaryAsync(static p => p.Id, Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Keys.Order());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToDictionaryAsync_KeyAndValue(bool suspends)
	{
		DbResult<Dictionary<int, string>> result = await Settle(
			suspends, Rows(3, suspends).ToDictionaryAsync(static p => p.Id, static p => p.Title, Ct));

		Assert.Equal("Title 0", result.OrThrow()[1]);
		Assert.Equal(3, result.OrThrow().Count);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToDictionaryAsync_ASelectorThatThrows_IsTheFailure(bool suspends)
	{
		var thrown = new InvalidOperationException("The key selector failed.");

		DbResult<Dictionary<int, SynPost>> result = await Settle(
			suspends, Rows(3, suspends).ToDictionaryAsync<int>(p => throw thrown, Ct));

		Assert.Same(thrown, result.Error);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AnyAsync(bool suspends)
	{
		DbResult<bool> any = await Settle(
			suspends, Rows(2, suspends, skip: 1).AnyAsync(Ct));
		DbResult<bool> none = await Settle(
			suspends, Rows(2, suspends, skip: 2).AnyAsync(Ct));

		Assert.True(any.OrThrow());
		Assert.False(none.OrThrow());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task CountAsync(bool suspends)
	{
		DbResult<int> result = await Settle(
			suspends, Rows(3, suspends).CountAsync(Ct));

		Assert.Equal(3, result.OrThrow());
	}

	// ---- the scalar and the write, on a stub that waits ----

	static IDbConnectionFactory<StubConnection> Stub(bool suspends)
		=> StubConnection.Factory(new() { Suspends = suspends });

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteScalarAsync(bool suspends)
	{
		DbResult<int> result = await Settle(
			suspends,
			DbQuery.Text("select 1").Scalar<int>().Using(Stub(suspends)).Try().ExecuteScalarAsync(Ct));

		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteScalarAsync_NoRow_IsNone(bool suspends)
	{
		// A provider answers no row with a null scalar.
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(
			new() { Suspends = suspends, Scalar = null });

		DbResult<int> result = await Settle(
			suspends,
			DbQuery.Text("select 1").Scalar<int>().Using(factory).Try().ExecuteScalarAsync(Ct));

		Assert.True(result.IsNone);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteNonQueryAsync(bool suspends)
	{
		DbResult<int> result = await Settle(
			suspends,
			DbNonQuery.Text("update x set y = 1").Using(Stub(suspends)).Try().ExecuteNonQueryAsync(Ct));

		Assert.Equal(3, result.OrThrow());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteNonQueryAsync_OnAnExpressiveCommand(bool suspends)
	{
		using var connection = new StubConnection(new() { Suspends = suspends });
		var command = new ExpressiveDbCommand(connection, CommandType.Text, "update x set y = 1");

		DbResult<int> result = await Settle(
			suspends, command.Try().ExecuteNonQueryAsync(Ct));

		Assert.Equal(3, result.OrThrow());
	}
}
