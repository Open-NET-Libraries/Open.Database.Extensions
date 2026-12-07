using System.Data;

namespace Open.Database.Extensions.Unions.Tests;

// Each terminal on a read that completes at once and on one that suspends (the synthetic provider, with AsyncReads):
// the same result either way, and the task the terminal returns is complete in the first case and not complete in the second.
// The scalar and the write are driven by a stub provider that answers after a wait.
[ExcludeFromCodeCoverage]
public static class PathTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// One call of a terminal. When it suspends, the read (or the stub's answer) is held by a gate until the call's task has been checked,
	// so the check that the task is not complete cannot race the clock; the gate is released after the check, whatever the check finds.
	sealed class Run(bool suspends)
	{
		readonly TaskCompletionSource<bool>? _gate = suspends ? Modes.Gate<bool>() : null;

		public Task? Gate => _gate?.Task;

		public TryQuery<SynPost> Rows(int rows, int skip = 0)
			=> skip == 0
				? Synthetic.Rows(rows, suspends, gate: Gate).Try()
				: Synthetic.Rows(rows, suspends, gate: Gate).Skip(skip).Try();

		public IDbConnectionFactory<StubConnection> Stub()
			=> StubConnection.Factory(new() { Gate = Gate });

		public async Task<T> Settle<T>(ValueTask<T> task)
		{
			try
			{
				Assert.Equal(!suspends, task.IsCompleted);
			}
			finally
			{
				_gate?.TrySetResult(true);
			}

			return await task;
		}
	}
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task FirstAsync(bool suspends)
	{
		Run run = new(suspends);

		// Rows after the first are the ones that wait, so the first row is skipped.
		DbResult<SynPost> result = await run.Settle(
			run.Rows(2, skip: 1).FirstAsync(Ct));

		Assert.Equal(2, result.OrThrow().Id);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task FirstAsync_NoRow(bool suspends)
	{
		Run run = new(suspends);

		DbResult<SynPost> result = await run.Settle(
			run.Rows(2, skip: 2).FirstAsync(Ct));

		Assert.True(result.IsNone);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task SingleAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<SynPost> result = await run.Settle(
			run.Rows(2, skip: 1).SingleAsync(Ct));

		Assert.Equal(2, result.OrThrow().Id);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task SingleAsync_TwoRows_IsTheFailure(bool suspends)
	{
		Run run = new(suspends);

		DbResult<SynPost> result = await run.Settle(
			run.Rows(3, skip: 1).SingleAsync(Ct));

		Assert.True(result.IsFailure);
		Assert.Equal("Sequence contains more than one element.", result.Error!.Message);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToListAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<List<SynPost>> result = await run.Settle(
			run.Rows(3).ToListAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToArrayAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<SynPost[]> result = await run.Settle(
			run.Rows(3).ToArrayAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToImmutableArrayAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<ImmutableArray<SynPost>> result = await run.Settle(
			run.Rows(3).ToImmutableArrayAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToHashSetAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<HashSet<SynPost>> result = await run.Settle(
			run.Rows(3).ToHashSetAsync(Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Select(static p => p.Id).Order());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToDictionaryAsync_KeyOnly(bool suspends)
	{
		Run run = new(suspends);

		DbResult<Dictionary<int, SynPost>> result = await run.Settle(
			run.Rows(3).ToDictionaryAsync(static p => p.Id, Ct));

		Assert.Equal([1, 2, 3], result.OrThrow().Keys.Order());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToDictionaryAsync_KeyAndValue(bool suspends)
	{
		Run run = new(suspends);

		DbResult<Dictionary<int, string>> result = await run.Settle(
			run.Rows(3).ToDictionaryAsync(static p => p.Id, static p => p.Title, Ct));

		Assert.Equal("Title 0", result.OrThrow()[1]);
		Assert.Equal(3, result.OrThrow().Count);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ToDictionaryAsync_ASelectorThatThrows_IsTheFailure(bool suspends)
	{
		Run run = new(suspends);

		var thrown = new InvalidOperationException("The key selector failed.");

		DbResult<Dictionary<int, SynPost>> result = await run.Settle(
			run.Rows(3).ToDictionaryAsync<int>(p => throw thrown, Ct));

		Assert.Same(thrown, result.Error);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AnyAsync(bool suspends)
	{
		Run first = new(suspends);
		Run second = new(suspends);

		DbResult<bool> any = await first.Settle(
			first.Rows(2, skip: 1).AnyAsync(Ct));
		DbResult<bool> none = await second.Settle(
			second.Rows(2, skip: 2).AnyAsync(Ct));

		Assert.True(any.OrThrow());
		Assert.False(none.OrThrow());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task CountAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<int> result = await run.Settle(
			run.Rows(3).CountAsync(Ct));

		Assert.Equal(3, result.OrThrow());
	}

	// ---- the scalar and the write, on a stub that waits ----

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteScalarAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<int> result = await run.Settle(
			DbQuery.Text("select 1").Scalar<int>().Using(run.Stub()).Try().ExecuteScalarAsync(Ct));

		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteScalarAsync_NoRow_IsNone(bool suspends)
	{
		Run run = new(suspends);

		// A provider answers no row with a null scalar.
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(
			new() { Gate = run.Gate, Scalar = null });

		DbResult<int> result = await run.Settle(
			DbQuery.Text("select 1").Scalar<int>().Using(factory).Try().ExecuteScalarAsync(Ct));

		Assert.True(result.IsNone);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteNonQueryAsync(bool suspends)
	{
		Run run = new(suspends);

		DbResult<int> result = await run.Settle(
			DbNonQuery.Text("update x set y = 1").Using(run.Stub()).Try().ExecuteNonQueryAsync(Ct));

		Assert.Equal(3, result.OrThrow());
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ExecuteNonQueryAsync_OnAnExpressiveCommand(bool suspends)
	{
		Run run = new(suspends);

		using var connection = new StubConnection(new() { Gate = run.Gate });
		var command = new ExpressiveDbCommand(connection, CommandType.Text, "update x set y = 1");

		DbResult<int> result = await run.Settle(
			command.Try().ExecuteNonQueryAsync(Ct));

		Assert.Equal(3, result.OrThrow());
	}
}
