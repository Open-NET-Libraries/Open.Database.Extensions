#pragma warning disable CA2012 // These tests await a ValueTask twice on purpose, to pin what a second await does.

namespace Open.Database.Extensions.Unions.Tests;

// A result task is single-use: await it once. These tests pin what a second await does today, per path, so the article's sentence is true.
// The sentence promises nothing about a second await: on the suspended path the task is pooled, so the second await throws; on the completed path it happens to work.
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class SingleUseTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	[Fact]
	public static async Task ACompletedResultTask_AwaitedTwice_GivesTheSameResultBoth_Times()
	{
		MappedQuery<SynPost> query = Synthetic.Rows(3, suspends: false);

		ValueTask<DbResult<List<SynPost>>> task = query.Try().ToListAsync(Ct);
		Assert.True(task.IsCompleted);

		DbResult<List<SynPost>> first = await task;
		DbResult<List<SynPost>> second = await task;

		Assert.Equal(3, first.OrThrow().Count);
		Assert.Same(first.OrThrow(), second.OrThrow());
	}

	[Fact]
	public static async Task ASuspendedResultTask_AwaitedTwice_ThrowsTheSecondTime_BecauseItIsPooled()
	{
		MappedQuery<SynPost> query = Synthetic.Rows(5, suspends: true, refillMicroseconds: 50);

		ValueTask<DbResult<List<SynPost>>> task = query.Try().ToListAsync(Ct);
		Assert.False(task.IsCompleted, "The read should have suspended.");

		DbResult<List<SynPost>> first = await task;
		Assert.Equal(5, first.OrThrow().Count);

		await Assert.ThrowsAsync<InvalidOperationException>(async () => await task);
	}

	[Fact]
	public static async Task TheWayToUseAResultTwice_IsToAwaitItIntoALocal()
	{
		MappedQuery<SynPost> query = Synthetic.Rows(5, suspends: true, refillMicroseconds: 50);

		DbResult<List<SynPost>> result = await query.Try().ToListAsync(Ct);

		Assert.Equal(5, result.OrThrow().Count);
		Assert.Equal(5, result.OrThrow().Count);
	}
}
