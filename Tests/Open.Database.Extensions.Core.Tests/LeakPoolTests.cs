using System.Buffers;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The call rents from a pool the test owns, which counts what came back. ArrayPool<T>.Shared is not observed by array identity:
// it may drop the arrays it holds after a garbage collection, so what it hands out next need not be what was returned to it.
// An array that is not returned is not a memory leak (the garbage collector reclaims it); it costs the pool one array.
[ExcludeFromCodeCoverage]
public static class LeakPoolTests
{
	sealed class Row { public int Id { get; set; } public string? Name { get; set; } }

	static readonly object?[][] ThreeRows = [[1, "a"], [2, "b"], [3, "c"]];

	// Runs the call, then checks that it rented, and that every array it rented came back to the pool, once.
	static async Task ReturnsItsBuffer(DbScript script, Func<MappedQuery<Row>, Task> call)
	{
		var pool = new CountingPool<Row>();
		var tally = new DbTally(script);
		try
		{
			await call(tally.NewOpenConnection().Command("select 1").Map<Row>().UsePool(pool, clearOnReturn: true));
		}
		catch (Exception ex) when (ex is InvalidOperationException or InvalidCastException or ValueMappingException or OperationCanceledException)
		{
			// The scenarios below make the call fail on purpose.
		}

		Assert.True(pool.Rents > 0, "The call rented no array.");
		Assert.Equal(0, pool.Outstanding);
		Assert.Equal(0, pool.Unmatched);
	}

	// The pool the tests below replace with their own.
	[Fact]
	public static void TheDefaultPool_IsTheSharedPool()
		=> Assert.Same(ArrayPool<Row>.Shared, Views.Defaults<Row>.Config.Pool);

	[Fact]
	public static Task ToArray_Success_ReturnsTheBuffer()
		=> ReturnsItsBuffer(new() { Rows = ThreeRows },
			q => { q.ToArray(); return Task.CompletedTask; });

	[Fact]
	public static Task ToArray_ReadFails_ReturnsTheBuffer()
		=> ReturnsItsBuffer(new() { Rows = ThreeRows, FailOnRead = 2 },
			q => { q.ToArray(); return Task.CompletedTask; });

	[Fact]
	public static Task ToArrayAsync_Success_ReturnsTheBuffer()
		=> ReturnsItsBuffer(new() { Rows = ThreeRows },
			async q => await q.ToArrayAsync(TestContext.Current.CancellationToken));

	[Fact]
	public static Task ToArrayAsync_ReadFails_ReturnsTheBuffer()
		=> ReturnsItsBuffer(new() { Rows = ThreeRows, FailOnRead = 2 },
			async q => await q.ToArrayAsync(TestContext.Current.CancellationToken));

	[Fact]
	public static Task ToArrayAsync_MappingFails_ReturnsTheBuffer()
		=> ReturnsItsBuffer(new() { Rows = [[1, "a"], ["not a number", "b"]] },
			async q => await q.ToArrayAsync(TestContext.Current.CancellationToken));

	[Fact]
	public static async Task ToArrayAsync_CancelledMidRead_ReturnsTheBuffer()
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
		await ReturnsItsBuffer(new() { Rows = ThreeRows, OnRead = n => { if (n == 2) cts.Cancel(); } },
			async q => await q.ToArrayAsync(cts.Token));
	}

	[Fact]
	public static Task ToImmutableArrayAsync_ReadFails_ReturnsTheBuffer()
		=> ReturnsItsBuffer(new() { Rows = ThreeRows, FailOnRead = 2 },
			async q => await q.ToImmutableArrayAsync(TestContext.Current.CancellationToken));
}
