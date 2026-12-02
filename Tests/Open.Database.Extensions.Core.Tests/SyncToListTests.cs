using Open.Database.Extensions.Core;
using System.Buffers;
using static Open.Database.Extensions.Tests.ChannelWait;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The synchronous ToList reads into the chain of pooled arrays and copies once, as ToListAsync does,
// so a list is exactly as long as its rows, the arrays go back however the call ends, and the
// copy-out clearing applies to it (CopyOutClearingTests).
[ExcludeFromCodeCoverage]
public static class SyncToListTests
{
	static CountingPool<CopyOutRow> NewPool()
		=> new()
		{
			RoundUp = true,
			Sentinel = static () => new CopyOutRow(-1),
			IsDirty = static a => a.Any(static r => r.Id > 0),
		};

	static MappedCommand<CopyOutRow> Rows(int n, int? failAtRow = null, ArrayPool<CopyOutRow>? pool = null)
	{
		MappedCommand<CopyOutRow> view = new FakeDbCommand(
			new FakeDbConnection(),
			() => new ChannelTestReader(n, failAtRow: failAtRow))
			.Map<CopyOutRow>();

		return pool is null ? view : view.UsePool(pool, clearOnReturn: true);
	}

	public static TheoryData<int> Sizes
		=> [0, 1, 15, 16, 17, 48, 49, 100, 8191, 8192, 8193, 20_000];

	[Theory, MemberData(nameof(Sizes))]
	public static void ToList_ReturnsEveryRowInOrder_ExactlySized(int n)
	{
		List<CopyOutRow> rows = Rows(n).ToList();

		Assert.Equal(n, rows.Count);
		Assert.Equal(n, rows.Capacity);
		for (int i = 0; i < n; i++) Assert.Equal(i + 1, rows[i].Id);
	}

	[Fact]
	public static void WithSkipAndTake_OnlyThoseRowsArrive()
	{
		List<CopyOutRow> list = Rows(100).Skip(10).Take(30).ToList();

		Assert.Equal(30, list.Count);
		Assert.Equal(11, list[0].Id);
		Assert.Equal(40, list[^1].Id);
	}

	[Fact]
	public static void ATakeOfZero_RentsNothingAndReturnsEmpty()
	{
		CountingPool<CopyOutRow> pool = NewPool();

		Assert.Empty(Rows(50, pool: pool).Take(0).ToList());
		Assert.Equal(0, pool.Rents);
	}

	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	[InlineData(100)]
	[InlineData(9000)]
	public static async Task EveryArray_GoesBack_AndIsCleanWhenItDoes(int n)
	{
		CountingPool<CopyOutRow> pool = NewPool();

		Assert.Equal(n, Rows(n, pool: pool).ToList().Count);

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.Equal(pool.Rents, pool.Returns);
		Assert.Equal(0, pool.DirtyReturns);
		Assert.Equal(n == 0, pool.Rents == 0);
	}

	[Fact]
	public static async Task AFailureMidRead_ReturnsEveryArray_AndThrows()
	{
		CountingPool<CopyOutRow> pool = NewPool();

		Assert.Throws<InvalidOperationException>(
			() => Rows(100, failAtRow: 40, pool: pool).ToList());

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Rents > 0);
		Assert.Equal(pool.Rents, pool.Returns);
		Assert.Equal(0, pool.DirtyReturns);
	}

	// A bare IDataReader has no DbDataReader fast path: it is read through the same chain.
	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	[InlineData(100)]
	[InlineData(5000)]
	public static void ABareIDataReader_ReadsIntoTheSameChain(int n)
	{
		IDataReader reader = FakeReader.Create(["Id"], [.. Enumerable.Range(1, n).Select(static i => (object?[])[i])]);

		List<int> list = reader.Map<int>().ToList();

		Assert.Equal(Enumerable.Range(1, n), list);
		Assert.Equal(n, list.Capacity);
	}

	// A row type of its own, so no other test rents or parks its chain.
	sealed record FailRow(int Id);

	static object? ParkedChain<T>()
		=> typeof(ChunkChain<T>)
			.GetField("_spare", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!
			.GetValue(null);

	static InvalidOperationException ThirdRowFails(IDataReader reader)
	{
		int seen = 0;
		MappedReader<FailRow> view = reader.Map<FailRow>(r
			=> ++seen == 3
				? throw new InvalidOperationException("mapper failed")
				: new FailRow((int)r.GetValue(0)));

		return Assert.Throws<InvalidOperationException>(() => view.ToList());
	}

	[Fact]
	public static void AFailureMidRead_OfAReader_GivesTheChainBack_AndThrowsTheMappersOwnFailure()
	{
		object?[][] rows = [.. Enumerable.Range(1, 20).Select(static i => (object?[])[i])];
		Assert.Null(ParkedChain<FailRow>());

		// The fast path of a DbDataReader, then a bare IDataReader: the chain is parked again after each.
		InvalidOperationException db = ThirdRowFails(FakeReader.CreateDb(["Id"], rows));
		Assert.NotNull(ParkedChain<FailRow>());
		InvalidOperationException bare = ThirdRowFails(FakeReader.Create(["Id"], rows));
		// It took the parked chain and gave it back: a chain not disposed would leave none.
		Assert.NotNull(ParkedChain<FailRow>());

		// The caller's own mapper failure comes out as it was thrown, on both paths.
		Assert.Equal("mapper failed", db.Message);
		Assert.Equal("mapper failed", bare.Message);
	}
}
