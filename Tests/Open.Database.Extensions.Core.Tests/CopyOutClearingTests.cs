using Open.Database.Extensions.Core;
using System.Buffers;
using static Open.Database.Extensions.Tests.ChannelWait;

#nullable enable

namespace Open.Database.Extensions.Tests;

/// <summary>The row of the copy-out clearing tests: plain values, nothing to keep alive.</summary>
[ExcludeFromCodeCoverage]
internal readonly record struct CopyOutRow(int Id);

// The collecting terminals copy their rows out, so their pooling is not the
// caller's to see: with no pool offered they always clear the used rows,
// whatever the app-wide switch says; with UsePool they follow clearOnReturn.
// The pooled buffers and streams keep the other rule (PoolClearing.Resolve).
[ExcludeFromCodeCoverage]
public static class CopyOutClearingTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// A fresh array holds -1 rows, so a row with an Id above 0 is one that was
	// written and not cleared.
	static CountingPool<CopyOutRow> NewPool()
		=> new()
		{
			RoundUp = true,
			Sentinel = static () => new CopyOutRow(-1),
			IsDirty = static a => a.Any(static r => r.Id > 0),
		};

	// ---- the rule ------------------------------------------------------------

	[Theory]
	[InlineData(null, true)]
	[InlineData(true, true)]
	[InlineData(false, false)]
	public static void ResolveCopyOut_ValueRows_ClearUnlessUsePoolSaidNot(bool? clear, bool expected)
		=> Assert.Equal(expected, PoolClearing.ResolveCopyOut<int>(clear));

	[Theory]
	[InlineData(null)]
	[InlineData(true)]
	[InlineData(false)]
	public static void ResolveCopyOut_RowsThatHoldReferences_AreAlwaysCleared(bool? clear)
		=> Assert.True(PoolClearing.ResolveCopyOut<string>(clear));

	[Theory]
	[InlineData(null, false)]
	[InlineData(true, true)]
	[InlineData(false, false)]
	public static void TheBufferAndStreamRule_IsUnchanged(bool? clear, bool expected)
		=> Assert.Equal(expected, PoolClearing.Resolve<int>(clear, all: false));

	// ---- the chain (every collector) and the array sink (the synchronous ToArray) ----

	public static TheoryData<bool?, bool, bool> Cases => new()
	{
		// No pool offered: cleared, in place or by the bin.
		{ null, false, false },
		{ null, true, false },
		// UsePool(pool, true): cleared.
		{ true, false, false },
		// UsePool(pool, false): left as they are.
		{ false, false, true },
		{ false, true, true },
	};

	// Deferred: the chunk is too big to clear where it is released, so the bin does it.
	static ChunkConfig<CopyOutRow> Config(CountingPool<CopyOutRow> pool, bool? clear, bool deferred)
		=> TestConfig.Of(pool, clear, deferFromClearedBytes: deferred ? 1 : int.MaxValue);

	[Theory, MemberData(nameof(Cases))]
	public static async Task AChainOfValueRows_IsClearedWhenNoPoolIsOffered_AndFollowsUsePool(
		bool? clear, bool deferred, bool expectDirty)
	{
		CountingPool<CopyOutRow> pool = NewPool();

		using (var chain = ChunkChain<CopyOutRow>.Rent(Config(pool, clear, deferred)))
		{
			for (int i = 1; i <= 100; i++) chain.Add(new CopyOutRow(i));
			Assert.Equal(100, chain.ToArray().Length);
		}

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Returns > 1);
		Assert.Equal(expectDirty, pool.DirtyReturns > 0);
	}

	[Theory, MemberData(nameof(Cases))]
	public static async Task TheArraySink_IsClearedWhenNoPoolIsOffered_AndFollowsUsePool(
		bool? clear, bool deferred, bool expectDirty)
	{
		CountingPool<CopyOutRow> pool = NewPool();
		var sink = new ArraySink<CopyOutRow>(Config(pool, clear, deferred));
		try
		{
			// More than a first array holds, so an outgrown array is released too.
			for (int i = 1; i <= 100; i++) sink.Add(new CopyOutRow(i));
			Assert.Equal(100, sink.ToArray().Length);
		}
		finally
		{
			sink.Dispose();
		}

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Returns > 1);
		Assert.Equal(expectDirty, pool.DirtyReturns > 0);
	}

	[Fact]
	public static async Task ARowTypeThatHoldsReferences_IsClearedWhateverUsePoolSaid()
	{
		var pool = new CountingPool<PoolRow>
		{
			RoundUp = true,
			Sentinel = static () => new PoolRow(-1),
			IsDirty = static a => a.Any(static r => r is { Id: > 0 }),
		};

		using (var chain = ChunkChain<PoolRow>.Rent(TestConfig.Of(pool, false)))
		{
			for (int i = 1; i <= 100; i++) chain.Add(new PoolRow(i));
			Assert.Equal(100, chain.ToArray().Length);
		}

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Returns > 1);
		Assert.Equal(0, pool.DirtyReturns);
	}

	// ---- through the terminals of a view ---------------------------------------

	// clear: null is a query with no UsePool, whose configuration asks for nothing
	// (the default of an entry point), here over a pool the test can count.
	static MappedCommand<CopyOutRow> Rows(CountingPool<CopyOutRow> pool, bool? clear)
	{
		MappedCommand<CopyOutRow> view = new FakeDbCommand(
			new FakeDbConnection(),
			() => new ChannelTestReader(100))
			.Map<CopyOutRow>()
			.AsyncReads();

		return clear is bool choice
			? view.UsePool(pool, choice)
			: view.WithConfig(TestConfig.Of(pool, null));
	}

	public static TheoryData<string> Terminals
		=> [
			"ToListAsync", "ToArrayAsync", "ToImmutableArrayAsync", "ToHashSetAsync", "ToDictionaryAsync", "ToDictionaryAsync.Value",
			"ToList", "ToArray", "ToImmutableArray", "ToDictionary",
		];

	static async Task Run(string terminal, MappedCommand<CopyOutRow> view)
	{
		switch (terminal)
		{
			// The synchronous collectors read through RowReader.Collect, and ToList and ToArray through the chain and the array sink they write out themselves.
			case "ToList": Assert.Equal(100, view.ToList().Count); break;
			case "ToArray": Assert.Equal(100, view.ToArray().Length); break;
			case "ToImmutableArray": Assert.Equal(100, view.ToImmutableArray().Length); break;
			case "ToDictionary": Assert.Equal(100, view.ToDictionary(static r => r.Id).Count); break;
			case "ToListAsync": Assert.Equal(100, (await view.ToListAsync(Ct)).Count); break;
			case "ToArrayAsync": Assert.Equal(100, (await view.ToArrayAsync(Ct)).Length); break;
			case "ToImmutableArrayAsync": Assert.Equal(100, (await view.ToImmutableArrayAsync(Ct)).Length); break;
			case "ToHashSetAsync": Assert.Equal(100, (await view.ToHashSetAsync(cancellationToken: Ct)).Count); break;
			case "ToDictionaryAsync": Assert.Equal(100, (await view.ToDictionaryAsync(static r => r.Id, cancellationToken: Ct)).Count); break;
			case "ToDictionaryAsync.Value": Assert.Equal(100, (await view.ToDictionaryAsync(static r => r.Id, static r => r.Id, cancellationToken: Ct)).Count); break;
			default: throw new ArgumentException(terminal, nameof(terminal));
		}
	}

	[Theory, MemberData(nameof(Terminals))]
	public static async Task ACollector_WithNoPoolOffered_ClearsTheValueRows(string terminal)
	{
		CountingPool<CopyOutRow> pool = NewPool();

		await Run(terminal, Rows(pool, clear: null));

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Returns > 0);
		Assert.Equal(0, pool.DirtyReturns);
	}

	[Theory, MemberData(nameof(Terminals))]
	public static async Task ACollector_WithUsePoolTrue_ClearsTheValueRows(string terminal)
	{
		CountingPool<CopyOutRow> pool = NewPool();

		await Run(terminal, Rows(pool, clear: true));

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Returns > 0);
		Assert.Equal(0, pool.DirtyReturns);
	}

	[Theory, MemberData(nameof(Terminals))]
	public static async Task ACollector_WithUsePoolFalse_LeavesTheValueRows(string terminal)
	{
		CountingPool<CopyOutRow> pool = NewPool();

		await Run(terminal, Rows(pool, clear: false));

		await Until(() => pool.Outstanding == 0, "the arrays back");
		Assert.True(pool.Returns > 0);
		Assert.True(pool.DirtyReturns > 0);
	}
}
