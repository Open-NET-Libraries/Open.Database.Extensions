namespace Open.Database.Extensions.Tests;

#nullable enable

// The (name, type) pairs a definition remembers for typed calls: told apart by every fact, capped, and safe to add from many threads.
[Collection("Heap measurements")]
public static class ParamTypePairTests
{
	static readonly string[] Names = [.. Enumerable.Range(0, 40).Select(i => "p" + i)];

	[Fact]
	public static void TheSameNameAndTypeWithAnotherSize_IsAnotherPair()
	{
		DbQuery definition = DbQuery.Text("SELECT 1");

		TypedName small = definition.PairFor("p", ParamSpec.Of(DbType.AnsiString, 8));
		TypedName large = definition.PairFor("p", ParamSpec.Of(DbType.AnsiString, 32));

		Assert.NotSame(small, large);
		Assert.Same(small, definition.PairFor("p", ParamSpec.Of(DbType.AnsiString, 8)));
		Assert.Equal(32, definition.PairFor("p", ParamSpec.Of(DbType.AnsiString, 32)).Spec.Size);
		Assert.Equal(2, definition.Pairs.Length);
	}

	[Fact]
	public static void ManyThreadsAdding_NeverPassTheCapAndNeverKeepAPairTwice()
	{
		const int Rounds = 2_000;
		const int Threads = 8;
		ParamSpec spec = ParamSpec.Of(DbType.AnsiString, 32);
		using Barrier barrier = new(Threads);
		DbQuery[] definitions = [.. Enumerable.Range(0, Rounds).Select(_ => DbQuery.Text("SELECT 1"))];
		int wrong = 0;

		Thread[] threads =
		[
			.. Enumerable.Range(0, Threads).Select(worker => new Thread(() =>
			{
				for (int round = 0; round < Rounds; round++)
				{
					barrier.SignalAndWait();
					DbQuery definition = definitions[round];
					for (int i = 0; i < Names.Length; i++)
					{
						string name = Names[(i + (worker * 3)) % Names.Length];
						TypedName pair = definition.PairFor(name, spec);
						if (!pair.Is(name, spec)) Interlocked.Increment(ref wrong);
					}
				}
			})),
		];
		foreach (Thread thread in threads) thread.Start();
		foreach (Thread thread in threads) thread.Join();

		Assert.Equal(0, wrong);
		foreach (DbQuery definition in definitions)
		{
			Assert.Equal(DbQuery.MaxPairs, definition.Pairs.Length);
			Assert.Equal(DbQuery.MaxPairs, definition.Pairs.ToArray().Select(pair => pair.Text).Distinct(StringComparer.Ordinal).Count());
		}
	}

#if !DEBUG
	[Fact]
	public static void DefinitionsMadePerCall_LeaveNothingBehind()
	{
		ParamSpec spec = ParamSpec.Of(DbType.AnsiString, 32);
		Use(spec, 500);
		long before = Held();
		Use(spec, 10_000);
		long grown = Held() - before;

		Assert.True(grown < 100_000, $"The heap grew by {grown} bytes.");

		static void Use(ParamSpec spec, int count)
		{
			for (int i = 0; i < count; i++)
			{
				DbQuery definition = DbQuery.Text("SELECT 1");
				for (int p = 0; p < 3; p++) _ = definition.PairFor(Names[p], spec);
			}
		}
	}

	static long Held()
	{
		GC.Collect();
		GC.WaitForPendingFinalizers();
		return GC.GetTotalMemory(true);
	}
#endif
}
