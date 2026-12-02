namespace Open.Database.Extensions.Benchmarks;

// --verify-onerow: every variant of the one-row benchmarks gives the row of the hand-written read (the first row, Id 1),
// for each row kind, twice each. A check, not a benchmark: it does not use BenchmarkDotNet and measures nothing.
static class OneRowChecks
{
	public static int Verify()
	{
		int failures = 0;
		failures += Run<int, OneRowInt>(static () => new OneRowInt(), static r => r);
		failures += Run<OneRowClassRow, OneRowClass>(static () => new OneRowClass(), static r => (r.Id, r.Name));
		Console.WriteLine(failures == 0 ? "one-row variants: all equal" : $"one-row variants: {failures} mismatch(es)");
		return failures == 0 ? 0 : 1;
	}

	static int Run<T, TBenchmark>(Func<TBenchmark> create, Func<T, object> key)
		where TBenchmark : OneRowLookupBenchmarks<T>
	{
		int failures = 0;
		TBenchmark bench = create();
		bench.Setup();
		try
		{
			object expected = key((T)bench.Run(nameof(OneRowLookupBenchmarks<>.Sync_Hand_One))!);
			foreach (string variant in OneRowLookupBenchmarks<T>.Variants)
			{
				for (int attempt = 0; attempt < 2; attempt++)
				{
					object? result = bench.Run(variant);
					object actual = key((T)result!);
					if (!expected.Equals(actual))
					{
						Console.WriteLine($"{typeof(TBenchmark).Name} {variant}: {actual} against {expected}");
						failures++;
						break;
					}
				}
			}
		}
		finally
		{
			bench.Cleanup();
		}

		return failures;
	}
}
