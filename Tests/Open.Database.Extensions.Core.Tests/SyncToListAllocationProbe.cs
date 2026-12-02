namespace Open.Database.Extensions.Tests;

#nullable enable

// Bytes per call of the synchronous ToList of a mapped view, over an in-memory reader of one int column,
// against a List that grows (the old shape, written by hand over the same reader).
// The reader's typed getter allocates nothing (see Int32ColumnReader): a DataTableReader boxes each value
// until the JIT has optimized the read, which made this a race with the JIT's tier-up.
// A count of bytes, not a time; the thread-local counter sees everything because nothing suspends.
// Run it by itself, in Release, with the test executable and -explicit only.
[ExcludeFromCodeCoverage]
[Collection("Heap measurements")]
public sealed class SyncToListAllocationProbe(ITestOutputHelper output)
{
	const int Rounds = 15;

	// The smallest of several runs, after a warm-up.
	static long Measure(Action call)
	{
		for (int i = 0; i < 20; i++) call();

		long best = long.MaxValue;
		for (int i = 0; i < Rounds; i++)
		{
			GC.Collect();
			GC.WaitForPendingFinalizers();
			long before = GC.GetAllocatedBytesForCurrentThread();
			call();
			best = Math.Min(best, GC.GetAllocatedBytesForCurrentThread() - before);
		}

		return best;
	}

#if !DEBUG
	// The rows go into pooled chunks and are copied once, so a call allocates the list and not the growth of one.
	[Theory]
	[InlineData(1000)]
	[InlineData(100_000)]
	public void ToList_AllocatesLessThanAListThatGrows(int rows)
	{
		Int32Column column = Int32Column.Of(rows);

		long chain = Measure(() => GC.KeepAlive(new Int32ColumnReader(column).Map<int>().ToList()));
		long grows = Measure(() =>
		{
			using var r = new Int32ColumnReader(column);
			var l = new List<int>();
			while (r.Read()) l.Add(r.GetInt32(0));
			GC.KeepAlive(l);
		});

		Assert.True(chain < grows, $"{rows} rows: chain {chain} B, list that grows {grows} B.");
	}
#endif

	[Fact(Explicit = true)]
	public void Probe_BytesPerCall()
	{
		output.WriteLine("rows | view.ToList() | List that grows (by hand) | view.ToArray()  (bytes per call)");
		foreach (int rows in new[] { 0, 1, 1000, 100_000 })
		{
			Int32Column column = Int32Column.Of(rows);

			long list = Measure(() => GC.KeepAlive(new Int32ColumnReader(column).Map<int>().ToList()));
			long grows = Measure(() =>
			{
				using var r = new Int32ColumnReader(column);
				var l = new List<int>();
				while (r.Read()) l.Add(r.GetInt32(0));
				GC.KeepAlive(l);
			});
			long array = Measure(() => GC.KeepAlive(new Int32ColumnReader(column).Map<int>().ToArray()));

			output.WriteLine($"{rows,7} | {list,12} | {grows,12} | {array,12}");
		}
	}
}
