namespace Open.Database.Extensions.Tests;

#nullable enable

// Bytes per call of the synchronous ToList of a mapped view, over an in-memory DataTable,
// against a List that grows (the old shape, written by hand over a DataTableReader).
// A count of bytes, not a time; the thread-local counter sees everything because nothing suspends.
// Run it by itself, in Release, with the test executable and -explicit only.
[ExcludeFromCodeCoverage]
[Collection("Heap measurements")]
public sealed class SyncToListAllocationProbe(ITestOutputHelper output)
{
	const int Rounds = 15;

	static DataTable Table(int rows)
	{
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		for (int i = 0; i < rows; i++) table.Rows.Add(i);
		return table;
	}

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
		DataTable table = Table(rows);

		long chain = Measure(() => GC.KeepAlive(table.Map<int>().ToList()));
		long grows = Measure(() =>
		{
			using DataTableReader r = table.CreateDataReader();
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
			DataTable table = Table(rows);

			long list = Measure(() => GC.KeepAlive(table.Map<int>().ToList()));
			long grows = Measure(() =>
			{
				using DataTableReader r = table.CreateDataReader();
				var l = new List<int>();
				while (r.Read()) l.Add(r.GetInt32(0));
				GC.KeepAlive(l);
			});
			long array = Measure(() => GC.KeepAlive(table.Map<int>().ToArray()));

			output.WriteLine($"{rows,7} | {list,12} | {grows,12} | {array,12}");
		}
	}
}
