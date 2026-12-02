using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Bytes per call of the reader's ToArrayAsync and ToImmutableArrayAsync (pooled chunks, one copy)
// against the same rows read into an ImmutableArray.Builder whose capacity is not known.
// A count of bytes, not a time. The reader is an in-memory DataTableReader, whose
// ReadAsync finishes at once and allocates nothing, so a thread-local counter sees everything.
// The read alone is measured too, so that what the rows themselves cost can be taken off.
// Run it by itself, in Release: dotnet test --filter-method "*Probe_BytesPerCall" with the Explicit run option.
[ExcludeFromCodeCoverage]
[Collection("Heap measurements")]
public sealed class ReaderCollectAllocationProbe(ITestOutputHelper output)
{
	const int Rounds = 15;

	static DataTable Table(int rows)
	{
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		for (int i = 0; i < rows; i++) table.Rows.Add(i);
		return table;
	}

	static ValueTask<int> Id(IDataRecord r) => new(r.GetInt32(0));

	// The smallest of several runs, each with a new reader made before the count starts.
	static async Task<long> Measure(DataTable table, Func<DbDataReader, Task> call)
	{
		for (int i = 0; i < 20; i++) await call(table.CreateDataReader());

		long best = long.MaxValue;
		for (int i = 0; i < Rounds; i++)
		{
			DbDataReader reader = table.CreateDataReader();
			GC.Collect();
			GC.WaitForPendingFinalizers();
			long before = GC.GetAllocatedBytesForCurrentThread();
			await call(reader);
			best = Math.Min(best, GC.GetAllocatedBytesForCurrentThread() - before);
		}

		return best;
	}

#if !DEBUG
	// The rows go into pooled chunks and are copied once, so a call allocates the result and not the growth of a builder.
	[Theory]
	[InlineData(1000)]
	[InlineData(100_000)]
	public async Task ToImmutableArrayAsync_AllocatesLessThanABuilderOfUnknownCapacity(int rows)
	{
		DataTable table = Table(rows);

		long chain = await Measure(table, async r
			=> GC.KeepAlive(await r.ToImmutableArrayAsync(Id, TestContext.Current.CancellationToken)));
		long builder = await Measure(table, async r =>
		{
			ImmutableArray<int>.Builder b = ImmutableArray.CreateBuilder<int>();
			while (await r.ReadAsync(TestContext.Current.CancellationToken)) b.Add(r.GetInt32(0));
			GC.KeepAlive(b.ToImmutable());
		});

		Assert.True(chain < builder, $"{rows} rows: chain {chain} B, builder {builder} B.");
	}
#endif

	[Fact(Explicit = true)]
	public async Task Probe_BytesPerCall()
	{
		output.WriteLine("rows | read alone | ToImmutableArrayAsync | builder + ToImmutable | ToArrayAsync | List + ToArray | (bytes; net of the read alone in the next line)");
		foreach (int rows in new[] { 0, 1, 1000, 100_000 })
		{
			DataTable table = Table(rows);

			long read = await Measure(table, async r =>
			{
				int sum = 0;
				while (await r.ReadAsync(TestContext.Current.CancellationToken)) sum += r.GetInt32(0);
				GC.KeepAlive(sum);
			});
			long chain = await Measure(table, async r
				=> GC.KeepAlive(await r.ToImmutableArrayAsync(Id, TestContext.Current.CancellationToken)));
			long builder = await Measure(table, async r =>
			{
				ImmutableArray<int>.Builder b = ImmutableArray.CreateBuilder<int>();
				while (await r.ReadAsync(TestContext.Current.CancellationToken)) b.Add(r.GetInt32(0));
				GC.KeepAlive(b.ToImmutable());
			});
			long array = await Measure(table, async r
				=> GC.KeepAlive(await r.ToArrayAsync(Id, TestContext.Current.CancellationToken)));
			long list = await Measure(table, async r =>
			{
				var l = new List<int>();
				while (await r.ReadAsync(TestContext.Current.CancellationToken)) l.Add(r.GetInt32(0));
				GC.KeepAlive(l.ToArray());
			});

			output.WriteLine($"{rows,7} | {read,9} | {chain,9} | {builder,9} | {array,9} | {list,9}");
			output.WriteLine($"{"net",7} | {"",9} | {chain - read,9} | {builder - read,9} | {array - read,9} | {list - read,9}");
		}
	}
}
