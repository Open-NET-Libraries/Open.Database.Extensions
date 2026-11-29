using Open.Database.Extensions.Synchronous;

namespace Open.Database.Extensions.Tests;

#nullable enable

internal sealed record CancelRow(int Id, string Name);

/// <summary>What the <c>CancelOnEarlyStop()</c> tests share: the tracked database and one way to run each terminal.</summary>
[ExcludeFromCodeCoverage]
internal static class CancelRig
{
	/// <summary>A bound on a wait that ends by an event, never the thing waited for.</summary>
	public static readonly TimeSpan Long = TimeSpan.FromSeconds(30);

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	public static object?[][] Rows(int count)
		=> [.. Enumerable.Range(1, count).Select(i => new object?[] { i, "n" + i })];

	public static DbTally Tally(int rows, Exception? cancelFailure = null)
		=> new(new DbScript { Rows = Rows(rows), CancelFailure = cancelFailure });

	// For a producer that reads ahead without a bound: from the 100th row a ReadAsync ends only when its token is canceled,
	// as a provider's does, so the producer cannot reach the end before its consumer stops.
	public static DbTally Held(int rows = 3000)
		=> new(new DbScript
		{
			Rows = Rows(rows),
			AsyncReadDelayMs = int.MaxValue,
			AsyncReadFrom = 100,
		});

	public static MappedQuery<CancelRow> Query(DbTally tally)
		=> tally.Factory.Command("select").Map<CancelRow>();

	/// <summary>Every terminal; <see cref="RunAsync"/> names what each one does.</summary>
	public static readonly string[] Terminals =
	[
		"ToList", "ToArray", "ToImmutableArray", "ToHashSet", "ToDictionary", "ToDictionaryValues",
		"ToListAsync", "ToArrayAsync", "ToImmutableArrayAsync", "ToHashSetAsync", "ToDictionaryAsync", "ToDictionaryValuesAsync",
		"First", "FirstOrDefault", "Single", "SingleOrDefault",
		"FirstAsync", "FirstOrDefaultAsync", "SingleAsync", "SingleOrDefaultAsync",
		"AnyAsync", "CountAsync", "Take.CountAsync",
		"Take.ToList", "Take.ToListAsync", "Take0.ToList", "Take0.ToListAsync", "Skip.First",
		"Stream.Break", "StreamBuffered0.Break", "StreamBuffered8.Break", "Stream.Throws",
		"ToPooledBuffer.Take", "ToPooledBufferStream.Take", "ToPooledStream.Take",
	];

	/// <summary>
	/// Runs one terminal and checks its answer on three or more rows.
	/// <c>Single</c> and <c>*.Throws</c> end in the exception, which is expected here.
	/// </summary>
	public static async Task RunAsync(MappedQuery<CancelRow> query, string terminal)
	{
		switch (terminal)
		{
			case "ToList": Assert.NotEmpty(query.ToList()); break;
			case "ToArray": Assert.NotEmpty(query.ToArray()); break;
			case "ToImmutableArray": Assert.NotEmpty(query.ToImmutableArray()); break;
			case "ToHashSet": Assert.NotEmpty(query.ToHashSet()); break;
			case "ToDictionary": Assert.NotEmpty(query.ToDictionary(r => r.Id)); break;
			case "ToDictionaryValues": Assert.NotEmpty(query.ToDictionary(r => r.Id, r => r.Name)); break;
			case "ToListAsync": Assert.NotEmpty(await query.ToListAsync(Ct)); break;
			case "ToArrayAsync": Assert.NotEmpty(await query.ToArrayAsync(Ct)); break;
			case "ToImmutableArrayAsync": Assert.NotEmpty(await query.ToImmutableArrayAsync(Ct)); break;
			case "ToHashSetAsync": Assert.NotEmpty(await query.ToHashSetAsync(null, Ct)); break;
			case "ToDictionaryAsync": Assert.NotEmpty(await query.ToDictionaryAsync(r => r.Id, null, Ct)); break;
			case "ToDictionaryValuesAsync": Assert.NotEmpty(await query.ToDictionaryAsync(r => r.Id, r => r.Name, null, Ct)); break;
			case "First": Assert.Equal(1, query.First().Id); break;
			case "FirstOrDefault": Assert.Equal(1, query.FirstOrDefault()!.Id); break;
			case "Single": Assert.Throws<InvalidOperationException>(() => query.Single()); break;
			case "SingleOrDefault": Assert.Throws<InvalidOperationException>(() => query.SingleOrDefault()); break;
			case "FirstAsync": Assert.Equal(1, (await query.FirstAsync(Ct)).Id); break;
			case "FirstOrDefaultAsync": Assert.Equal(1, (await query.FirstOrDefaultAsync(Ct))!.Id); break;
			case "SingleAsync": await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.SingleAsync(Ct)); break;
			case "SingleOrDefaultAsync": await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.SingleOrDefaultAsync(Ct)); break;
			case "AnyAsync": Assert.True(await query.AnyAsync(Ct)); break;
			case "CountAsync": Assert.True(await query.CountAsync(Ct) > 2); break;
			case "Take.CountAsync": Assert.Equal(2, await query.Take(2).CountAsync(Ct)); break;
			case "Take.ToList": Assert.Equal(2, query.Take(2).ToList().Count); break;
			case "Take.ToListAsync": Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count); break;
			case "Take0.ToList": Assert.Empty(query.Take(0).ToList()); break;
			case "Take0.ToListAsync": Assert.Empty(await query.Take(0).ToListAsync(Ct)); break;
			case "Skip.First": Assert.Equal(2, query.Skip(1).First().Id); break;
			case "Stream.Break": await BreakAsync(query.Stream(Long, Ct)); break;
			case "StreamBuffered0.Break": await BreakAsync(query.StreamBuffered(Long, 0, Ct)); break;
			case "StreamBuffered8.Break": await BreakAsync(query.StreamBuffered(Long, 8, Ct)); break;
			case "Stream.Throws":
				await Assert.ThrowsAsync<ArgumentException>(async () =>
				{
					await foreach (CancelRow _ in query.Stream(Long, Ct))
						throw new ArgumentException("consumer");
				});
				break;
			case "ToPooledBuffer.Take":
				await using (PooledBuffer<CancelRow> buffer = query.Take(2).ToPooledBuffer(Ct))
					Assert.Equal(2, (await buffer.Items).Count);
				break;
			case "ToPooledBufferStream.Take":
				await foreach (ReadOnlyMemory<CancelRow> chunk in query.Take(2).ToPooledBufferStream(Ct))
					Assert.Equal(2, chunk.Length);
				break;
			case "ToPooledStream.Take":
				await foreach (CancelRow _ in query.Take(2).ToPooledStream(Ct)) { }
				break;
			default: throw new ArgumentOutOfRangeException(nameof(terminal), terminal, "Unknown terminal.");
		}
	}

	public static async Task BreakAsync(IAsyncEnumerable<CancelRow> rows)
	{
		await foreach (CancelRow _ in rows)
			break;
	}

	/// <summary>One command, canceled once while its reader was open, with no later result set read and the reader disposed once.</summary>
	public static void AssertCanceled(DbTally tally)
	{
		TrackedCommand command = Assert.Single(tally.Commands);
		Assert.Equal(1, command.Cancels);

		// Before the reader was closed: that is what lets the provider discard the rest.
		Assert.True(command.CanceledWithReaderOpen);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(0, reader.NextResults);
		Assert.Equal(1, reader.Disposes);
	}
}
