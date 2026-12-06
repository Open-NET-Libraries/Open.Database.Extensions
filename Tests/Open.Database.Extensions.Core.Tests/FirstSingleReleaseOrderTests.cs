namespace Open.Database.Extensions.Tests;

#nullable enable

// FirstAsync and SingleAsync throw when there is no row. Whatever they used (the reader, the command, the connection or its return to the pool) is
// released before the task they return ends, in this order, whether the read completed at once or suspended, and whether the task ends with a row,
// with the no-row exception, or with a failure. The tracking fake (TestHelpers/LeakTracking.cs) records each release; the test adds one entry when
// the call's task has ended, so a release that moved behind the throw would show.
[ExcludeFromCodeCoverage]
public static class FirstSingleReleaseOrderTests
{
	sealed class Row
	{
		public int Id { get; set; }
		public string? Name { get; set; }
	}

	[SuppressMessage("Roslynator", AnalyzerIds.RCS1194, Justification = "Test Only")]
	sealed class ExecuteFailed : Exception;

	public enum Ending
	{
		Row,
		NoRows,
		ReadFails,
		ExecuteFails,
		CancelledBefore,
	}

	const string Ended = "task ended";

	public static TheoryData<bool, LeakSource, Ending, bool> Cases { get; } = BuildCases();

	static TheoryData<bool, LeakSource, Ending, bool> BuildCases()
	{
		var data = new TheoryData<bool, LeakSource, Ending, bool>();
		foreach (bool first in new[] { true, false })
		{
			foreach (LeakSource source in new[] { LeakSource.Factory, LeakSource.Pool })
			{
				foreach (Ending ending in Enum.GetValues<Ending>())
				{
					data.Add(first, source, ending, false);

					// A suspended read needs a read: not an execute that fails or a token that is cancelled first.
					if (ending is Ending.Row or Ending.NoRows or Ending.ReadFails)
						data.Add(first, source, ending, true);
				}
			}
		}

		return data;
	}

	static DbScript ScriptFor(Ending ending, bool suspended)
	{
		int delay = suspended ? 25 : 0;
		return ending switch
		{
			Ending.NoRows => new() { Rows = [], AsyncReadDelayMs = delay },
			Ending.ReadFails => new() { FailOnRead = 1, AsyncReadDelayMs = delay },
			Ending.ExecuteFails => new() { ExecuteFailure = new ExecuteFailed() },
			_ => new() { AsyncReadDelayMs = delay },
		};
	}

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task Released_BeforeTheTaskEnds_InTheSameOrder(bool first, LeakSource source, Ending ending, bool suspended)
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
		var tally = new DbTally(ScriptFor(ending, suspended));
		TrackedPool pool = tally.Pool;
		MappedQuery<Row> query = tally.Command(source, pool).Map<Row>();
		if (suspended) query = query.AsyncReads();

		if (ending == Ending.CancelledBefore) await cts.CancelAsync();

		ValueTask<Row> task = first ? query.FirstAsync(cts.Token) : query.SingleAsync(cts.Token);
		if (suspended) Assert.False(task.IsCompleted, "The read was meant to suspend.");

		Exception? thrown = null;
		try
		{
			_ = await task;
		}
		catch (Exception ex)
		{
			thrown = ex;
		}

		tally.Released.Add(Ended);

		switch (ending)
		{
			case Ending.Row:
				Assert.Null(thrown);
				break;
			case Ending.NoRows:
				Assert.IsType<InvalidOperationException>(thrown);
				break;
			case Ending.ReadFails:
				Assert.IsType<InvalidOperationException>(thrown);
				break;
			case Ending.ExecuteFails:
				Assert.IsType<ExecuteFailed>(thrown);
				break;
			default:
				Assert.IsType<OperationCanceledException>(thrown, exactMatch: false);
				break;
		}

		string connection = source == LeakSource.Pool ? "pool" : "connection";
		string[] expected = ending switch
		{
			Ending.CancelledBefore => [Ended],
			Ending.ExecuteFails => ["command", connection, Ended],
			_ => ["reader", "command", connection, Ended],
		};

		Assert.Equal(expected, tally.Released);
		LeakAssert.CommandsAndReadersDisposed(tally);
		LeakAssert.ConnectionsReleased(tally, source, pool, ending == Ending.CancelledBefore ? 0 : 1);
	}
}
