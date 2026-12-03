using System.Runtime.CompilerServices;
using static Open.Database.Extensions.Tests.ChannelFixtures;

namespace Open.Database.Extensions.Tests;

// A failed read reaches the channel; the read's task, which nobody holds,
// must not report the same failure as unobserved when it is collected.
// The collection runs alone: no other test raises an unobserved task
// into the handler while it listens.
[Collection("Heap measurements")]
[ExcludeFromCodeCoverage]
public static class ToChannelUnobservedTests
{
	const string Failure = "failed while reading";
	const string Sentinel = "sentinel of the unobserved-task test";

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	[Fact]
	public static async Task ARowFailure_WhenNobodyAsksForTheCount_IsNotReportedUnobserved()
	{
		List<Exception> unobserved = [];
		List<Exception> sentinels = [];
		void OnUnobserved(object? s, UnobservedTaskExceptionEventArgs e)
		{
			string text = e.Exception.ToString();
			List<Exception>? list = text.Contains(
				Sentinel, StringComparison.Ordinal)
				? sentinels
				: text.Contains(Failure, StringComparison.Ordinal)
					? unobserved
					: null;
			if (list is null)
			{
				return;
			}

			lock (list)
			{
				list.Add(e.Exception);
			}
		}

		TaskScheduler.UnobservedTaskException += OnUnobserved;
		try
		{
			// The three forms that drop the count; the last one hands the
			// task out so that its collection can be checked.
			DbTally[] tallies = [Tally(20, 9), Tally(20, 9), Tally(20, 9)];
			WeakReference countTask = Start(
				tallies, out ChannelReader<ChannelRow>[] readers);
			DropFaultedTask();

			foreach (ChannelReader<ChannelRow> reader in readers)
			{
				(List<int> _, Exception? error) = await ChannelWait.Collect(reader);
				Assert.NotNull(error);
			}

			foreach (DbTally tally in tallies)
			{
				await ChannelWait.Until(
					() => tally.Connections[0].ClosedAfterOpen,
					"the connection to close");
			}

			await Task.Delay(100, Ct);
			for (int i = 0; i < 3; ++i)
			{
				GC.Collect();
				GC.WaitForPendingFinalizers();
			}

			// The test can fail only if it could have seen the report:
			// a faulted task nobody observes does raise it here, and the
			// task of the read has been collected.
			lock (sentinels)
			{
				Assert.NotEmpty(sentinels);
			}

			Assert.False(countTask.IsAlive, "the read's task is still alive");
			lock (unobserved)
			{
				Assert.Empty(unobserved);
			}
		}
		finally
		{
			TaskScheduler.UnobservedTaskException -= OnUnobserved;
		}
	}

	// Not inlined, so that no local of the test keeps a task alive.
	[MethodImpl(MethodImplOptions.NoInlining)]
	static WeakReference Start(
		DbTally[] tallies,
		out ChannelReader<ChannelRow>[] readers)
	{
		ChannelReader<ChannelRow> third = Read(tallies[2])
			.ToChannel(out Task<long> count, Ct)
			.Reader;
		readers =
		[
			Read(tallies[0]).ToChannelReader(Ct),
			Read(tallies[1]).ToChannel(Ct).Reader,
			third,
		];
		return new(count);
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	static void DropFaultedTask()
		=> _ = Task.FromException(new InvalidOperationException(Sentinel));
}