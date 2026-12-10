using System.Reflection;

namespace Open.Database.Extensions.Unions.Tests;

// An input that is not backed by a Task runs what awaits it on the thread that completes it, so a step can run
// under that thread's SynchronizationContext or TaskScheduler. What the chain gives must not depend on that.
// Which thread a step runs on is not part of the contract, and nothing here asserts it.
[ExcludeFromCodeCoverage]
public static class InputCompletionContextTests
{
	public static TheoryData<string> OnATask
		=> new(OperatorCalls.All.Where(static p => OperatorCalls.TakesATask(p.Value)).Select(static p => p.Key).Order());

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	[Theory]
	[MemberData(nameof(OnATask))]
	public static Task AnInputCompletedUnderACustomContext_GivesWhatACompletedOneDoes(string name)
		=> GivesWhatACompletedInputDoes(OperatorCalls.All[name], UnderACustomContext);

	[Theory]
	[MemberData(nameof(OnATask))]
	public static Task AnInputCompletedOnACustomScheduler_GivesWhatACompletedOneDoes(string name)
		=> GivesWhatACompletedInputDoes(OperatorCalls.All[name], OnACustomScheduler);

	static async Task GivesWhatACompletedInputDoes(MethodInfo method, Func<Action, Task> completeOn)
	{
		foreach (Given given in OperatorCalls.Inputs(method))
		{
			foreach (Step step in OperatorCalls.Steps(method))
			{
				Outcome completed = await OperatorCalls.Run(method, given, Input.Completed, step);
				Outcome suspended = await OperatorCalls.Run(method, given, Input.Suspended, step, completeOn);

				Assert.True(
					completed.Observed == suspended.Observed,
					$"{given}, {step}: completed input gave <{completed.Observed}>, suspended gave <{suspended.Observed}>.");
			}
		}
	}

	// On a thread of its own, so the context is set for nothing else.
	static Task UnderACustomContext(Action complete)
	{
		var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		var thread = new Thread(() =>
		{
			SynchronizationContext.SetSynchronizationContext(new CustomContext());
			complete();
			done.SetResult();
		})
		{ IsBackground = true };
		thread.Start();
		return done.Task;
	}

	static Task OnACustomScheduler(Action complete)
		=> Task.Factory.StartNew(
			complete,
			Ct,
			TaskCreationOptions.None,
			new ConcurrentExclusiveSchedulerPair().ExclusiveScheduler);

	// A derived type: .NET treats a plain SynchronizationContext as no context at all.
	sealed class CustomContext : SynchronizationContext;
}
