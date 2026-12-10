using System.Reflection;

namespace Open.Database.Extensions.Unions.Tests;

// What an operator does with the task it is given, for every public overload:
// an operator on the task of a DbResult or a DbTry turns a faulted task into the failure case and lets a cancellation through;
// any other operator on a task (a collapse, or one on a DbOption) lets the task's exception through as it is.
// Every task here is from a source that can be read once.
[ExcludeFromCodeCoverage]
public static class SettledInputTests
{
	// An operator on the task of a result that can be a failure, which gives a result or recovers to a value: every one but the other collapses.
	static bool Settles(MethodInfo method)
		=> OperatorCalls.TakesATask(method)
			&& !OperatorCalls.Is(OperatorCalls.GivenType(method), typeof(DbOption<>))
			&& OperatorCalls.ResultType(method) is var result
			&& (method.Name == "Catch"
				|| OperatorCalls.Is(result, typeof(DbResult<>))
				|| OperatorCalls.Is(result, typeof(DbTry<>))
				|| OperatorCalls.Is(result, typeof(DbOption<>)));

	static TheoryData<string> Names(Func<MethodInfo, bool> which)
		=> new(OperatorCalls.All.Where(p => which(p.Value)).Select(static p => p.Key).Order());

	public static TheoryData<string> OnATask => Names(OperatorCalls.TakesATask);

	public static TheoryData<string> Settled => Names(Settles);

	public static TheoryData<string> LetThrough => Names(static m => OperatorCalls.TakesATask(m) && !Settles(m));

	[Fact]
	public static void TheRulesBelow_CoverTheOperators()
	{
		// So a change to how the overloads are found cannot leave the theories with nothing to test.
		Assert.True(OperatorCalls.All.Count > 100, $"{OperatorCalls.All.Count} operators.");
		Assert.True(Settled.Count > 50, $"{Settled.Count} settling operators.");
		Assert.True(LetThrough.Count > 30, $"{LetThrough.Count} operators that let the exception through.");
	}

	// The input that completed before the call is the control: it takes the path with no state machine, where there is one.
	[Theory]
	[MemberData(nameof(OnATask))]
	public static async Task ASuspendedInput_GivesWhatACompletedOneDoes(string name)
	{
		MethodInfo method = OperatorCalls.All[name];

		foreach (Given given in OperatorCalls.Inputs(method))
		{
			foreach (Step step in OperatorCalls.Steps(method))
			{
				Outcome completed = await OperatorCalls.Run(method, given, Input.Completed, step);
				Outcome suspended = await OperatorCalls.Run(method, given, Input.Suspended, step);

				Assert.True(
					completed.Observed == suspended.Observed,
					$"{given}, {step}: completed input gave <{completed.Observed}>, suspended gave <{suspended.Observed}>.");
				Assert.False(suspended.ThrewAtCall, $"{given}, {step}: threw at the call.");
				Assert.False(suspended.DoneAtCall, $"{given}, {step}: completed before its input.");
				Assert.True(completed.InputReads == 1, $"{given}, {step}: a completed input was read {completed.InputReads} times.");
				Assert.True(suspended.InputReads == 1, $"{given}, {step}: a suspended input was read {suspended.InputReads} times.");
			}
		}
	}

	[Theory]
	[MemberData(nameof(Settled))]
	public static async Task AFaultedInput_IsTreatedAsTheFailureOfItsException(string name)
	{
		MethodInfo method = OperatorCalls.All[name];

		foreach ((Given faulted, Given failure) in new[] { (Given.Faults, Given.Failure), (Given.TimesOut, Given.FailureTimeout) })
		{
			foreach (Input form in OperatorCalls.Forms(method))
			{
				Outcome expected = await OperatorCalls.Run(method, failure, Input.Completed, Step.Completes);
				Outcome actual = await OperatorCalls.Run(method, faulted, form, Step.Completes);

				Assert.True(
					expected.Observed == actual.Observed,
					$"{faulted}, {form}: a failure gave <{expected.Observed}>, the faulted task gave <{actual.Observed}>.");
				Assert.False(actual.ThrewAtCall);
			}
		}
	}

	[Theory]
	[MemberData(nameof(Settled))]
	public static async Task ACanceledInput_CancelsWithTheSameException_AndRunsNoFunction(string name)
	{
		MethodInfo method = OperatorCalls.All[name];

		foreach (Input form in OperatorCalls.Forms(method))
		{
			Outcome actual = await OperatorCalls.Run(method, Given.Cancels, form, Step.Completes);

			Assert.Equal("canceled", actual.Status);
			Assert.Same(actual.Script.InputCancellation, actual.Error);
			Assert.True(((OperationCanceledException)actual.Error!).CancellationToken.IsCancellationRequested);
			Assert.Equal("", actual.Calls);
		}
	}

	[Theory]
	[MemberData(nameof(LetThrough))]
	public static async Task OtherOperators_LetTheExceptionOfTheInputThrough_AndRunNoFunction(string name)
	{
		MethodInfo method = OperatorCalls.All[name];

		foreach (Input form in OperatorCalls.Forms(method))
		{
			foreach (Given given in new[] { Given.Faults, Given.Cancels, Given.TimesOut })
			{
				Outcome actual = await OperatorCalls.Run(method, given, form, Step.Completes);

				Exception expected = given switch
				{
					Given.Faults => actual.Script.InputError,
					Given.Cancels => actual.Script.InputCancellation,
					_ => actual.Script.InputTimeout,
				};
				Assert.Same(expected, actual.Error);
				Assert.Equal("", actual.Calls);
				Assert.False(actual.ThrewAtCall);
			}
		}
	}

	// ---- an input that is itself a pooled task of the library: the task of a suspended terminal ----

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	[Fact]
	public static async Task AChainOnASuspendedTerminal_WhoseTokenIsCanceled_Cancels()
	{
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		int calls = 0;
		ValueTask<DbTry<int>> chain = Synthetic
			.Rows(3, suspends: true, refillMicroseconds: 1, gate: new TaskCompletionSource().Task)
			.Try()
			.ToListAsync(source.Token)
			.Then(rows => ++calls)
			.OnSuccess(_ => calls++);
		Assert.False(chain.IsCompleted);

		await source.CancelAsync();
		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await chain);

		Assert.Equal(source.Token, ex.CancellationToken);
		Assert.Equal(0, calls);
	}

	[Fact]
	public static async Task AChainOnASuspendedTerminal_ThatFindsNoRow_IsNone()
	{
		var gate = new TaskCompletionSource();
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new() { Gate = gate.Task, Scalar = null });
		int calls = 0;
		ValueTask<DbResult<int>> chain = DbQuery
			.Text("select 1")
			.Scalar<int>()
			.Using(factory)
			.Try()
			.ExecuteScalarAsync(Ct)
			.Then(x => x + calls++)
			.OnNone(() => calls += 100);
		Assert.False(chain.IsCompleted);

		gate.SetResult();
		DbResult<int> result = await chain;

		Assert.True(result.IsNone);
		Assert.Equal(100, calls);
	}
}
