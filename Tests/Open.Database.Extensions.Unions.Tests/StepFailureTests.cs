using System.Reflection;

namespace Open.Database.Extensions.Unions.Tests;

// What an operator does with what its function throws, and with a cancellation in the middle of a chain, for every public overload that takes a function:
// an operator that gives a DbResult or a DbTry keeps the exception as the failure case; one that gives a DbOption or a plain value lets it through;
// a cancellation always passes through.
[ExcludeFromCodeCoverage]
public static class StepFailureTests
{
	public static TheoryData<string> WithAFunction
		=> new(OperatorCalls.All.Where(static p => OperatorCalls.HasAFunction(p.Value)).Select(static p => p.Key).Order());

	[Theory]
	[MemberData(nameof(WithAFunction))]
	public static async Task WhatAStepThrows(string name)
	{
		MethodInfo method = OperatorCalls.All[name];
		Type result = OperatorCalls.ResultType(method);
		bool keeps = OperatorCalls.Is(result, typeof(DbResult<>)) || OperatorCalls.Is(result, typeof(DbTry<>));
		int ran = 0;

		foreach (Given given in new[] { Given.Value, Given.OtherValue, Given.None, Given.Failure })
		{
			if (!OperatorCalls.Inputs(method).Contains(given))
			{
				continue;
			}

			foreach (Input form in OperatorCalls.Forms(method))
			{
				foreach (Step step in OperatorCalls.Steps(method))
				{
					if (step is Step.Completes or Step.Suspends)
					{
						continue;
					}

					Outcome actual = await OperatorCalls.Run(method, given, form, step);
					if (actual.Calls.Length == 0)
					{
						continue;
					}

					ran++;
					string at = $"{given}, {form}, {step}: <{actual.Observed}>";
					Exception thrown = actual.Script.StepException;
					bool cancellation = step is Step.Cancels or Step.CancelsLater;

					if (cancellation || !keeps)
					{
						Assert.True(ReferenceEquals(thrown, actual.Error), at);
					}
					else
					{
						Assert.True(actual.Status == "ok", at);
						Assert.Contains($"({actual.Script.Describe(thrown)})", actual.Result);
					}

					if (cancellation && form == Input.Suspended)
					{
						Assert.True(actual.Status == "canceled", at);
					}
				}
			}
		}

		Assert.True(ran > 0, "No input made the operator run its function.");
	}
}
