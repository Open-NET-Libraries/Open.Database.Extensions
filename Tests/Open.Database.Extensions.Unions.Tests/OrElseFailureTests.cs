namespace Open.Database.Extensions.Unions.Tests;

// OrElse(ex => ..): a failure takes the result of another step, on a result and on the task of one (completed and suspended).
[ExcludeFromCodeCoverage]
public static class OrElseFailureTests
{
	static readonly InvalidOperationException Boom = new("x");

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	static Task<DbResult<int>> OrElse(Mode mode, DbResult<int> input, Func<Exception, DbResult<int>> next)
		=> Modes.Run(mode, input, r => r.OrElse(next), t => t.OrElse(next));

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AFailure_TakesWhatTheStepReturns_TheStepGetsTheException(Mode mode)
	{
		Exception? seen = null;
		NotSupportedException other = new("other");

		DbResult<int> value = await OrElse(mode, new DbResult<int>(Boom), ex =>
		{
			seen = ex;
			return 9;
		});
		DbResult<int> none = await OrElse(mode, new DbResult<int>(Boom), _ => new None());
		DbResult<int> same = await OrElse(mode, new DbResult<int>(Boom), ex => ex);
		DbResult<int> replaced = await OrElse(mode, new DbResult<int>(Boom), _ => other);

		Assert.Same(Boom, seen);
		Assert.Equal(9, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Equal(new DbResult<int>(Boom), same);
		Assert.Same(other, replaced.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AValueAndNone_AreUntouched(Mode mode)
	{
		int calls = 0;

		DbResult<int> value = await OrElse(mode, new DbResult<int>(1), _ => { calls++; return 9; });
		DbResult<int> none = await OrElse(mode, new DbResult<int>(new None()), _ => { calls++; return 9; });

		Assert.Equal(1, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task ANeverAssignedResult_PassesThrough_WithoutRunningTheStep(Mode mode)
	{
		int calls = 0;

		DbResult<int> result = await OrElse(mode, default, _ => { calls++; return 9; });

		Assert.Equal(default, result);
		Assert.Equal(NeverAssigned, result.Error!.Message);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task WhatTheStepThrows_BecomesTheFailure(Mode mode)
	{
		NotSupportedException thrown = new("thrown");

		DbResult<int> result = await OrElse(mode, new DbResult<int>(Boom), _ => throw thrown);

		Assert.Same(thrown, result.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task ACancellationWithItsTokenCanceled_IsThrown(Mode mode)
	{
		using CancellationTokenSource source = new();
		await source.CancelAsync();
		OperationCanceledException canceled = new(source.Token);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await OrElse(mode, new DbResult<int>(Boom), _ => throw canceled));
	}

	[Fact]
	public static void AMissingStep_IsRefusedAtTheCall_OnBothReceivers()
	{
		DbResult<int> result = new(Boom);
		ValueTask<DbResult<int>> task = new(result);

		Assert.Equal("next", Assert.Throws<ArgumentNullException>(() => result.OrElse((Func<Exception, DbResult<int>>)null!)).ParamName);
#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
		Assert.Equal("next", Assert.Throws<ArgumentNullException>(() => task.OrElse((Func<Exception, DbResult<int>>)null!)).ParamName);
#pragma warning restore CA2012
	}

	// ---- which overload a call binds: the form for no row takes no argument, the form for a failure takes the exception ----

	[Theory]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(() => \"v\");")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(() => default);")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(() => throw new Exception());")]
	[InlineData("static DbResult<string> Other() => \"v\"; static DbResult<string> M(DbResult<string> r) => r.OrElse(Other);")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => \"v\");")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => ex);")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => new InvalidOperationException(\"m\", ex));")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => new None());")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => default);")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => throw ex);")]
	[InlineData("static DbResult<string> M(DbResult<string> r) => r.OrElse(ex => ex is TimeoutException ? new None() : ex);")]
	[InlineData("static DbResult<object> M(DbResult<object> r) => r.OrElse(ex => \"v\").OrElse(() => 5).Catch(ex => \"x\").Catch(ex => default!);")]
	[InlineData("static ValueTask<DbResult<string>> M(ValueTask<DbResult<string>> t) => t.OrElse(ex => ex).OrElse(() => \"v\");")]
	[InlineData("static ValueTask<DbResult<string>> M(ValueTask<DbResult<string>> t) => t.OrElse(() => new ValueTask<DbResult<string>>());")]
	public static void EveryShape_Compiles_WithNoAmbiguity(string method)
		=> Assert.Empty(ShapeCompileTests.Diagnose(method));

	// A ValueTask function for a failure is not offered.
	[Fact]
	public static void AnAsyncStepForAFailure_DoesNotCompile()
		=> Assert.NotEmpty(ShapeCompileTests.Diagnose(
			"static ValueTask<DbResult<string>> M(ValueTask<DbResult<string>> t) => t.OrElse(async ex => \"v\");"));
}
