#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use.

namespace Open.Database.Extensions.Unions.Tests;

// Pinned at compile time: the call forms people write bind to the overload they mean, on a result and on the task of one.
// Each local is explicitly typed, so a call that bound to another overload would not compile.
[ExcludeFromCodeCoverage]
public static class BindingTests
{
	static int Twice(int x) => x * 2;

	static DbResult<int> TwiceResult(int x) => new(x * 2);

	static ValueTask<DbResult<int>> TwiceTask(int x) => new(new DbResult<int>(x * 2));

	static DbResult<int> SomeResult() => new(7);

	static ValueTask<DbResult<int>> SomeTask() => new(new DbResult<int>(7));

	sealed class Log
	{
		public List<string> Lines { get; } = [];
	}

	// ---- Then, on a result ----

	[Fact]
	public static void Then_OnAResult_BindsOnTheReturnTypeOfTheDelegate()
	{
		DbResult<int> r = new(3);

		DbResult<int> viaValue = r.Then(static x => x * 2);
		DbResult<string> viaValueOfAnotherType = r.Then(static x => $"n{x}");
		DbResult<string> viaResult = r.Then(static x => new DbResult<string>($"n{x}"));
		DbResult<int> viaResultLambda = r.Then(static x => new DbResult<int>(x + 1));
		DbResult<int> viaMethodGroupOfValue = r.Then(Twice);
		DbResult<int> viaMethodGroupOfResult = r.Then(TwiceResult);
		Func<int, int> mapVariable = static x => x + 10;
		Func<int, DbResult<int>> nextVariable = static x => new DbResult<int>(x + 20);
		DbResult<int> viaMapVariable = r.Then(mapVariable);
		DbResult<int> viaNextVariable = r.Then(nextVariable);

		Assert.Equal(6, viaValue.OrThrow());
		Assert.Equal("n3", viaValueOfAnotherType.OrThrow());
		Assert.Equal("n3", viaResult.OrThrow());
		Assert.Equal(4, viaResultLambda.OrThrow());
		Assert.Equal(6, viaMethodGroupOfValue.OrThrow());
		Assert.Equal(6, viaMethodGroupOfResult.OrThrow());
		Assert.Equal(13, viaMapVariable.OrThrow());
		Assert.Equal(23, viaNextVariable.OrThrow());
	}

	[Fact]
	public static void Then_OnAResult_AResultFromTheDelegate_IsNotNested()
	{
		DbResult<int> r = new(3);

		DbResult<int> none = r.Then(static x => new DbResult<int>(new None()));
		DbResult<int> failure = r.Then(static x => new DbResult<int>(new InvalidOperationException("x")));

		Assert.True(none.IsNone);
		Assert.True(failure.IsFailure);
	}

	// ---- Then, on a task ----

	[Fact]
	public static async Task Then_OnATask_BindsOnTheReturnTypeOfTheDelegate()
	{
		ValueTask<DbResult<int>> t = new(new DbResult<int>(3));

		DbResult<int> viaValue = await t.Then(static x => x * 2);
		DbResult<string> viaResult = await t.Then(static x => new DbResult<string>($"n{x}"));
		DbResult<int> viaTaskLambda = await t.Then(static x => new ValueTask<DbResult<int>>(new DbResult<int>(x + 1)));
		DbResult<int> viaMethodGroupOfValue = await t.Then(Twice);
		DbResult<int> viaMethodGroupOfResult = await t.Then(TwiceResult);
		DbResult<int> viaMethodGroupOfTask = await t.Then(TwiceTask);
		Func<int, ValueTask<DbResult<int>>> taskVariable = static x => new(new DbResult<int>(x + 30));
		DbResult<int> viaTaskVariable = await t.Then(taskVariable);

		Assert.Equal(6, viaValue.OrThrow());
		Assert.Equal("n3", viaResult.OrThrow());
		Assert.Equal(4, viaTaskLambda.OrThrow());
		Assert.Equal(6, viaMethodGroupOfValue.OrThrow());
		Assert.Equal(6, viaMethodGroupOfResult.OrThrow());
		Assert.Equal(6, viaMethodGroupOfTask.OrThrow());
		Assert.Equal(33, viaTaskVariable.OrThrow());
	}

	[Fact]
	public static async Task Then_OnATask_AnAsyncLambda_BindsToTheTaskOverload()
	{
		ValueTask<DbResult<int>> t = new(new DbResult<int>(3));

		ValueTask<DbResult<int>> viaAsyncLambda = t.Then(async x =>
		{
			await Task.Yield();
			return new DbResult<int>(x + 1);
		});

		Assert.Equal(4, (await viaAsyncLambda).OrThrow());
	}

	// ---- OnSuccess ----

	[Fact]
	public static async Task OnSuccess_BindsBothOverloads_OnAResultAndATask()
	{
		Log log = new();
		DbResult<int> r = new(3);
		ValueTask<DbResult<int>> t = new(new DbResult<int>(3));

		DbResult<int> plain = r.OnSuccess(x => log.Lines.Add($"a{x}"));
		DbResult<int> plainWithState = r.OnSuccess(log, static (log, x) => log.Lines.Add($"b{x}"));
		DbResult<int> task = await t.OnSuccess(x => log.Lines.Add($"c{x}"));
		DbResult<int> taskWithState = await t.OnSuccess(log, static (log, x) => log.Lines.Add($"d{x}"));

		Assert.Equal(["a3", "b3", "c3", "d3"], log.Lines);
		Assert.Equal(3, plain.OrThrow() + plainWithState.OrThrow() + task.OrThrow() + taskWithState.OrThrow() - 9);
	}

	// ---- OnFailure ----

	[Fact]
	public static async Task OnFailure_BindsBothOverloads_OnAResultAndATask()
	{
		Log log = new();
		DbResult<int> r = new(new InvalidOperationException("x"));
		ValueTask<DbResult<int>> t = new(new DbResult<int>(new InvalidOperationException("y")));

		DbResult<int> plain = r.OnFailure(ex => log.Lines.Add($"a{ex.Message}"));
		DbResult<int> plainWithState = r.OnFailure(log, static (log, ex) => log.Lines.Add($"b{ex.Message}"));
		DbResult<int> task = await t.OnFailure(ex => log.Lines.Add($"c{ex.Message}"));
		DbResult<int> taskWithState = await t.OnFailure(log, static (log, ex) => log.Lines.Add($"d{ex.Message}"));

		Assert.Equal(["ax", "bx", "cy", "dy"], log.Lines);
		Assert.True(plain.IsFailure && plainWithState.IsFailure && task.IsFailure && taskWithState.IsFailure);
	}

	// ---- OrElse ----

	[Fact]
	public static void OrElse_OnAResult_BindsEachFormOfTheDelegate()
	{
		DbResult<int> none = new(new None());

		DbResult<int> viaResultLambda = none.OrElse(static () => new DbResult<int>(1));
		DbResult<int> viaValueLambda = none.OrElse(static () => 2);
		DbResult<int> viaNoneLambda = none.OrElse(static () => new None());
		DbResult<int> viaMethodGroup = none.OrElse(SomeResult);
		Func<DbResult<int>> variable = static () => new DbResult<int>(4);
		DbResult<int> viaVariable = none.OrElse(variable);

		Assert.Equal(1, viaResultLambda.OrThrow());
		Assert.Equal(2, viaValueLambda.OrThrow());
		Assert.True(viaNoneLambda.IsNone);
		Assert.Equal(7, viaMethodGroup.OrThrow());
		Assert.Equal(4, viaVariable.OrThrow());
	}

	[Fact]
	public static async Task OrElse_OnATask_BindsEachFormOfTheDelegate()
	{
		ValueTask<DbResult<int>> none = new(new DbResult<int>(new None()));

		DbResult<int> viaResultLambda = await none.OrElse(static () => new DbResult<int>(1));
		DbResult<int> viaValueLambda = await none.OrElse(static () => 2);
		DbResult<int> viaNoneLambda = await none.OrElse(static () => new None());
		DbResult<int> viaTaskLambda = await none.OrElse(static () => new ValueTask<DbResult<int>>(new DbResult<int>(3)));
		DbResult<int> viaMethodGroupOfResult = await none.OrElse(SomeResult);
		DbResult<int> viaMethodGroupOfTask = await none.OrElse(SomeTask);
		Func<ValueTask<DbResult<int>>> variable = static () => new(new DbResult<int>(4));
		DbResult<int> viaTaskVariable = await none.OrElse(variable);

		Assert.Equal(1, viaResultLambda.OrThrow());
		Assert.Equal(2, viaValueLambda.OrThrow());
		Assert.True(viaNoneLambda.IsNone);
		Assert.Equal(3, viaTaskLambda.OrThrow());
		Assert.Equal(7, viaMethodGroupOfResult.OrThrow());
		Assert.Equal(7, viaMethodGroupOfTask.OrThrow());
		Assert.Equal(4, viaTaskVariable.OrThrow());
	}

	[Fact]
	public static async Task OrElse_OnATask_AnAsyncLambda_BindsToTheTaskOverload()
	{
		ValueTask<DbResult<int>> none = new(new DbResult<int>(new None()));

		ValueTask<DbResult<int>> viaAsyncLambda = none.OrElse(async () =>
		{
			await Task.Yield();
			return new DbResult<int>(9);
		});

		Assert.Equal(9, (await viaAsyncLambda).OrThrow());
	}

	// ---- the other operators ----

	[Fact]
	public static async Task OnlyIf_Catch_AndCatchOfType_Bind_OnAResultAndATask()
	{
		DbResult<int> value = new(3);
		DbResult<int> failure = new(new InvalidOperationException("x"));
		ValueTask<DbResult<int>> valueTask = new(value);
		ValueTask<DbResult<int>> failureTask = new(failure);

		DbResult<int> kept = value.OnlyIf(static x => x > 1);
		DbResult<int> dropped = value.OnlyIf(static x => x > 5);
		DbResult<int> caught = failure.Catch(static ex => 9);
		DbResult<int> caughtOfType = failure.Catch(static (InvalidOperationException ex) => 8);
		DbResult<int> keptTask = await valueTask.OnlyIf(static x => x > 1);
		DbResult<int> caughtTask = await failureTask.Catch(static ex => 9);
		DbResult<int> caughtOfTypeTask = await failureTask.Catch(static (InvalidOperationException ex) => 8);

		Assert.Equal(3, kept.OrThrow());
		Assert.True(dropped.IsNone);
		Assert.Equal(9, caught.OrThrow());
		Assert.Equal(8, caughtOfType.OrThrow());
		Assert.Equal(3, keptTask.OrThrow());
		Assert.Equal(9, caughtTask.OrThrow());
		Assert.Equal(8, caughtOfTypeTask.OrThrow());
	}
}
