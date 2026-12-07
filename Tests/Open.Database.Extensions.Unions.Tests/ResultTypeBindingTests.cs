namespace Open.Database.Extensions.Unions.Tests;

// Which type every call form gives, on each of the three results and on the task of each.
// The compiler infers the type argument of Of from the call, so what is asserted is the static type the call has; nothing is run.
// A typed local would not do: a DbTry and a DbOption convert to a DbResult.
[ExcludeFromCodeCoverage]
public static class ResultTypeBindingTests
{
	static Type Of<T>(Func<T> _) => typeof(T);

	static DbResult<int> Result() => new(1);

	static DbTry<int> Try() => new(1);

	static DbOption<int> Option() => new(1);

	static ValueTask<DbResult<int>> ResultTask() => new(Result());

	static ValueTask<DbTry<int>> TryTask() => new(Try());

	static ValueTask<DbOption<int>> OptionTask() => new(Option());

	// ---- Then(map): the receiver's own shape ----

	[Fact]
	public static void ThenMap_KeepsTheShapeOfTheReceiver()
	{
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(static x => "v")));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then(static x => "v")));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then(static x => "v")));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => "v")));
		Assert.Equal(typeof(ValueTask<DbTry<string>>), Of(() => TryTask().Then(static x => "v")));
		Assert.Equal(typeof(ValueTask<DbOption<string>>), Of(() => OptionTask().Then(static x => "v")));
	}

	[Fact]
	public static void ThenMap_WithAnAsyncStep_GivesTheTaskOfTheSameShape()
	{
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Result().Then(static x => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<string>>), Of(() => Try().Then(static x => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbOption<string>>), Of(() => Option().Then(static x => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<string>>), Of(() => TryTask().Then(static x => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbOption<string>>), Of(() => OptionTask().Then(static x => new ValueTask<string>("v"))));
	}

	// A lambda that returns None or an exception object is a map to that type, which the type rule refuses when the call runs.
	[Fact]
	public static void Then_ReturningACaseObject_BindsTheMap()
	{
		Assert.Equal(typeof(DbResult<None>), Of(() => Result().Then(static x => new None())));
		Assert.Equal(typeof(DbTry<None>), Of(() => Try().Then(static x => new None())));
		Assert.Equal(typeof(DbOption<None>), Of(() => Option().Then(static x => new None())));
		Assert.Equal(typeof(DbResult<InvalidOperationException>), Of(() => Result().Then(static x => new InvalidOperationException())));
		Assert.Equal(typeof(DbTry<InvalidOperationException>), Of(() => Try().Then(static x => new InvalidOperationException())));
		Assert.Equal(typeof(DbOption<InvalidOperationException>), Of(() => Option().Then(static x => new InvalidOperationException())));

		Assert.Throws<NotSupportedException>(static () => Try().Then(static x => new None()));
		Assert.Throws<NotSupportedException>(static () => Option().Then(static x => new InvalidOperationException()));
	}

	// ---- Then(next): nine cells ----

	[Fact]
	public static void ThenNext_OnAResult_IsADbResultWhateverTheStepGives()
	{
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(static x => new DbResult<string>("v"))));
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(static x => new DbOption<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new DbResult<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new DbOption<string>("v"))));
	}

	[Fact]
	public static void ThenNext_OnADbTry_StaysADbTryOnlyForADbTryStep()
	{
		Assert.Equal(typeof(DbResult<string>), Of(() => Try().Then(static x => new DbResult<string>("v"))));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(DbResult<string>), Of(() => Try().Then(static x => new DbOption<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => TryTask().Then(static x => new DbResult<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<string>>), Of(() => TryTask().Then(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => TryTask().Then(static x => new DbOption<string>("v"))));
	}

	[Fact]
	public static void ThenNext_OnADbOption_StaysADbOptionOnlyForADbOptionStep()
	{
		Assert.Equal(typeof(DbResult<string>), Of(() => Option().Then(static x => new DbResult<string>("v"))));
		Assert.Equal(typeof(DbResult<string>), Of(() => Option().Then(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then(static x => new DbOption<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => OptionTask().Then(static x => new DbResult<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => OptionTask().Then(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbOption<string>>), Of(() => OptionTask().Then(static x => new DbOption<string>("v"))));
	}

	[Fact]
	public static void ThenNext_WithAnAsyncStep_FollowsTheSameNineCells()
	{
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Result().Then(static x => new ValueTask<DbResult<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Result().Then(static x => new ValueTask<DbTry<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Result().Then(static x => new ValueTask<DbOption<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Try().Then(static x => new ValueTask<DbResult<string>>())));
		Assert.Equal(typeof(ValueTask<DbTry<string>>), Of(() => Try().Then(static x => new ValueTask<DbTry<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Try().Then(static x => new ValueTask<DbOption<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Option().Then(static x => new ValueTask<DbResult<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => Option().Then(static x => new ValueTask<DbTry<string>>())));
		Assert.Equal(typeof(ValueTask<DbOption<string>>), Of(() => Option().Then(static x => new ValueTask<DbOption<string>>())));

		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new ValueTask<DbResult<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new ValueTask<DbTry<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => ResultTask().Then(static x => new ValueTask<DbOption<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => TryTask().Then(static x => new ValueTask<DbResult<string>>())));
		Assert.Equal(typeof(ValueTask<DbTry<string>>), Of(() => TryTask().Then(static x => new ValueTask<DbTry<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => TryTask().Then(static x => new ValueTask<DbOption<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => OptionTask().Then(static x => new ValueTask<DbResult<string>>())));
		Assert.Equal(typeof(ValueTask<DbResult<string>>), Of(() => OptionTask().Then(static x => new ValueTask<DbTry<string>>())));
		Assert.Equal(typeof(ValueTask<DbOption<string>>), Of(() => OptionTask().Then(static x => new ValueTask<DbOption<string>>())));
	}

	[Fact]
	public static void Then_AConditionalOfTwoCases_WithALambdaReturnType_BindsThatStep()
	{
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(DbResult<string> (int x) => x > 0 ? "v" : new None())));
		Assert.Equal(typeof(DbResult<string>), Of(() => Try().Then(DbResult<string> (int x) => x > 0 ? "v" : new None())));
		Assert.Equal(typeof(DbResult<string>), Of(() => Option().Then(DbResult<string> (int x) => x > 0 ? "v" : new None())));
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(DbTry<string> (int x) => x > 0 ? "v" : new InvalidOperationException())));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then(DbTry<string> (int x) => x > 0 ? "v" : new InvalidOperationException())));
		Assert.Equal(typeof(DbResult<string>), Of(() => Option().Then(DbTry<string> (int x) => x > 0 ? "v" : new InvalidOperationException())));
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(DbOption<string> (int x) => x > 0 ? "v" : new None())));
		Assert.Equal(typeof(DbResult<string>), Of(() => Try().Then(DbOption<string> (int x) => x > 0 ? "v" : new None())));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then(DbOption<string> (int x) => x > 0 ? "v" : new None())));
	}

	// A lambda with nothing to infer a type from names no overload, on any receiver, as before.
	[Theory]
	[InlineData("DbResult<int>", "throw new Exception()")]
	[InlineData("DbTry<int>", "throw new Exception()")]
	[InlineData("DbOption<int>", "throw new Exception()")]
	[InlineData("DbResult<int>", "default")]
	[InlineData("DbTry<int>", "default")]
	[InlineData("DbOption<int>", "default")]
	public static void Then_WithNothingToInferFrom_DoesNotCompile_CS0411(string receiver, string body)
	{
		var found = ShapeCompileTests.Diagnose($"static void M({receiver} r) {{ var s = r.Then(x => {body}); }}");

		Assert.True(found is [{ Id: "CS0411" }], ShapeCompileTests.Show(found));
	}

	// ---- side effects and OnlyIf ----

	[Fact]
	public static void SideEffects_GiveTheReceiversOwnType()
	{
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OnSuccess(static x => { })));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OnSuccess(7, static (s, x) => { })));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OnFailure(static ex => { })));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OnFailure(7, static (s, ex) => { })));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OnSuccess(static x => { })));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OnSuccess(7, static (s, x) => { })));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OnNone(static () => { })));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OnNone(7, static s => { })));

		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OnSuccess(static x => { })));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OnSuccess(7, static (s, x) => { })));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OnFailure(static ex => { })));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OnFailure(7, static (s, ex) => { })));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnSuccess(static x => { })));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnSuccess(7, static (s, x) => { })));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnNone(static () => { })));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnNone(7, static s => { })));
	}

	[Fact]
	public static void AsyncSideEffects_GiveTheTaskOfTheReceiversOwnType()
	{
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => Try().OnSuccess(static x => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => Try().OnSuccess(7, static (s, x) => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => Try().OnFailure(static ex => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => Try().OnFailure(7, static (s, ex) => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => Option().OnSuccess(static x => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => Option().OnSuccess(7, static (s, x) => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => Option().OnNone(static () => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => Option().OnNone(7, static s => ValueTask.CompletedTask)));

		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OnSuccess(static x => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OnFailure(static ex => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnSuccess(static x => ValueTask.CompletedTask)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnNone(static () => ValueTask.CompletedTask)));
	}

	[Fact]
	public static void OnlyIf_WidensADbTry_AndKeepsADbOption()
	{
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OnlyIf(static x => true)));
		Assert.Equal(typeof(DbResult<int>), Of(() => Try().OnlyIf(static x => true)));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OnlyIf(static x => true)));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().OnlyIf(static x => true)));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => TryTask().OnlyIf(static x => true)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OnlyIf(static x => true)));
	}

	// ---- written type arguments, method groups, a union as the value ----

	static string Text(int x) => "v";

	static DbTry<string> TryText(int x) => new("v");

	static DbOption<string> OptionText(int x) => new("v");

	[Fact]
	public static void WrittenTypeArguments_AndMethodGroups_Bind()
	{
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then<int, string>(static x => "v")));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then<int, string>(static x => "v")));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then<int, string>(static x => "v")));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then<int, string>(static x => new DbTry<string>("v"))));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then<int, string>(static x => new DbOption<string>("v"))));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then(Text)));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then(Text)));
		Assert.Equal(typeof(DbTry<string>), Of(() => Try().Then(TryText)));
		Assert.Equal(typeof(DbResult<string>), Of(() => Result().Then(TryText)));
		Assert.Equal(typeof(DbOption<string>), Of(() => Option().Then(OptionText)));
		Assert.Equal(typeof(DbResult<string>), Of(() => Try().Then(OptionText)));
	}

	[Fact]
	public static void AUnionAsTheValue_BindsLikeAnyOtherType()
	{
		DbTry<UserUnionTests.PostState> e = new((UserUnionTests.PostState)new UserUnionTests.Draft(1));
		DbOption<UserUnionTests.PostState> n = new((UserUnionTests.PostState)new UserUnionTests.Draft(1));

		Assert.Equal(typeof(DbTry<int>), Of(() => e.Then(static s => 1)));
		Assert.Equal(typeof(DbTry<UserUnionTests.PostState>), Of(() => e.OrElse(static ex => (UserUnionTests.PostState)new UserUnionTests.Draft(0))));
		Assert.Equal(typeof(DbOption<int>), Of(() => n.Then(static s => 1)));
		Assert.Equal(typeof(UserUnionTests.PostState), Of(() => n.OrElse(static () => new UserUnionTests.Draft(0))));
		Assert.Equal(typeof(UserUnionTests.PostState), Of(() => n.Or(new UserUnionTests.Draft(0))));
	}
}
