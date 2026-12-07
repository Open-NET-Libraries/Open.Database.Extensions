#pragma warning disable IDE0350 // The written parameter type is the call form under test.

namespace Open.Database.Extensions.Unions.Tests;

// The rest of the binding matrix: OrElse, Catch, the operators that give the plain value, and the per-item operators.
// As in ResultTypeBindingTests, what is asserted is the static type of the call; nothing is run.
[ExcludeFromCodeCoverage]
public static class ResultTypeRecoveryBindingTests
{
	static Type Of<T>(Func<T> _) => typeof(T);

	static DbResult<int> Result() => new(1);

	static DbTry<int> Try() => new(1);

	static DbOption<int> Option() => new(1);

	static ValueTask<DbResult<int>> ResultTask() => new(Result());

	static ValueTask<DbTry<int>> TryTask() => new(Try());

	static ValueTask<DbOption<int>> OptionTask() => new(Option());

	// ---- OrElse for no row ----

	[Fact]
	public static void OrElse_OnAResult_DropsNoneWhenTheFunctionCannotGiveIt()
	{
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(static () => new DbResult<int>(5))));
		Assert.Equal(typeof(DbTry<int>), Of(() => Result().OrElse(static () => 5)));
		Assert.Equal(typeof(DbTry<int>), Of(() => Result().OrElse(static () => new DbTry<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(static () => new DbOption<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(static () => new None())));
		Assert.Equal(typeof(DbTry<int>), Of(() => Result().OrElse(static () => new InvalidOperationException())));
		Assert.Equal(typeof(DbTry<int>), Of(() => Result().OrElse(static () => throw new InvalidOperationException())));
		Assert.Equal(typeof(DbTry<int>), Of(() => Result().OrElse(static () => default)));
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(DbResult<int> () => Environment.TickCount > 0 ? 5 : new None())));
		Assert.Equal(typeof(DbTry<int>), Of(() => Result().OrElse(DbTry<int> () => Environment.TickCount > 0 ? 5 : new InvalidOperationException())));
	}

	[Fact]
	public static void OrElse_OnTheTaskOfAResult_AddsTheAsyncForms()
	{
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().OrElse(static () => new DbResult<int>(5))));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => ResultTask().OrElse(static () => 5)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => ResultTask().OrElse(static () => new DbTry<int>(5))));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().OrElse(static () => new DbOption<int>(5))));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().OrElse(static () => new None())));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => ResultTask().OrElse(static () => new InvalidOperationException())));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().OrElse(static () => new ValueTask<DbResult<int>>())));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => ResultTask().OrElse(static () => new ValueTask<DbTry<int>>())));
	}

	[Fact]
	public static void OrElse_OnADbOption_GivesTheValueWhenThatIsTheOnlyCaseLeft()
	{
		Assert.Equal(typeof(int), Of(() => Option().OrElse(static () => 5)));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OrElse(static () => new None())));
		Assert.Equal(typeof(DbTry<int>), Of(() => Option().OrElse(static () => new InvalidOperationException())));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OrElse(static () => new DbOption<int>(5))));
		Assert.Equal(typeof(DbTry<int>), Of(() => Option().OrElse(static () => new DbTry<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Option().OrElse(static () => new DbResult<int>(5))));
		Assert.Equal(typeof(int), Of(() => Option().OrElse(static () => throw new InvalidOperationException())));
		Assert.Equal(typeof(int), Of(() => Option().OrElse(static () => default)));
		Assert.Equal(typeof(DbOption<int>), Of(() => Option().OrElse(DbOption<int> () => Environment.TickCount > 0 ? 5 : new None())));
	}

	[Fact]
	public static void OrElse_OnTheTaskOfADbOption_HasTheSameFormsAndTheAsyncOnes()
	{
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().OrElse(static () => 5)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OrElse(static () => new None())));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => OptionTask().OrElse(static () => new InvalidOperationException())));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OrElse(static () => new DbOption<int>(5))));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => OptionTask().OrElse(static () => new DbTry<int>(5))));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => OptionTask().OrElse(static () => new DbResult<int>(5))));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => OptionTask().OrElse(static () => new ValueTask<DbOption<int>>())));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => OptionTask().OrElse(static () => new ValueTask<DbTry<int>>())));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => OptionTask().OrElse(static () => new ValueTask<DbResult<int>>())));
	}

	// A task receiver has async forms too, so a lambda with nothing to infer from fits several: as for DbResult before.
	[Theory]
	[InlineData("ValueTask<DbResult<int>>", "throw new Exception()")]
	[InlineData("ValueTask<DbResult<int>>", "default")]
	[InlineData("ValueTask<DbOption<int>>", "throw new Exception()")]
	[InlineData("ValueTask<DbOption<int>>", "default")]
	public static void OrElse_OnATask_WithNothingToInferFrom_IsAmbiguous_CS0121(string receiver, string body)
	{
		var found = ShapeCompileTests.Diagnose($"static void M({receiver} t) {{ var s = t.OrElse(() => {body}); }}");

		Assert.True(found is [{ Id: "CS0121" }], ShapeCompileTests.Show(found));
	}

	// ---- OrElse for a failure ----

	[Fact]
	public static void OrElse_ForAFailure_OnAResult_StaysADbResult()
	{
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(static _ => 5)));
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(static _ => new DbTry<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().OrElse(static _ => new DbOption<int>(5))));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().OrElse(static _ => 5)));
	}

	[Fact]
	public static void OrElse_ForAFailure_OnADbTry_IsADbTryUnlessTheFunctionCanGiveNone()
	{
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OrElse(static _ => 5)));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OrElse(static ex => ex)));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OrElse(static _ => new DbTry<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Try().OrElse(static _ => new DbResult<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Try().OrElse(static _ => new DbOption<int>(5))));
		Assert.Equal(typeof(DbResult<int>), Of(() => Try().OrElse(static _ => new None())));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OrElse(static ex => throw ex)));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().OrElse(static _ => default)));
		Assert.Equal(typeof(DbResult<int>), Of(() => Try().OrElse(DbResult<int> (Exception ex) => ex is TimeoutException ? new None() : ex)));

		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OrElse(static _ => 5)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().OrElse(static ex => throw ex)));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => TryTask().OrElse(static _ => new None())));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => TryTask().OrElse(static _ => new DbResult<int>(5))));
	}

	// ---- Catch ----

	static int Zero(Exception ex) => 0;

	[Fact]
	public static void CatchAll_RemovesTheFailureCase()
	{
		Assert.Equal(typeof(DbOption<int>), Of(() => Result().Catch(static _ => 0)));
		Assert.Equal(typeof(DbOption<int>), Of(() => Result().Catch(static (Exception _) => 0)));
		Assert.Equal(typeof(DbOption<int>), Of(() => Result().Catch(Zero)));
		Assert.Equal(typeof(int), Of(() => Try().Catch(static _ => 0)));
		Assert.Equal(typeof(int), Of(() => Try().Catch(static (Exception _) => 0)));
		Assert.Equal(typeof(int), Of(() => Try().Catch(Zero)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => ResultTask().Catch(static _ => 0)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => ResultTask().Catch(static (Exception _) => 0)));
		Assert.Equal(typeof(ValueTask<DbOption<int>>), Of(() => ResultTask().Catch(Zero)));
		Assert.Equal(typeof(ValueTask<int>), Of(() => TryTask().Catch(static _ => 0)));
		Assert.Equal(typeof(ValueTask<int>), Of(() => TryTask().Catch(static (Exception _) => 0)));
		Assert.Equal(typeof(ValueTask<int>), Of(() => TryTask().Catch(Zero)));
	}

	[Fact]
	public static void ATypedCatch_KeepsTheFailureCase()
	{
		Assert.Equal(typeof(DbResult<int>), Of(() => Result().Catch(static (System.Data.Common.DbException _) => 0)));
		Assert.Equal(typeof(DbTry<int>), Of(() => Try().Catch(static (System.Data.Common.DbException _) => 0)));
		Assert.Equal(typeof(ValueTask<DbResult<int>>), Of(() => ResultTask().Catch(static (System.Data.Common.DbException _) => 0)));
		Assert.Equal(typeof(ValueTask<DbTry<int>>), Of(() => TryTask().Catch(static (System.Data.Common.DbException _) => 0)));
	}

	// ---- the plain value ----

	[Fact]
	public static void TheCollapseOperators_GiveThePlainValue()
	{
		Assert.Equal(typeof(int), Of(() => Try().OrThrow()));
		Assert.Equal(typeof(string), Of(() => Try().Match(static _ => "v", static _ => "f")));
		Assert.Equal(typeof(int), Of(() => Option().OrDefault()));
		Assert.Equal(typeof(int?), Of(() => Option().OrNull()));
		Assert.Equal(typeof(int), Of(() => Option().Or(5)));
		Assert.Equal(typeof(int), Of(() => Option().Or(static () => 5)));
		Assert.Equal(typeof(int), Of(() => Option().OrThrow()));
		Assert.Equal(typeof(int), Of(() => Option().OrThrow(static () => new InvalidOperationException())));
		Assert.Equal(typeof(int), Of(() => Option().OrThrow(7, static _ => new InvalidOperationException())));
		Assert.Equal(typeof(string), Of(() => Option().Match(static _ => "v", static () => "n")));

		Assert.Equal(typeof(ValueTask<int>), Of(() => TryTask().OrThrow()));
		Assert.Equal(typeof(ValueTask<string>), Of(() => TryTask().Match(static _ => "v", static _ => "f")));
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().OrDefault()));
		Assert.Equal(typeof(ValueTask<int?>), Of(() => OptionTask().OrNull()));
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().Or(5)));
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().Or(static () => 5)));
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().OrThrow()));
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().OrThrow(static () => new InvalidOperationException())));
		Assert.Equal(typeof(ValueTask<int>), Of(() => OptionTask().OrThrow(7, static _ => new InvalidOperationException())));
		Assert.Equal(typeof(ValueTask<string>), Of(() => OptionTask().Match(static _ => "v", static () => "n")));
	}

	// ---- per item ----

	[Fact]
	public static void ThePerItemOperators_OnADbTry_GiveADbTry()
	{
		DbTry<List<int>> list = new([1]);
		DbTry<int[]> array = new([1]);
		ValueTask<DbTry<List<int>>> ListTask() => new(list);
		ValueTask<DbTry<int[]>> ArrayTask() => new(array);

		Assert.Equal(typeof(DbTry<List<string>>), Of(() => list.Select(static _ => "v")));
		Assert.Equal(typeof(DbTry<List<int>>), Of(() => list.Where(static _ => true)));
		Assert.Equal(typeof(DbTry<string[]>), Of(() => array.Select(static _ => "v")));
		Assert.Equal(typeof(DbTry<int[]>), Of(() => array.Where(static _ => true)));
		Assert.Equal(typeof(ValueTask<DbTry<List<string>>>), Of(() => list.SelectAsync(static _ => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<List<int>>>), Of(() => list.WhereAsync(static _ => new ValueTask<bool>(true))));
		Assert.Equal(typeof(ValueTask<DbTry<string[]>>), Of(() => array.SelectAsync(static _ => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<int[]>>), Of(() => array.WhereAsync(static _ => new ValueTask<bool>(true))));

		Assert.Equal(typeof(ValueTask<DbTry<List<string>>>), Of(() => ListTask().Select(static _ => "v")));
		Assert.Equal(typeof(ValueTask<DbTry<List<int>>>), Of(() => ListTask().Where(static _ => true)));
		Assert.Equal(typeof(ValueTask<DbTry<string[]>>), Of(() => ArrayTask().Select(static _ => "v")));
		Assert.Equal(typeof(ValueTask<DbTry<int[]>>), Of(() => ArrayTask().Where(static _ => true)));
		Assert.Equal(typeof(ValueTask<DbTry<List<string>>>), Of(() => ListTask().SelectAsync(static _ => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<List<int>>>), Of(() => ListTask().WhereAsync(static _ => new ValueTask<bool>(true))));
		Assert.Equal(typeof(ValueTask<DbTry<string[]>>), Of(() => ArrayTask().SelectAsync(static _ => new ValueTask<string>("v"))));
		Assert.Equal(typeof(ValueTask<DbTry<int[]>>), Of(() => ArrayTask().WhereAsync(static _ => new ValueTask<bool>(true))));
	}
}
