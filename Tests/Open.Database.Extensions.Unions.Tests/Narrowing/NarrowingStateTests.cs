#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use: it fixes the overload.

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 10.4, the state test: the guard for the internal constructor contract, and it runs in Release too.
// For each type, each state it can hold (a value, a found NULL, None, a failure, never assigned) and each operator that gives a result type,
// the output is one of the states its return type allows: a DbTry is never None, a DbOption is never a failure. Read through public members only.
// A DbResult can hold every state, so for the operators that give one the exact result expected of each input is asserted instead.
// Each operator runs on the result, on a completed task and on a task that has not completed.
[ExcludeFromCodeCoverage]
public static class NarrowingStateTests
{
	static readonly InvalidOperationException Boom = new("failed");

	// ---- what each type may hold ----

	static void AllowedForDbTry<T>(DbTry<T> r, string where)
	{
		// A value or a failure, and nothing else: exactly one of the two is true, and the members agree with each other.
		Assert.True(r.IsSuccess ^ r.IsFailure, $"{where}: a DbTry must be a value or a failure; IsSuccess={r.IsSuccess}, IsFailure={r.IsFailure}.");
		// A found NULL is a value that TryGetValue does not give, as on a DbResult.
		Assert.Equal(r.IsSuccess && r.Value is not null, r.TryGetValue(out T? _));
		Assert.Equal(r.IsFailure, r.TryGetValue(out Exception? _));
	}

	static void AllowedForDbOption<T>(DbOption<T> r, string where)
	{
		// A value, None, or never assigned (equal to default), and nothing else: exactly one is true. A failure inside would make none of them true.
		int states = (r.IsSuccess ? 1 : 0) + (r.IsNone ? 1 : 0) + (r == default ? 1 : 0);
		Assert.True(states == 1, $"{where}: a DbOption must be a value, None, or never assigned; IsSuccess={r.IsSuccess}, IsNone={r.IsNone}, default={r == default}.");
	}

	static readonly DbResult<string?> NoRow = new(new None());

	static void Same(DbResult<string?> expected, DbResult<string?> actual, string where)
		=> Assert.True(expected.Equals(actual), $"{where}: expected {expected}, got {actual}.");

#pragma warning disable CA1822 // Instance members, so a test names the input type once, on the instance.
#pragma warning disable RCS1047 // OpAsync and GivesAsync are for the async overloads; they build a test step and are not async themselves.
	sealed class Ops<TIn>
	{
		public Func<Mode, TIn, Task> Op<TOut>(
			string name,
			Func<TIn, TOut> plain,
			Func<ValueTask<TIn>, ValueTask<TOut>> task,
			Action<TOut, string> allowed)
			=> async (mode, input) => allowed(await Rx.Run(mode, input, plain, task), $"{name} [{mode}]");

		public Func<Mode, TIn, Task> OpAsync<TOut>(
			string name,
			Func<TIn, ValueTask<TOut>> plain,
			Func<ValueTask<TIn>, ValueTask<TOut>> task,
			Action<TOut, string> allowed)
			=> async (mode, input) => allowed(await Rx.RunAsync(mode, input, plain, task), $"{name} [{mode}]");

		public Func<Mode, TIn, Task> Gives(
			string name,
			Func<TIn, DbResult<string?>> plain,
			Func<ValueTask<TIn>, ValueTask<DbResult<string?>>> task,
			Func<TIn, DbResult<string?>> expected)
			=> async (mode, input) => Same(expected(input), await Rx.Run(mode, input, plain, task), $"{name} [{mode}]");

		public Func<Mode, TIn, Task> GivesAsync(
			string name,
			Func<TIn, ValueTask<DbResult<string?>>> plain,
			Func<ValueTask<TIn>, ValueTask<DbResult<string?>>> task,
			Func<TIn, DbResult<string?>> expected)
			=> async (mode, input) => Same(expected(input), await Rx.RunAsync(mode, input, plain, task), $"{name} [{mode}]");

		// An overload that exists on the task of a result only.
		public Func<Mode, TIn, Task> TaskOp<TOut>(
			string name,
			Func<ValueTask<TIn>, ValueTask<TOut>> task,
			Action<TOut, string> allowed)
			=> async (mode, input) =>
			{
				if (mode != Mode.Plain)
				{
					allowed(await Rx.Run(mode, input, static _ => throw new NotSupportedException(), task), $"{name} [{mode}]");
				}
			};
	}
#pragma warning restore CA1822, RCS1047

	static async Task Each<TIn>(Mode mode, TIn[] inputs, Func<Mode, TIn, Task>[] ops)
	{
		foreach (TIn input in inputs)
		{
			foreach (Func<Mode, TIn, Task> op in ops)
			{
				await op(mode, input);
			}
		}
	}

	// ---- DbTry ----

	static readonly DbTry<string?>[] TryInputs
		= [new("a"), new((string?)null), new(Boom), default];

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task EveryDbTryOperator_GivesAValueOrAFailure_NeverNone(Mode mode)
	{
		Ops<DbTry<string?>> o = new();
		Func<string?, string?> map = static x => x;
		Func<string?, DbTry<string?>> nextTry = static x => new(x);
		Func<string?, DbResult<string?>> nextResult = static x => new(x);
		Func<string?, DbOption<string?>> nextOption = static x => new(x);
		Func<string?, ValueTask<string?>> mapAsync = static x => new(x);
		Func<string?, ValueTask<DbTry<string?>>> nextTryAsync = static x => new(new DbTry<string?>(x));
		Func<string?, ValueTask<DbResult<string?>>> nextResultAsync = static x => new(new DbResult<string?>(x));
		Action<string?> onSuccess = static _ => { };
		Action<Exception> onFailure = static _ => { };
		Func<string?, bool> keep = static _ => true;
		Func<string?, bool> drop = static _ => false;
		Func<InvalidOperationException, string?> typed = static _ => "recovered";
		Func<Exception, DbTry<string?>> orElseTry = static _ => new("else");
		Func<Exception, DbTry<string?>> orElseSameFailure = static ex => new(ex);
		Func<Exception, DbResult<string?>> orElseResult = static _ => new(new None());
		Func<DbTry<string?>, DbResult<string?>> sameTry = static r => r;

		await Each(
			mode,
			TryInputs,
			[
				o.Op("E.Then(map)", r => r.Then(map), t => t.Then(map), AllowedForDbTry),
				o.Op("E.Then(next -> DbTry)", r => r.Then(nextTry), t => t.Then(nextTry), AllowedForDbTry),
				o.Gives("E.Then(next -> DbResult)", r => r.Then(nextResult), t => t.Then(nextResult), sameTry),
				o.Gives("E.Then(next -> DbOption)", r => r.Then(nextOption), t => t.Then(nextOption), sameTry),
				o.OpAsync("E.Then(ValueTask map)", r => r.Then(mapAsync), t => t.Then(mapAsync), AllowedForDbTry),
				o.OpAsync("E.Then(ValueTask next -> DbTry)", r => r.Then(nextTryAsync), t => t.Then(nextTryAsync), AllowedForDbTry),
				o.GivesAsync("E.Then(ValueTask next -> DbResult)", r => r.Then(nextResultAsync), t => t.Then(nextResultAsync), sameTry),
				o.Op("E.OnSuccess", r => r.OnSuccess(onSuccess), t => t.OnSuccess(onSuccess), AllowedForDbTry),
				o.Op("E.OnFailure", r => r.OnFailure(onFailure), t => t.OnFailure(onFailure), AllowedForDbTry),
				o.Gives("E.OnlyIf(true)", r => r.OnlyIf(keep), t => t.OnlyIf(keep), sameTry),
				o.Gives("E.OnlyIf(false)", r => r.OnlyIf(drop), t => t.OnlyIf(drop), static r => r.IsSuccess ? NoRow : r),
				o.Op("E.Catch<TException>", r => r.Catch(typed), t => t.Catch(typed), AllowedForDbTry),
				o.Op("E.OrElse(ex => DbTry)", r => r.OrElse(orElseTry), t => t.OrElse(orElseTry), AllowedForDbTry),
				o.Op("E.OrElse(ex => the same failure)", r => r.OrElse(orElseSameFailure), t => t.OrElse(orElseSameFailure), AllowedForDbTry),
				o.Gives("E.OrElse(ex => DbResult of None)", r => r.OrElse(orElseResult), t => t.OrElse(orElseResult), static r => r.TryGetValue(out Exception? ex) && ReferenceEquals(ex, Boom) ? NoRow : r),
			]);
	}

	// ---- DbOption ----

	static readonly DbOption<string?>[] OptionInputs
		= [new("a"), new(null), new(new None()), default];

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task EveryDbOptionOperator_GivesAValueOrNone_NeverAFailure(Mode mode)
	{
		Ops<DbOption<string?>> o = new();
		Func<string?, string?> map = static x => x;
		Func<string?, DbOption<string?>> nextOption = static x => new(x);
		Func<string?, DbTry<string?>> nextTry = static x => new(x);
		Func<string?, DbResult<string?>> nextResult = static _ => new(new None());
		Func<string?, ValueTask<string?>> mapAsync = static x => new(x);
		Func<string?, ValueTask<DbOption<string?>>> nextOptionAsync = static x => new(new DbOption<string?>(x));
		Func<string?, ValueTask<DbTry<string?>>> nextTryAsync = static x => new(new DbTry<string?>(x));
		Action<string?> onSuccess = static _ => { };
		Action onNone = static () => { };
		Func<string?, bool> keep = static _ => true;
		Func<string?, bool> drop = static _ => false;
		Func<DbOption<string?>> orElseOption = static () => new("else");
		Func<DbOption<string?>> orElseNone = static () => new(new None());
		Func<DbTry<string?>> orElseTry = static () => new("else");
		Func<DbResult<string?>> orElseResult = static () => new(Boom);
		Func<DbOption<string?>, DbResult<string?>> sameOption = static r => r;
		Func<ValueTask<DbOption<string?>>> orElseOptionAsync = static () => new(new DbOption<string?>("else"));
		Func<ValueTask<DbTry<string?>>> orElseTryAsync = static () => new(new DbTry<string?>("else"));

		await Each(
			mode,
			OptionInputs,
			[
				o.Op("N.Then(map)", r => r.Then(map), t => t.Then(map), AllowedForDbOption),
				o.Op("N.Then(next -> DbOption)", r => r.Then(nextOption), t => t.Then(nextOption), AllowedForDbOption),
				o.Gives("N.Then(next -> DbTry)", r => r.Then(nextTry), t => t.Then(nextTry), sameOption),
				o.Gives("N.Then(next -> DbResult)", r => r.Then(nextResult), t => t.Then(nextResult), static r => r.IsSuccess ? NoRow : r),
				o.OpAsync("N.Then(ValueTask map)", r => r.Then(mapAsync), t => t.Then(mapAsync), AllowedForDbOption),
				o.OpAsync("N.Then(ValueTask next -> DbOption)", r => r.Then(nextOptionAsync), t => t.Then(nextOptionAsync), AllowedForDbOption),
				o.GivesAsync("N.Then(ValueTask next -> DbTry)", r => r.Then(nextTryAsync), t => t.Then(nextTryAsync), sameOption),
				o.Op("N.OnSuccess", r => r.OnSuccess(onSuccess), t => t.OnSuccess(onSuccess), AllowedForDbOption),
				o.Op("N.OnNone", r => r.OnNone(onNone), t => t.OnNone(onNone), AllowedForDbOption),
				o.Op("N.OnlyIf(true)", r => r.OnlyIf(keep), t => t.OnlyIf(keep), AllowedForDbOption),
				o.Op("N.OnlyIf(false)", r => r.OnlyIf(drop), t => t.OnlyIf(drop), AllowedForDbOption),
				o.Op("N.OrElse(Func<DbOption>)", r => r.OrElse(orElseOption), t => t.OrElse(orElseOption), AllowedForDbOption),
				o.Op("N.OrElse(Func<DbOption> of None)", r => r.OrElse(orElseNone), t => t.OrElse(orElseNone), AllowedForDbOption),
				o.Op("N.OrElse(Func<DbTry>)", r => r.OrElse(orElseTry), t => t.OrElse(orElseTry), AllowedForDbTry),
				o.Gives("N.OrElse(Func<DbResult>)", r => r.OrElse(orElseResult), t => t.OrElse(orElseResult), static r => r.IsNone ? new DbResult<string?>(Boom) : r),
				o.TaskOp("N.OrElse(Func<ValueTask<DbOption>>) on a task", t => t.OrElse(orElseOptionAsync), AllowedForDbOption),
				o.TaskOp("N.OrElse(Func<ValueTask<DbTry>>) on a task", t => t.OrElse(orElseTryAsync), AllowedForDbTry),
			]);
	}

	// ---- DbResult: the shipped operators and the new ones that narrow ----

	static readonly DbResult<string?>[] ResultInputs
		= [new("a"), new((string?)null), new(new None()), new(Boom), default];

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task EveryDbResultOperator_GivesTheStatesItsReturnTypeAllows(Mode mode)
	{
		Ops<DbResult<string?>> o = new();
		Func<string?, string?> map = static x => x;
		Func<string?, DbTry<string?>> nextTry = static x => new(x);
		Func<string?, DbOption<string?>> nextOption = static _ => new(new None());
		Func<string?, DbResult<string?>> nextResult = static x => new(x);
		Action<string?> onSuccess = static _ => { };
		Action onNone = static () => { };
		Action<Exception> onFailure = static _ => { };
		Func<string?, bool> drop = static _ => false;
		Func<Exception, string?> recover = static _ => "recovered";
		Func<InvalidOperationException, string?> typed = static _ => "recovered";
		Func<string?> orElseValue = static () => "else";
		Func<DbTry<string?>> orElseTry = static () => new(Boom);
		Func<DbResult<string?>> orElseResult = static () => new("else");
		Func<Exception, DbResult<string?>> orElseFailure = static _ => new(new None());
		Func<DbResult<string?>, DbResult<string?>> same = static r => r;

		await Each(
			mode,
			ResultInputs,
			[
				o.Gives("R.Then(map)", r => r.Then(map), t => t.Then(map), same),
				o.Gives("R.Then(next -> DbTry)", r => r.Then(nextTry), t => t.Then(nextTry), same),
				o.Gives("R.Then(next -> DbOption)", r => r.Then(nextOption), t => t.Then(nextOption), static r => r.IsSuccess ? NoRow : r),
				o.Gives("R.Then(next -> DbResult)", r => r.Then(nextResult), t => t.Then(nextResult), same),
				o.Gives("R.OnSuccess", r => r.OnSuccess(onSuccess), t => t.OnSuccess(onSuccess), same),
				o.Gives("R.OnNone", r => r.OnNone(onNone), t => t.OnNone(onNone), same),
				o.Gives("R.OnFailure", r => r.OnFailure(onFailure), t => t.OnFailure(onFailure), same),
				o.Gives("R.OnlyIf(false)", r => r.OnlyIf(drop), t => t.OnlyIf(drop), static r => r.IsSuccess ? NoRow : r),
				o.Gives("R.Catch<TException>", r => r.Catch(typed), t => t.Catch(typed), static r => r.TryGetValue(out Exception? ex) && ReferenceEquals(ex, Boom) ? new DbResult<string?>("recovered") : r),
				o.Op("R.Catch (catch-all) gives a DbOption", r => r.Catch(recover), t => t.Catch(recover), AllowedForDbOption),
				o.Op("R.OrElse(Func<T>) gives a DbTry", r => r.OrElse(orElseValue), t => t.OrElse(orElseValue), AllowedForDbTry),
				o.Op("R.OrElse(Func<DbTry>) gives a DbTry", r => r.OrElse(orElseTry), t => t.OrElse(orElseTry), AllowedForDbTry),
				o.Gives("R.OrElse(Func<DbResult>)", r => r.OrElse(orElseResult), t => t.OrElse(orElseResult), static r => r.IsNone ? new DbResult<string?>("else") : r),
				o.Gives("R.OrElse(ex => DbResult)", r => r.OrElse(orElseFailure), t => t.OrElse(orElseFailure), static r => r.TryGetValue(out Exception? ex) && ReferenceEquals(ex, Boom) ? NoRow : r),
			]);
	}

	// ---- the widening keeps the state ----

	[Fact]
	public static void TheWidening_KeepsTheStateOfEachCase()
	{
		DbResult<string?> value = new DbTry<string?>("a");
		DbResult<string?> failure = new DbTry<string?>(Boom);
		DbResult<string?> none = new DbOption<string?>(new None());
		DbResult<string?> optionValue = new DbOption<string?>("a");
		DbResult<string?> foundNull = new DbOption<string?>((string?)null);

		Assert.True(value.IsSuccess);
		Assert.Same(Boom, failure.Error);
		Assert.True(none.IsNone);
		Assert.True(optionValue.IsSuccess);
		Assert.True(foundNull.IsSuccess);
		Assert.False(foundNull.TryGetValue(out string? _));
		Assert.Null(foundNull.Value);
	}
}
