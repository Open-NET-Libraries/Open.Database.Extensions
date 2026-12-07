#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use: it fixes the overload.
#pragma warning disable CA2012 // The calls here complete on the calling thread or throw before a ValueTask exists.

using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 5: a delegate that throws. The return type of the overload decides:
// a DbResult or a DbTry becomes the failure case; a DbOption or a plain value leaves the chain, like a throw inside a catch block.
// One row per line of the table, with a plain function and with a ValueTask function (which throws before it returns the task, and after it suspended),
// on the result and on its task, completed and suspended.
// An OperationCanceledException whose own token is canceled is never a case and is thrown again from every operator on every type.
[ExcludeFromCodeCoverage]
public static class NarrowingThrowRuleTests
{
	/// <summary>What a row observed: where it threw (if it did), the failure the result held (if it held one), and whether the operator gives a result or the plain value.</summary>
	public readonly record struct Seen(bool AtTheCall, Exception? Thrown, Exception? Failure, bool CanHoldAFailure);

	/// <summary>One line of the throw table.</summary>
	/// <param name="Name">The operator and receiver.</param>
	/// <param name="Captures">True when the throw becomes the failure case; false when it leaves the chain.</param>
	/// <param name="Later">True for a ValueTask function that throws after it suspended: the returned task carries it in every mode.</param>
	/// <param name="TaskOnly">True for an overload that exists on the task of a result only.</param>
	/// <param name="Run">Runs the operator in a mode with a delegate that throws the given exception.</param>
	public sealed record Row(string Name, bool Captures, bool Later, bool TaskOnly, Func<Mode, Exception, Task<Seen>> Run)
	{
		public override string ToString() => Name;
	}

	static Exception? FailureOf(object? value)
		=> (value as IUnion)?.Value as Exception;

	static bool CanHoldAFailure<TOut>()
		=> typeof(TOut).IsGenericType
		&& (typeof(TOut).GetGenericTypeDefinition() == typeof(DbResult<>) || typeof(TOut).GetGenericTypeDefinition() == typeof(DbTry<>));

	static async Task<Seen> Obs<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<TIn, TOut> plain,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
	{
		Observed<TOut> o = await Rx.Observe(mode, input, plain, task);
		return new(o.AtTheCall, o.Thrown, o.Thrown is null ? FailureOf(o.Value) : null, CanHoldAFailure<TOut>());
	}

	static async Task<Seen> ObsAsync<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<TIn, ValueTask<TOut>> plain,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
	{
		Observed<TOut> o = await Rx.ObserveAsync(mode, input, plain, task);
		return new(o.AtTheCall, o.Thrown, o.Thrown is null ? FailureOf(o.Value) : null, CanHoldAFailure<TOut>());
	}

	static Task<Seen> ObsTaskOnly<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
		=> ObsAsync(mode, input, static _ => throw new NotSupportedException("The overload exists on a task only."), task);

	// The functions that throw: before they return, or after they suspended.
	static Action<int> ActInt(Exception ex) => _ => throw ex;

	static Action Act(Exception ex) => () => throw ex;

	static Action<Exception> ActEx(Exception ex) => _ => throw ex;

	static Func<int, int> Map(Exception ex) => _ => throw ex;

#pragma warning disable RCS1047 // Named for the async overload each one feeds; they build it and are not async themselves.
	static Func<int, ValueTask<int>> MapAsync(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;

	static Func<int, DbTry<int>> NextTry(Exception ex) => _ => throw ex;

	static Func<int, DbResult<int>> NextResult(Exception ex) => _ => throw ex;

	static Func<int, DbOption<int>> NextOption(Exception ex) => _ => throw ex;

	static Func<int, ValueTask<DbTry<int>>> NextTryAsync(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;

	static Func<int, ValueTask<DbResult<int>>> NextResultAsync(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;

	static Func<int, ValueTask<DbOption<int>>> NextOptionAsync(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;

	static Func<ValueTask> ActionAsync(Exception ex, bool later)
		=> later
			? async () => { await Task.Yield(); throw ex; }
			: () => throw ex;

	static Func<int, ValueTask> ActionAsyncOf(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;

	static Func<Exception, ValueTask> FailureActionAsync(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;

	static Func<ValueTask<DbOption<int>>> FactoryOptionAsync(Exception ex, bool later)
		=> later
			? async () => { await Task.Yield(); throw ex; }
			: () => throw ex;

	static Func<ValueTask<DbTry<int>>> FactoryTryAsync(Exception ex, bool later)
		=> later
			? async () => { await Task.Yield(); throw ex; }
			: () => throw ex;

	static Func<ValueTask<DbResult<int>>> FactoryResultAsync(Exception ex, bool later)
		=> later
			? async () => { await Task.Yield(); throw ex; }
			: () => throw ex;
#pragma warning restore RCS1047

	static readonly InvalidOperationException Input = new("input");

	static readonly DbResult<int> ResultFive = new(5);
	static readonly DbResult<int> ResultNone = new(new None());
	static readonly DbResult<int> ResultFailed = new(Input);
	static readonly DbTry<int> TryFive = new(5);
	static readonly DbTry<int> TryFailed = new(Input);
	static readonly DbOption<int> OptionFive = new(5);
	static readonly DbOption<int> OptionNone = new(new None());

	static List<Row> Build()
	{
		List<Row> rows = [];

		void Add(string name, bool captures, Func<Mode, Exception, Task<Seen>> run, bool taskOnly = false)
			=> rows.Add(new(name, captures, false, taskOnly, run));

		// A ValueTask function: registered twice, throwing at the call and throwing after it suspended.
		void AddAsync(string name, bool captures, Func<Mode, Exception, bool, Task<Seen>> run, bool taskOnly = false)
		{
			rows.Add(new(name + " (throws before it returns)", captures, false, taskOnly, (m, ex) => run(m, ex, false)));
			rows.Add(new(name + " (throws after it suspended)", captures, true, taskOnly, (m, ex) => run(m, ex, true)));
		}

		// ---- DbResult: every operator captures, except the catch-all Catch ----

		Add("R.Then(map)", true, (m, ex) => Obs(m, ResultFive, r => r.Then(Map(ex)), t => t.Then(Map(ex))));
		Add("R.Then(next -> DbResult)", true, (m, ex) => Obs(m, ResultFive, r => r.Then(NextResult(ex)), t => t.Then(NextResult(ex))));
		Add("R.Then(next -> DbTry)", true, (m, ex) => Obs(m, ResultFive, r => r.Then(NextTry(ex)), t => t.Then(NextTry(ex))));
		Add("R.Then(next -> DbOption)", true, (m, ex) => Obs(m, ResultFive, r => r.Then(NextOption(ex)), t => t.Then(NextOption(ex))));
		AddAsync("R.Then(ValueTask map)", true, (m, ex, l) => ObsAsync(m, ResultFive, r => r.Then(MapAsync(ex, l)), t => t.Then(MapAsync(ex, l))));
		AddAsync("R.Then(ValueTask next -> DbTry)", true, (m, ex, l) => ObsAsync(m, ResultFive, r => r.Then(NextTryAsync(ex, l)), t => t.Then(NextTryAsync(ex, l))));
		AddAsync("R.Then(ValueTask next -> DbOption)", true, (m, ex, l) => ObsAsync(m, ResultFive, r => r.Then(NextOptionAsync(ex, l)), t => t.Then(NextOptionAsync(ex, l))));
		Add("R.OnSuccess", true, (m, ex) => Obs(m, ResultFive, r => r.OnSuccess(ActInt(ex)), t => t.OnSuccess(ActInt(ex))));
		Add("R.OnNone(Action)", true, (m, ex) => Obs(m, ResultNone, r => r.OnNone(Act(ex)), t => t.OnNone(Act(ex))));
		AddAsync("R.OnNone(Func<ValueTask>)", true, (m, ex, l) => ObsAsync(m, ResultNone, r => r.OnNone(ActionAsync(ex, l)), t => t.OnNone(ActionAsync(ex, l))));
		Add("R.Select", true, (m, ex) => Obs(m, new DbResult<List<int>>([1, 2]), r => r.Select(Map(ex)), t => t.Select(Map(ex))));
		Add("R.Where", true, (m, ex) => Obs(m, new DbResult<List<int>>([1, 2]), r => r.Where(_ => throw ex), t => t.Where(_ => throw ex)));
		Add("R.Select (array)", true, (m, ex) => Obs(m, new DbResult<int[]>([1, 2]), r => r.Select(Map(ex)), t => t.Select(Map(ex))));
		Add("R.Where (array)", true, (m, ex) => Obs(m, new DbResult<int[]>([1, 2]), r => r.Where(_ => throw ex), t => t.Where(_ => throw ex)));
		AddAsync("R.SelectAsync", true, (m, ex, l) => ObsAsync(m, new DbResult<List<int>>([1, 2]), r => r.SelectAsync(MapAsync(ex, l)), t => t.SelectAsync(MapAsync(ex, l))));
		AddAsync("R.WhereAsync", true, (m, ex, l) => ObsAsync(m, new DbResult<List<int>>([1, 2]), r => r.WhereAsync(WhereAsync(ex, l)), t => t.WhereAsync(WhereAsync(ex, l))));
		Add("R.OnlyIf", true, (m, ex) => Obs(m, ResultFive, r => r.OnlyIf(_ => throw ex), t => t.OnlyIf(_ => throw ex)));
		Add("R.OrElse(Func<DbResult>)", true, (m, ex) => Obs(m, ResultNone, r => r.OrElse((Func<DbResult<int>>)(() => throw ex)), t => t.OrElse((Func<DbResult<int>>)(() => throw ex))));
#pragma warning disable IDE0004 // The cast names the overload the row tests.
		Add("R.OrElse(Func<T>) gives a DbTry", true, (m, ex) => Obs(m, ResultNone, r => r.OrElse((Func<int>)(() => throw ex)), t => t.OrElse((Func<int>)(() => throw ex))));
#pragma warning restore IDE0004
		Add("R.OrElse(Func<DbTry>) gives a DbTry", true, (m, ex) => Obs(m, ResultNone, r => r.OrElse((Func<DbTry<int>>)(() => throw ex)), t => t.OrElse((Func<DbTry<int>>)(() => throw ex))));
		AddAsync("R.OrElse(Func<ValueTask<DbTry>>) gives a ValueTask of a DbTry", true, (m, ex, l) => ObsTaskOnly(m, ResultNone, t => t.OrElse(FactoryTryAsync(ex, l))), taskOnly: true);
		AddAsync("R.OrElse(Func<ValueTask<DbResult>>)", true, (m, ex, l) => ObsTaskOnly(m, ResultNone, t => t.OrElse(FactoryResultAsync(ex, l))), taskOnly: true);
#pragma warning disable IDE0004 // The cast names the overload the row tests.
		Add("R.OrElse(ex => DbResult)", true, (m, ex) => Obs(m, ResultFailed, r => r.OrElse((Func<Exception, DbResult<int>>)(_ => throw ex)), t => t.OrElse((Func<Exception, DbResult<int>>)(_ => throw ex))));
#pragma warning restore IDE0004
		Add("R.Catch<TException>(typed)", true, (m, ex) => Obs(m, ResultFailed, r => r.Catch((InvalidOperationException _) => Map(ex)(0)), t => t.Catch((InvalidOperationException _) => Map(ex)(0))));
		Add("R.OnFailure replaces the failure", true, (m, ex) => Obs(m, ResultFailed, r => r.OnFailure(ActEx(ex)), t => t.OnFailure(ActEx(ex))));
#pragma warning disable IDE0350 // The typed lambda is the call form under test: it must bind to the catch-all, not to the typed Catch.
		Add("R.Catch(catch-all) leaves the chain", false, (m, ex) => Obs(m, ResultFailed, r => r.Catch((Exception _) => Map(ex)(0)), t => t.Catch((Exception _) => Map(ex)(0))));
#pragma warning restore IDE0350

		// ---- DbTry: captures, except the catch-all Catch and Match ----

		Add("E.Then(map)", true, (m, ex) => Obs(m, TryFive, r => r.Then(Map(ex)), t => t.Then(Map(ex))));
		Add("E.Then(next -> DbTry)", true, (m, ex) => Obs(m, TryFive, r => r.Then(NextTry(ex)), t => t.Then(NextTry(ex))));
		Add("E.Then(next -> DbResult)", true, (m, ex) => Obs(m, TryFive, r => r.Then(NextResult(ex)), t => t.Then(NextResult(ex))));
		Add("E.Then(next -> DbOption)", true, (m, ex) => Obs(m, TryFive, r => r.Then(NextOption(ex)), t => t.Then(NextOption(ex))));
		AddAsync("E.Then(ValueTask map)", true, (m, ex, l) => ObsAsync(m, TryFive, r => r.Then(MapAsync(ex, l)), t => t.Then(MapAsync(ex, l))));
		AddAsync("E.Then(ValueTask next -> DbTry)", true, (m, ex, l) => ObsAsync(m, TryFive, r => r.Then(NextTryAsync(ex, l)), t => t.Then(NextTryAsync(ex, l))));
		AddAsync("E.Then(ValueTask next -> DbResult)", true, (m, ex, l) => ObsAsync(m, TryFive, r => r.Then(NextResultAsync(ex, l)), t => t.Then(NextResultAsync(ex, l))));
		Add("E.OnSuccess(Action)", true, (m, ex) => Obs(m, TryFive, r => r.OnSuccess(ActInt(ex)), t => t.OnSuccess(ActInt(ex))));
		AddAsync("E.OnSuccess(Func<ValueTask>)", true, (m, ex, l) => ObsAsync(m, TryFive, r => r.OnSuccess(ActionAsyncOf(ex, l)), t => t.OnSuccess(ActionAsyncOf(ex, l))));
		Add("E.OnFailure(Action) replaces the failure", true, (m, ex) => Obs(m, TryFailed, r => r.OnFailure(ActEx(ex)), t => t.OnFailure(ActEx(ex))));
		AddAsync("E.OnFailure(Func<ValueTask>) replaces the failure", true, (m, ex, l) => ObsAsync(m, TryFailed, r => r.OnFailure(FailureActionAsync(ex, l)), t => t.OnFailure(FailureActionAsync(ex, l))));
		Add("E.OnlyIf", true, (m, ex) => Obs(m, TryFive, r => r.OnlyIf(_ => throw ex), t => t.OnlyIf(_ => throw ex)));
		Add("E.Catch<TException>(typed)", true, (m, ex) => Obs(m, TryFailed, r => r.Catch((InvalidOperationException _) => Map(ex)(0)), t => t.Catch((InvalidOperationException _) => Map(ex)(0))));
#pragma warning disable IDE0004 // The cast names the overload the row tests.
		Add("E.OrElse(ex => DbTry)", true, (m, ex) => Obs(m, TryFailed, r => r.OrElse((Func<Exception, DbTry<int>>)(_ => throw ex)), t => t.OrElse((Func<Exception, DbTry<int>>)(_ => throw ex))));
#pragma warning restore IDE0004
		Add("E.OrElse(ex => DbResult)", true, (m, ex) => Obs(m, TryFailed, r => r.OrElse((Func<Exception, DbResult<int>>)(_ => throw ex)), t => t.OrElse((Func<Exception, DbResult<int>>)(_ => throw ex))));
		Add("E.Select", true, (m, ex) => Obs(m, new DbTry<List<int>>([1, 2]), r => r.Select(Map(ex)), t => t.Select(Map(ex))));
		Add("E.Where", true, (m, ex) => Obs(m, new DbTry<List<int>>([1, 2]), r => r.Where(_ => throw ex), t => t.Where(_ => throw ex)));
		Add("E.Select (array)", true, (m, ex) => Obs(m, new DbTry<int[]>([1, 2]), r => r.Select(Map(ex)), t => t.Select(Map(ex))));
		Add("E.Where (array)", true, (m, ex) => Obs(m, new DbTry<int[]>([1, 2]), r => r.Where(_ => throw ex), t => t.Where(_ => throw ex)));
		AddAsync("E.SelectAsync", true, (m, ex, l) => ObsAsync(m, new DbTry<List<int>>([1, 2]), r => r.SelectAsync(MapAsync(ex, l)), t => t.SelectAsync(MapAsync(ex, l))));
		AddAsync("E.WhereAsync", true, (m, ex, l) => ObsAsync(m, new DbTry<List<int>>([1, 2]), r => r.WhereAsync(WhereAsync(ex, l)), t => t.WhereAsync(WhereAsync(ex, l))));
#pragma warning disable IDE0350 // The typed lambda is the call form under test: it must bind to the catch-all, not to the typed Catch.
		Add("E.Catch(catch-all) leaves the chain", false, (m, ex) => Obs(m, TryFailed, r => r.Catch((Exception _) => Map(ex)(0)), t => t.Catch((Exception _) => Map(ex)(0))));
#pragma warning restore IDE0350
		Add("E.Match(value) leaves the chain", false, (m, ex) => Obs(m, TryFive, r => r.Match(Map(ex), _ => 0), t => t.Match(Map(ex), _ => 0)));
#pragma warning disable IDE0350 // The typed lambda is the call form under test: it must bind to the catch-all, not to the typed Catch.
		Add("E.Match(failure) leaves the chain", false, (m, ex) => Obs(m, TryFailed, r => r.Match(x => x, (Exception _) => Map(ex)(0)), t => t.Match(x => x, (Exception _) => Map(ex)(0))));
#pragma warning restore IDE0350

		// ---- DbOption: a DbOption return leaves the chain ----

		Add("N.Then(map)", false, (m, ex) => Obs(m, OptionFive, r => r.Then(Map(ex)), t => t.Then(Map(ex))));
		Add("N.Then(next -> DbOption)", false, (m, ex) => Obs(m, OptionFive, r => r.Then(NextOption(ex)), t => t.Then(NextOption(ex))));
		AddAsync("N.Then(ValueTask map)", false, (m, ex, l) => ObsAsync(m, OptionFive, r => r.Then(MapAsync(ex, l)), t => t.Then(MapAsync(ex, l))));
		AddAsync("N.Then(ValueTask next -> DbOption)", false, (m, ex, l) => ObsAsync(m, OptionFive, r => r.Then(NextOptionAsync(ex, l)), t => t.Then(NextOptionAsync(ex, l))));
		Add("N.OnSuccess(Action)", false, (m, ex) => Obs(m, OptionFive, r => r.OnSuccess(ActInt(ex)), t => t.OnSuccess(ActInt(ex))));
		AddAsync("N.OnSuccess(Func<ValueTask>)", false, (m, ex, l) => ObsAsync(m, OptionFive, r => r.OnSuccess(ActionAsyncOf(ex, l)), t => t.OnSuccess(ActionAsyncOf(ex, l))));
		Add("N.OnNone(Action)", false, (m, ex) => Obs(m, OptionNone, r => r.OnNone(Act(ex)), t => t.OnNone(Act(ex))));
		AddAsync("N.OnNone(Func<ValueTask>)", false, (m, ex, l) => ObsAsync(m, OptionNone, r => r.OnNone(ActionAsync(ex, l)), t => t.OnNone(ActionAsync(ex, l))));
		Add("N.OnlyIf", false, (m, ex) => Obs(m, OptionFive, r => r.OnlyIf(_ => throw ex), t => t.OnlyIf(_ => throw ex)));
		Add("N.OrElse(Func<DbOption>)", false, (m, ex) => Obs(m, OptionNone, r => r.OrElse((Func<DbOption<int>>)(() => throw ex)), t => t.OrElse((Func<DbOption<int>>)(() => throw ex))));
		AddAsync("N.OrElse(Func<ValueTask<DbOption>>)", false, (m, ex, l) => ObsTaskOnly(m, OptionNone, t => t.OrElse(FactoryOptionAsync(ex, l))), taskOnly: true);
		Add("N.Then(next -> DbTry) captures", true, (m, ex) => Obs(m, OptionFive, r => r.Then(NextTry(ex)), t => t.Then(NextTry(ex))));
		Add("N.Then(next -> DbResult) captures", true, (m, ex) => Obs(m, OptionFive, r => r.Then(NextResult(ex)), t => t.Then(NextResult(ex))));
		AddAsync("N.Then(ValueTask next -> DbTry) captures", true, (m, ex, l) => ObsAsync(m, OptionFive, r => r.Then(NextTryAsync(ex, l)), t => t.Then(NextTryAsync(ex, l))));
		AddAsync("N.Then(ValueTask next -> DbResult) captures", true, (m, ex, l) => ObsAsync(m, OptionFive, r => r.Then(NextResultAsync(ex, l)), t => t.Then(NextResultAsync(ex, l))));
		Add("N.OrElse(Func<DbTry>) captures", true, (m, ex) => Obs(m, OptionNone, r => r.OrElse((Func<DbTry<int>>)(() => throw ex)), t => t.OrElse((Func<DbTry<int>>)(() => throw ex))));
		Add("N.OrElse(Func<DbResult>) captures", true, (m, ex) => Obs(m, OptionNone, r => r.OrElse((Func<DbResult<int>>)(() => throw ex)), t => t.OrElse((Func<DbResult<int>>)(() => throw ex))));
		AddAsync("N.OrElse(Func<ValueTask<DbTry>>) captures", true, (m, ex, l) => ObsTaskOnly(m, OptionNone, t => t.OrElse(FactoryTryAsync(ex, l))), taskOnly: true);
		AddAsync("N.OrElse(Func<ValueTask<DbResult>>) captures", true, (m, ex, l) => ObsTaskOnly(m, OptionNone, t => t.OrElse(FactoryResultAsync(ex, l))), taskOnly: true);
#pragma warning disable IDE0004 // The cast names the overload the row tests.
		Add("N.OrElse(Func<T>) leaves the chain", false, (m, ex) => Obs(m, OptionNone, r => r.OrElse((Func<int>)(() => throw ex)), t => t.OrElse((Func<int>)(() => throw ex))));
		Add("N.Or(factory) leaves the chain", false, (m, ex) => Obs(m, OptionNone, r => r.Or((Func<int>)(() => throw ex)), t => t.Or((Func<int>)(() => throw ex))));
		Add("N.OrThrow(none) leaves the chain", false, (m, ex) => Obs(m, OptionNone, r => r.OrThrow((Func<Exception>)(() => throw ex)), t => t.OrThrow((Func<Exception>)(() => throw ex))));
		Add("N.OrThrow(state, none) leaves the chain", false, (m, ex) => Obs(m, OptionNone, r => r.OrThrow("s", (Func<string, Exception>)(_ => throw ex)), t => t.OrThrow("s", (Func<string, Exception>)(_ => throw ex))));
#pragma warning restore IDE0004
		Add("N.Match(value) leaves the chain", false, (m, ex) => Obs(m, OptionFive, r => r.Match(Map(ex), () => 0), t => t.Match(Map(ex), () => 0)));
		Add("N.Match(none) leaves the chain", false, (m, ex) => Obs(m, OptionNone, r => r.Match(x => x, () => Map(ex)(0)), t => t.Match(x => x, () => Map(ex)(0))));

		return rows;
	}

#pragma warning disable RCS1047 // Named for the async overload each one feeds; they build it and are not async themselves.
	static Func<int, ValueTask<bool>> WhereAsync(Exception ex, bool later)
		=> later
			? async _ => { await Task.Yield(); throw ex; }
			: _ => throw ex;
#pragma warning restore RCS1047

	static readonly List<Row> AllRows = Build();

	static readonly Dictionary<string, Row> ByName = AllRows.ToDictionary(static r => r.Name);

	public static TheoryData<string, Mode> Cases
	{
		get
		{
			TheoryData<string, Mode> data = [];
			foreach (Row row in AllRows)
			{
				foreach (Mode mode in new[] { Mode.Plain, Mode.Completed, Mode.Suspended })
				{
					if (!row.TaskOnly || mode != Mode.Plain)
					{
						data.Add(row.Name, mode);
					}
				}
			}

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task ADelegateThatThrows_BecomesTheFailure_OrLeavesTheChain_AsTheReturnTypeOfTheOverloadDecides(string rowName, Mode mode)
	{
		Row row = ByName[rowName];
		Exception ex = new KeyNotFoundException("thrown by the delegate");

		Seen seen = await row.Run(mode, ex);

		if (row.Captures)
		{
			Assert.True(seen.Thrown is null, $"{row.Name} [{mode}]: expected the throw to become the failure case, but it was thrown: {seen.Thrown}");
			Assert.True(ReferenceEquals(ex, seen.Failure), $"{row.Name} [{mode}]: expected the failure case to hold the exception the delegate threw.");
		}
		else
		{
			Assert.True(ReferenceEquals(ex, seen.Thrown), $"{row.Name} [{mode}]: expected the exception to leave the chain, got {seen.Thrown?.ToString() ?? "no exception"}; failure {seen.Failure}.");
			// On the result itself the exception comes straight out; on the task of a result, completed or not, the returned task carries it.
			bool atTheCall = mode == Mode.Plain && !row.Later;
			Assert.True(atTheCall == seen.AtTheCall, $"{row.Name} [{mode}]: thrown at the call {seen.AtTheCall}, expected {atTheCall}.");
		}
	}

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task ACanceledOperationCanceledException_IsNeverACase_AndIsThrownAgain_FromEveryOperatorOnEveryType(string rowName, Mode mode)
	{
		Row row = ByName[rowName];
		using CancellationTokenSource source = new();
		await source.CancelAsync();
		OperationCanceledException canceled = new(source.Token);

		Seen seen = await row.Run(mode, canceled);

		Assert.True(ReferenceEquals(canceled, seen.Thrown), $"{row.Name} [{mode}]: a canceled OperationCanceledException must be thrown again as it is, got {seen.Thrown?.ToString() ?? "no exception"}; failure {seen.Failure}.");
		Assert.Null(seen.Failure);

		// Where it comes out on a completed task: at the call from an operator that gives a DbResult or a DbTry (the 11.0.1 rule),
		// in the returned task from one that gives a DbOption or the plain value.
		if (mode != Mode.Plain)
		{
			bool atTheCall = mode == Mode.Completed && !row.Later && seen.CanHoldAFailure;
			Assert.True(atTheCall == seen.AtTheCall, $"{row.Name} [{mode}]: thrown at the call {seen.AtTheCall}, expected {atTheCall}.");
		}
	}

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task AnOperationCanceledException_OfATokenThatIsNotCanceled_FollowsTheSameRuleAsAnyException(string rowName, Mode mode)
	{
		Row row = ByName[rowName];
		using CancellationTokenSource source = new();
		OperationCanceledException notCanceled = new(source.Token);

		Seen seen = await row.Run(mode, notCanceled);

		if (row.Captures)
		{
			Assert.True(ReferenceEquals(notCanceled, seen.Failure), $"{row.Name} [{mode}]: an OperationCanceledException whose token is not canceled is an ordinary failure.");
		}
		else
		{
			Assert.True(ReferenceEquals(notCanceled, seen.Thrown), $"{row.Name} [{mode}]: expected it to leave the chain.");
		}
	}

	// ---- the two regimes on a DbOption ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnADbOption_AThrowingStepIsCaptured_WhenItReturnsADbResult_AndLeavesWhenItReturnsADbOption(Mode mode)
	{
		Exception ex = new KeyNotFoundException("step");
		Func<int, DbOption<int>> returnsOption = NextOption(ex);
		Func<int, DbResult<int>> returnsResult = NextResult(ex);

		Observed<DbOption<int>> asOption = await Rx.Observe(mode, OptionFive, r => r.Then(returnsOption), t => t.Then(returnsOption));
		Observed<DbResult<int>> asResult = await Rx.Observe(mode, OptionFive, r => r.Then(returnsResult), t => t.Then(returnsResult));

		Rx.AssertLeft(mode, asOption, ex);
		Rx.AssertCaptured(asResult, ex);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrThrow_OnANoneDbOption_ThrowsTheShippedMessage(Mode mode)
	{
		InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Rx.Run(mode, OptionNone, static r => r.OrThrow(), static t => t.OrThrow()));
		InvalidOperationException shipped = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Rx.Run(mode, ResultNone, static r => r.OrThrow(), static t => t.OrThrow()));

		Assert.Equal(shipped.Message, ex.Message);
		Assert.Equal(UnionMessagesText.None, ex.Message);
	}

	// ---- a throw that leaves keeps its original stack and is the same object ----

	[Fact]
	public static void ACatchAll_OnADbResult_NoLongerCapturesAThrowingHandler_ItThrowsOutOfTheChain()
	{
		Exception boom = new KeyNotFoundException("handler");

#pragma warning disable IDE0350 // The typed lambda is the call form under test.
		KeyNotFoundException thrown = Assert.Throws<KeyNotFoundException>(
			() => ResultFailed.Catch((Exception _) => Map(boom)(0)));
#pragma warning restore IDE0350

		Assert.Same(boom, thrown);
	}
}

/// <summary>The text of the shipped message for a None that an OrThrow cannot return.</summary>
file static class UnionMessagesText
{
	public const string None
		= "The query returned no row. Use OrDefault or Or to accept that, or Match to handle it.";
}
