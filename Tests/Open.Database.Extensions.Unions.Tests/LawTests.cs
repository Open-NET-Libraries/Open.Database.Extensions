namespace Open.Database.Extensions.Unions.Tests;

// The laws a user relies on when chaining, in the shapes users write (inferred type arguments, plain functions, functions that return a result or a ValueTask),
// on a result and on the task of one (completed and suspended), in every state. Results are compared with ==: the same case, equal values,
// the same exception object for a failure, and a never-assigned result against another by its state.
[ExcludeFromCodeCoverage]
public static class LawTests
{
	static readonly InvalidOperationException Boom = new("boom");

	// One of each: three values (so a function can answer each case), no row, a failure, never assigned.
	static DbResult<int>[] States
		=> [new(1), new(4), new(5), new(new None()), new(Boom), default];

	static bool IsValue(DbResult<int> state) => state.IsSuccess;

	// A function that returns a result and answers every case from the value.
	static DbResult<int> F(int x)
		=> x switch
		{
			1 => new DbResult<int>(new None()),
			4 => new DbResult<int>(new InvalidOperationException("f")),
			_ => new DbResult<int>(x + 1),
		};

	static DbResult<int> G(int x)
		=> x % 2 == 0
			? new DbResult<int>(x * 2)
			: new DbResult<int>(new None());

	// ---- Then ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_RightIdentity_AResultReturningFunctionThatWrapsTheValue_GivesTheSameResult(Mode mode)
	{
		foreach (DbResult<int> state in States)
		{
			DbResult<int> wrapped = await Modes.Run(mode, state, static r => r.Then(static x => new DbResult<int>(x)), static t => t.Then(static x => new DbResult<int>(x)));
			DbResult<int> plain = await Modes.Run(mode, state, static r => r.Then(static x => x), static t => t.Then(static x => x));

			Assert.True(wrapped == state, $"result-returning identity, {state}");
			Assert.True(plain == state, $"plain identity, {state}");
		}
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_LeftIdentity_OnAValue_IsTheFunctionsOwnResult(Mode mode)
	{
		foreach (int x in new[] { 1, 4, 5 })
		{
			var value = new DbResult<int>(x);

			// A function that returns a result; the same Boom-free comparison: a failure compares by object, so compare the case and the text.
			DbResult<int> viaResult = await Modes.Run(mode, value, static r => r.Then(F), static t => t.Then(F));
			DbResult<int> expected = F(x);

			Assert.Equal(expected.IsSuccess, viaResult.IsSuccess);
			Assert.Equal(expected.IsNone, viaResult.IsNone);
			Assert.Equal(expected.Error?.Message, viaResult.Error?.Message);
			Assert.Equal(expected.IsSuccess ? expected.OrThrow() : 0, viaResult.IsSuccess ? viaResult.OrThrow() : 0);

			// A function that returns a plain value gives the value, wrapped.
			DbResult<int> viaValue = await Modes.Run(mode, value, static r => r.Then(static v => v + 1), static t => t.Then(static v => v + 1));
			Assert.True(viaValue == new DbResult<int>(x + 1));

			// A function that returns a ValueTask of a result, awaited, gives the same.
			DbResult<int> viaTask = await Modes.RunAsync(mode, value, static r => r.Then(static v => new ValueTask<DbResult<int>>(F(v))), static t => t.Then(static v => new ValueTask<DbResult<int>>(F(v))));
			Assert.Equal(expected.IsSuccess, viaTask.IsSuccess);
			Assert.Equal(expected.IsNone, viaTask.IsNone);
			Assert.Equal(expected.Error?.Message, viaTask.Error?.Message);
		}
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_IsAssociative(Mode mode)
	{
		foreach (DbResult<int> state in States)
		{
			DbResult<int> chained = await Modes.Run(mode, state, static r => r.Then(F).Then(G), static t => t.Then(F).Then(G));
			DbResult<int> nested = await Modes.Run(mode, state, static r => r.Then(static x => F(x).Then(G)), static t => t.Then(static x => F(x).Then(G)));

			Assert.Equal(chained.IsSuccess, nested.IsSuccess);
			Assert.Equal(chained.IsNone, nested.IsNone);
			Assert.Equal(chained.Error?.Message, nested.Error?.Message);
			Assert.Equal(chained.IsSuccess ? chained.OrThrow() : 0, nested.IsSuccess ? nested.OrThrow() : 0);
		}
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_OnNoRow_AFailureAndNeverAssigned_PassesThrough_WithoutCallingTheFunction_AndKeepsTheSameException(Mode mode)
	{
		foreach (DbResult<int> state in States.Where(static s => !IsValue(s)))
		{
			int calls = 0;
			DbResult<int> F(int x) { calls++; return new DbResult<int>(x); }
			long G(int x) { calls++; return x; }

			Func<int, DbResult<int>> f = F;
			Func<int, long> g = G;

			DbResult<int> viaResult = await Modes.Run(mode, state, r => r.Then(f), t => t.Then(f));
			DbResult<long> viaValue = await Modes.Run(mode, state, r => r.Then(g), t => t.Then(g));

			Assert.Equal(0, calls);
			Assert.True(viaResult == state);
			Assert.Equal(state.IsNone, viaValue.IsNone);
			Assert.Equal(state.IsFailure, viaValue.IsFailure);

			if (state.Error == Boom)
			{
				Assert.Same(Boom, viaValue.Error);
			}
		}
	}

	// ---- OnlyIf, OnSuccess, OrElse ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnlyIf_OfAlwaysTrue_IsTheIdentity_AndOfAlwaysFalse_GivesNoRowForAValue(Mode mode)
	{
		foreach (DbResult<int> state in States)
		{
			DbResult<int> kept = await Modes.Run(mode, state, static r => r.OnlyIf(static x => true), static t => t.OnlyIf(static x => true));
			DbResult<int> dropped = await Modes.Run(mode, state, static r => r.OnlyIf(static x => false), static t => t.OnlyIf(static x => false));

			Assert.True(kept == state);
			Assert.True(IsValue(state) ? dropped.IsNone : dropped == state);
		}
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_AndOnFailure_LeaveTheResultAsItWas_InEveryState(Mode mode)
	{
		foreach (DbResult<int> state in States)
		{
			DbResult<int> done = await Modes.Run(mode, state, static r => r.OnSuccess(static x => { }), static t => t.OnSuccess(static x => { }));
			DbResult<int> failed = await Modes.Run(mode, state, static r => r.OnFailure(static ex => { }), static t => t.OnFailure(static ex => { }));

			Assert.True(done == state);
			Assert.True(failed == state);
		}
	}

	// ---- the items of a list or an array ----

	static void SameItems<T>(DbResult<List<T>> expected, DbResult<List<T>> actual)
	{
		if (expected.TryGetValue(out List<T>? items))
		{
			Assert.True(actual.TryGetValue(out List<T>? got));
			Assert.Equal(items, got);
		}
		else
		{
			Assert.True(expected == actual);
		}
	}

	static DbResult<List<int>>[] ListStates
		=> [new(new List<int> { 1, 2, 3, 4 }), new(new List<int>()), new(new None()), new(Boom), default];

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Select_OfTheIdentity_GivesAnEqualList_AndComposes(Mode mode)
	{
		static int F(int x) => x + 1;
		static long G(int x) => x * 3L;

		Func<int, int> f = F;
		Func<int, long> g = G;

		foreach (DbResult<List<int>> state in ListStates)
		{
			DbResult<List<int>> identity = await Modes.Run(mode, state, static r => r.Select(static x => x), static t => t.Select(static x => x));
			DbResult<List<long>> twice = await Modes.Run(mode, state, r => r.Select(f).Select(g), t => t.Select(f).Select(g));
			DbResult<List<long>> once = await Modes.Run(mode, state, r => r.Select(x => g(f(x))), t => t.Select(x => g(f(x))));

			SameItems(state, identity);

			if (once.TryGetValue(out List<long>? expected))
			{
				Assert.True(twice.TryGetValue(out List<long>? got));
				Assert.Equal(expected, got);
			}
			else
			{
				Assert.Equal(once.IsNone, twice.IsNone);
				Assert.Equal(once.Error?.Message, twice.Error?.Message);
			}
		}
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Where_OfAlwaysTrue_IsTheIdentity_AndOfAlwaysFalse_IsEmpty_ForAList(Mode mode)
	{
		foreach (DbResult<List<int>> state in ListStates)
		{
			DbResult<List<int>> kept = await Modes.Run(mode, state, static r => r.Where(static x => true), static t => t.Where(static x => true));
			DbResult<List<int>> dropped = await Modes.Run(mode, state, static r => r.Where(static x => false), static t => t.Where(static x => false));

			SameItems(state, kept);

			if (state.IsSuccess)
			{
				Assert.True(dropped.IsSuccess);
				Assert.Empty(dropped.OrThrow());
			}
			else
			{
				Assert.True(dropped == state);
			}
		}
	}
}
