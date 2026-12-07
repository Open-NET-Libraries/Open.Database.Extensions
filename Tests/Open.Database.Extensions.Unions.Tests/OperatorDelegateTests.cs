#pragma warning disable CA2012 // A guard test discards the task of a call that throws at the call.

namespace Open.Database.Extensions.Unions.Tests;

// What an operator does with what its delegate throws, and what it does with a delegate that is missing, over operator x mode tables.
[ExcludeFromCodeCoverage]
public static class OperatorDelegateTests
{
	static readonly InvalidOperationException Original = new("original");

	sealed record Op(
		string Name,
		DbResult<int> Input,
		bool HasPlain,
		bool CompletesAtOnce,
		Func<Action, Func<DbResult<int>, DbResult<int>>>? Plain,
		Func<Action, Func<ValueTask<DbResult<int>>, ValueTask<DbResult<int>>>> Task);

	static DbResult<int> Value => new(1);

	static DbResult<int> Failed => new(Original);

	static DbResult<int> NoneResult => new(new None());

	// Typed delegates: the throw happens inside the delegate the operator runs.
	static Func<int, int> Map(Action t) => x => { t(); return x; };

	static Func<int, DbResult<int>> Next(Action t) => x => { t(); return new DbResult<int>(x); };

	static Func<int, ValueTask<DbResult<int>>> NextAsync(Action t) => x => { t(); return new(new DbResult<int>(x)); };

	static Func<int, ValueTask<DbResult<int>>> NextAwaited(Action t)
		=> async x =>
		{
			await Task.Yield();
			t();
			return new DbResult<int>(x);
		};

	static Func<int, bool> Test(Action t) => x => { t(); return true; };

	static Func<Exception, int> Recover(Action t) => ex => { t(); return 0; };

	static Action<int> Do(Action t) => x => t();

	static Action<string, int> DoWith(Action t) => (s, x) => t();

	static Action<Exception> Fail(Action t) => ex => t();

	static Action<string, Exception> FailWith(Action t) => (s, ex) => t();

	static Func<DbResult<int>> Else(Action t) => () => { t(); return new DbResult<int>(2); };

	static Func<ValueTask<DbResult<int>>> ElseAsync(Action t) => () => { t(); return new(new DbResult<int>(2)); };

	static Func<ValueTask<DbResult<int>>> ElseAwaited(Action t)
		=> async () =>
		{
			await Task.Yield();
			t();
			return new DbResult<int>(2);
		};

	static readonly Op[] Ops =
	[
		new("Then(map)", Value, true, true, t => r => r.Then(Map(t)), t => r => r.Then(Map(t))),
		new("Then(next)", Value, true, true, t => r => r.Then(Next(t)), t => r => r.Then(Next(t))),
		new("Then(async next)", Value, false, false, null, t => r => r.Then(NextAsync(t))),
		new("Then(async next, awaited)", Value, false, false, null, t => r => r.Then(NextAwaited(t))),
		new("OnlyIf", Value, true, true, t => r => r.OnlyIf(Test(t)), t => r => r.OnlyIf(Test(t))),
		new("Catch", Failed, true, true, t => r => r.Catch(Recover(t)), t => r => r.Catch(Recover(t))),
		new("Catch<TException>", Failed, true, true, t => r => r.Catch<int, Exception>(Recover(t)), t => r => r.Catch<int, Exception>(Recover(t))),
		new("OnSuccess", Value, true, true, t => r => r.OnSuccess(Do(t)), t => r => r.OnSuccess(Do(t))),
		new("OnSuccess(state)", Value, true, true, t => r => r.OnSuccess("s", DoWith(t)), t => r => r.OnSuccess("s", DoWith(t))),
		new("OnFailure", Failed, true, true, t => r => r.OnFailure(Fail(t)), t => r => r.OnFailure(Fail(t))),
		new("OnFailure(state)", Failed, true, true, t => r => r.OnFailure("s", FailWith(t)), t => r => r.OnFailure("s", FailWith(t))),
		new("OrElse", NoneResult, true, true, t => r => r.OrElse(Else(t)), t => r => r.OrElse(Else(t))),
		new("OrElse(async)", NoneResult, false, false, null, t => r => r.OrElse(ElseAsync(t))),
		new("OrElse(async, awaited)", NoneResult, false, false, null, t => r => r.OrElse(ElseAwaited(t))),
	];

	static Op Get(string name)
		=> Ops.Single(o => o.Name == name);

	public static TheoryData<string, Mode> Cases
	{
		get
		{
			TheoryData<string, Mode> data = [];
			foreach (Op op in Ops)
			{
				foreach (Mode mode in Enum.GetValues<Mode>())
				{
					if (mode != Mode.Plain || op.HasPlain)
					{
						data.Add(op.Name, mode);
					}
				}
			}

			return data;
		}
	}

	static Task<DbResult<int>> Run(Op op, Mode mode, Action thrower)
		=> Modes.Run(
			mode,
			op.Input,
			op.Plain is { } plain
				? plain(thrower)
				: static _ => throw new NotSupportedException("This operator has no plain form."),
			op.Task(thrower),
			op.CompletesAtOnce);

	// ---- a throw ----

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task AThrow_BecomesTheFailureCase(string name, Mode mode)
	{
		InvalidOperationException boom = new("boom");

		DbResult<int> result = await Run(Get(name), mode, () => throw boom);

		Assert.True(result.IsFailure);
		Assert.Same(boom, result.Error);
	}

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task AThrow_InOnFailureOrCatch_ReplacesTheOriginalFailure(string name, Mode mode)
	{
		Op op = Get(name);
		if (op.Input.IsSuccess || op.Input.IsNone)
		{
			return;
		}

		InvalidOperationException boom = new("boom");

		DbResult<int> result = await Run(op, mode, () => throw boom);

		Assert.Same(boom, result.Error);
		Assert.NotSame(Original, result.Error);
	}

	// ---- an OperationCanceledException ----

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task ACanceledOperationCanceledException_WithItsOwnCanceledToken_IsRethrown(string name, Mode mode)
	{
		using CancellationTokenSource cts = new();
		cts.Cancel();
		OperationCanceledException canceled = new(cts.Token);

		OperationCanceledException thrown = await Assert.ThrowsAsync<OperationCanceledException>(
			() => Run(Get(name), mode, () => throw canceled));

		Assert.Same(canceled, thrown);
	}

	[Theory]
	[MemberData(nameof(Cases))]
	public static async Task AnOperationCanceledException_WithALiveOrNoToken_IsAFailure_AndCatchCatchesIt(string name, Mode mode)
	{
		using CancellationTokenSource live = new();
		OperationCanceledException[] timeouts =
		[
			new("timed out"),
			new(live.Token),
			new("timed out", Original, live.Token),
		];

		foreach (OperationCanceledException timeout in timeouts)
		{
			DbResult<int> result = await Run(Get(name), mode, () => throw timeout);

			Assert.True(result.IsFailure);
			Assert.Same(timeout, result.Error);
			Assert.Equal(5, result.Catch(static _ => 5).OrThrow());
		}
	}

	// ---- a terminal run inside a delegate ----

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task ATerminalWithACanceledToken_InsideOrElse_MakesTheChainThrow(Mode mode)
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		using CancellationTokenSource cts = new();
		cts.Cancel();
		CancellationToken canceled = cts.Token;

		OperationCanceledException thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			() => Modes.Run(
				mode,
				new DbResult<Post>(new None()),
				static r => r,
				t => t.OrElse(() => posts.ById(1).Try().SingleAsync(canceled)),
				completesAtOnce: false));

		Assert.Equal(canceled, thrown.CancellationToken);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task ATerminalWithALiveToken_InsideOrElse_RunsAndItsResultIsTheResult(Mode mode)
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken ct = TestContext.Current.CancellationToken;

		DbResult<Post> result = await Modes.Run(
			mode,
			new DbResult<Post>(new None()),
			static r => r,
			t => t.OrElse(() => posts.ById(2).Try().SingleAsync(ct)),
			completesAtOnce: false);

		Assert.Equal(2, result.OrThrow().Id);
	}

	// ---- a missing delegate ----

	static void Refused(string param, Action call)
	{
		ArgumentNullException ex = Assert.Throws<ArgumentNullException>(call);

		Assert.Equal(param, ex.ParamName);
		Assert.StartsWith($"The {param} is missing. ", ex.Message);
	}

	[Fact]
	public static void AMissingDelegate_OnAResult_IsRefusedAtTheCall()
	{
		DbResult<int> r = Value;

		Refused("map", () => r.Then((Func<int, int>)null!));
		Refused("next", () => r.Then((Func<int, DbResult<int>>)null!));
		Refused("test", () => r.OnlyIf(null!));
		Refused("recover", () => r.Catch((Func<Exception, int>)null!));
		Refused("recover", () => r.Catch<int, InvalidOperationException>(null!));
		Refused("action", () => r.OnSuccess((Action<int>)null!));
		Refused("action", () => r.OnSuccess("s", (Action<string, int>)null!));
		Refused("action", () => r.OnFailure((Action<Exception>)null!));
		Refused("action", () => r.OnFailure("s", (Action<string, Exception>)null!));
		Refused("next", () => r.OrElse((Func<DbResult<int>>)null!));
	}

	[Fact]
	public static void AMissingDelegate_OnATask_IsRefusedAtTheCall()
	{
		ValueTask<DbResult<int>> t = new(Value);

		Refused("map", () => t.Then((Func<int, int>)null!));
		Refused("next", () => t.Then((Func<int, DbResult<int>>)null!));
		Refused("next", () => t.Then((Func<int, ValueTask<DbResult<int>>>)null!));
		Refused("test", () => t.OnlyIf(null!));
		Refused("recover", () => t.Catch((Func<Exception, int>)null!));
		Refused("recover", () => t.Catch<int, InvalidOperationException>(null!));
		Refused("action", () => t.OnSuccess((Action<int>)null!));
		Refused("action", () => t.OnSuccess("s", (Action<string, int>)null!));
		Refused("action", () => t.OnFailure((Action<Exception>)null!));
		Refused("action", () => t.OnFailure("s", (Action<string, Exception>)null!));
		Refused("next", () => t.OrElse((Func<DbResult<int>>)null!));
		Refused("next", () => t.OrElse((Func<ValueTask<DbResult<int>>>)null!));
	}

	[Fact]
	public static void AMissingDelegate_InACollapse_IsRefusedAtTheCall()
	{
		DbResult<int> r = Value;
		ValueTask<DbResult<int>> t = new(Value);

		Refused("fallback", () => r.Or((Func<int>)null!));
		Refused("fallback", () => t.Or((Func<int>)null!));
		Refused("value", () => r.Match((Func<int, string>)null!, static () => "n"));
		Refused("none", () => r.Match(static x => "v", (Func<string>)null!));
		Refused("value", () => t.Match((Func<int, string>)null!, static () => "n"));
		Refused("none", () => t.Match(static x => "v", (Func<string>)null!));
		Refused("value", () => r.Match((Func<int, string>)null!, static () => "n", static ex => "f"));
		Refused("none", () => r.Match(static x => "v", (Func<string>)null!, static ex => "f"));
		Refused("failure", () => r.Match(static x => "v", static () => "n", (Func<Exception, string>)null!));
		Refused("value", () => t.Match((Func<int, string>)null!, static () => "n", static ex => "f"));
		Refused("none", () => t.Match(static x => "v", (Func<string>)null!, static ex => "f"));
		Refused("failure", () => t.Match(static x => "v", static () => "n", (Func<Exception, string>)null!));
	}

	[Fact]
	public static void AMissingDelegate_InSelectAndWhere_IsRefusedAtTheCall()
	{
		DbResult<List<int>> list = new(new List<int> { 1 });
		DbResult<int[]> array = new([1]);
		ValueTask<DbResult<List<int>>> listTask = new(list);
		ValueTask<DbResult<int[]>> arrayTask = new(array);

		Refused("map", () => list.Select((Func<int, string>)null!));
		Refused("test", () => list.Where(null!));
		Refused("map", () => array.Select((Func<int, string>)null!));
		Refused("test", () => array.Where(null!));
		Refused("map", () => listTask.Select((Func<int, string>)null!));
		Refused("test", () => listTask.Where(null!));
		Refused("map", () => arrayTask.Select((Func<int, string>)null!));
		Refused("test", () => arrayTask.Where(null!));
	}

	[Fact]
	public static void AMissingDelegate_IsRefused_EvenWhenTheResultIsAFailure_OrNone()
	{
		// The guard comes first: a missing delegate is a mistake in the code, not a case of the result.
		Refused("map", () => Failed.Then((Func<int, int>)null!));
		Refused("map", () => NoneResult.Then((Func<int, int>)null!));
		Refused("map", () => default(DbResult<int>).Then((Func<int, int>)null!));
		Refused("recover", () => Value.Catch((Func<Exception, int>)null!));
		Refused("next", () => Value.OrElse((Func<DbResult<int>>)null!));
	}
}
