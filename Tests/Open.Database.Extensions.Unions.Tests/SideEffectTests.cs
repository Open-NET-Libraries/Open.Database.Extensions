namespace Open.Database.Extensions.Unions.Tests;

// OnSuccess, OnFailure (each with and without a state) and OrElse (both delegate forms), on a result and on the task of one.
[ExcludeFromCodeCoverage]
public static class SideEffectTests
{
	static readonly InvalidOperationException Boom = new("x");

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	// A reference-type state: a logger, in the use this exists for.
	sealed class Log
	{
		public List<string> Lines { get; } = [];
	}

	// ---- OnSuccess ----

	static Task<DbResult<T>> OnSuccess<T>(Mode mode, DbResult<T> input, Action<T> action)
		=> Modes.Run(mode, input, r => r.OnSuccess(action), t => t.OnSuccess(action));

	static Task<DbResult<T>> OnSuccess<T, TState>(Mode mode, DbResult<T> input, TState state, Action<TState, T> action)
		=> Modes.Run(mode, input, r => r.OnSuccess(state, action), t => t.OnSuccess(state, action));

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_RunsOnceWithTheValue_AndTheResultComesOutUnchanged(Mode mode)
	{
		List<int> seen = [];
		var input = new DbResult<int>(5);

		DbResult<int> result = await OnSuccess(mode, input, seen.Add);

		Assert.Equal([5], seen);
		Assert.Equal(5, result.OrThrow());
		Assert.True(result.IsSuccess);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_AFoundNull_GivesTheActionNull(Mode mode)
	{
		int calls = 0;
		string? seen = "unset";

		DbResult<string?> result = await OnSuccess(mode, new DbResult<string?>((string?)null), text =>
		{
			calls++;
			seen = text;
		});

		Assert.Equal(1, calls);
		Assert.Null(seen);
		Assert.True(result.IsSuccess);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_DoesNotRun_OnNone_AFailure_OrAnUnassignedResult(Mode mode)
	{
		int calls = 0;

		DbResult<int> none = await OnSuccess(mode, new DbResult<int>(new None()), _ => calls++);
		DbResult<int> failure = await OnSuccess(mode, new DbResult<int>(Boom), _ => calls++);
		DbResult<int> unassigned = await OnSuccess<int>(mode, default, _ => calls++);

		Assert.Equal(0, calls);
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.True(unassigned.IsFailure);
		Assert.Equal(NeverAssigned, unassigned.Error!.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_GetsTheStateAndTheValue_Once_AndTheResultIsUnchanged(Mode mode)
	{
		Log log = new();

		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), log, static (log, x) => log.Lines.Add($"value {x}"));

		Assert.Equal(["value 5"], log.Lines);
		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_AFoundNull_GivesTheActionNull(Mode mode)
	{
		Log log = new();

		DbResult<string?> result = await OnSuccess(
			mode,
			new DbResult<string?>((string?)null),
			log,
			static (log, text) => log.Lines.Add(text ?? "null"));

		Assert.Equal(["null"], log.Lines);
		Assert.True(result.IsSuccess);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_DoesNotRun_OnNone_AFailure_OrADefaultResult(Mode mode)
	{
		Log log = new();

		await OnSuccess(mode, new DbResult<int>(new None()), log, static (log, _) => log.Lines.Add("none"));
		await OnSuccess(mode, new DbResult<int>(Boom), log, static (log, _) => log.Lines.Add("failure"));
		await OnSuccess(mode, default(DbResult<int>), log, static (log, _) => log.Lines.Add("default"));

		Assert.Empty(log.Lines);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_ANullState_IsPassedOn(Mode mode)
	{
		bool called = false;
		string? seen = "unset";

		await OnSuccess<int, string?>(mode, new DbResult<int>(1), null, (state, _) =>
		{
			called = true;
			seen = state;
		});

		Assert.True(called);
		Assert.Null(seen);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_AValueTypeState_IsPassedAsItIs(Mode mode)
	{
		int seen = 0;

		await OnSuccess(mode, new DbResult<int>(1), 42, (state, x) => seen = state + x);

		Assert.Equal(43, seen);
	}

	// ---- OnFailure ----

	static Task<DbResult<T>> OnFailure<T>(Mode mode, DbResult<T> input, Action<Exception> action)
		=> Modes.Run(mode, input, r => r.OnFailure(action), t => t.OnFailure(action));

	static Task<DbResult<T>> OnFailure<T, TState>(Mode mode, DbResult<T> input, TState state, Action<TState, Exception> action)
		=> Modes.Run(mode, input, r => r.OnFailure(state, action), t => t.OnFailure(state, action));

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_RunsOnceWithTheException_AndTheResultIsUnchanged(Mode mode)
	{
		List<Exception> seen = [];

		DbResult<int> result = await OnFailure(mode, new DbResult<int>(Boom), seen.Add);

		Exception only = Assert.Single(seen);
		Assert.Same(Boom, only);
		Assert.Same(Boom, result.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_ADefaultResult_GetsTheNeverAssignedException(Mode mode)
	{
		List<Exception> seen = [];

		DbResult<int> result = await OnFailure(mode, default(DbResult<int>), seen.Add);

		Exception only = Assert.Single(seen);
		Assert.IsType<InvalidOperationException>(only);
		Assert.Equal(NeverAssigned, only.Message);
		Assert.True(result.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_DoesNotRun_OnAValueOrNone(Mode mode)
	{
		int calls = 0;

		DbResult<int> value = await OnFailure(mode, new DbResult<int>(1), _ => calls++);
		DbResult<int> none = await OnFailure(mode, new DbResult<int>(new None()), _ => calls++);
		DbResult<string?> found = await OnFailure(mode, new DbResult<string?>((string?)null), _ => calls++);

		Assert.Equal(0, calls);
		Assert.Equal(1, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.True(found.IsSuccess);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_AFollowingCatchAndSwitch_SeeTheSameExceptionObject(Mode mode)
	{
		Exception? inAction = null;
		Exception? inCatch = null;

		DbResult<int> result = await OnFailure(mode, new DbResult<int>(Boom), ex => inAction = ex);
		_ = result.Catch(ex =>
		{
			inCatch = ex;
			return 0;
		});
		Exception? inSwitch = result switch
		{
			int => null,
			None => null,
			Exception ex => ex,
		};

		Assert.Same(Boom, inAction);
		Assert.Same(Boom, inCatch);
		Assert.Same(Boom, inSwitch);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailureWithState_GetsTheStateAndTheException_Once(Mode mode)
	{
		Log log = new();

		DbResult<int> failure = await OnFailure(mode, new DbResult<int>(Boom), log, static (log, ex) => log.Lines.Add(ex.Message));
		DbResult<int> unassigned = await OnFailure(mode, default(DbResult<int>), log, static (log, ex) => log.Lines.Add(ex.Message));

		Assert.Equal(["x", NeverAssigned], log.Lines);
		Assert.Same(Boom, failure.Error);
		Assert.True(unassigned.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailureWithState_DoesNotRun_OnAValueOrNone(Mode mode)
	{
		Log log = new();

		DbResult<int> value = await OnFailure(mode, new DbResult<int>(1), log, static (log, _) => log.Lines.Add("value"));
		DbResult<int> none = await OnFailure(mode, new DbResult<int>(new None()), log, static (log, _) => log.Lines.Add("none"));

		Assert.Empty(log.Lines);
		Assert.Equal(1, value.OrThrow());
		Assert.True(none.IsNone);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailureWithState_ANullState_IsPassedOn(Mode mode)
	{
		bool called = false;
		string? seen = "unset";

		await OnFailure<int, string?>(mode, new DbResult<int>(Boom), null, (state, _) =>
		{
			called = true;
			seen = state;
		});

		Assert.True(called);
		Assert.Null(seen);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailureWithState_AValueTypeState_IsPassedAsItIs(Mode mode)
	{
		int seen = 0;

		await OnFailure(mode, new DbResult<int>(Boom), 41, (state, _) => seen = state + 1);

		Assert.Equal(42, seen);
	}

	// ---- OrElse ----

	static Task<DbResult<T>> OrElse<T>(Mode mode, DbResult<T> input, Func<DbResult<T>> next)
		=> Modes.Run(mode, input, r => r.OrElse(next), t => t.OrElse(next));

	static Task<DbResult<T>> OrElseAsync<T>(Mode mode, DbResult<T> input, Func<ValueTask<DbResult<T>>> next)
		=> Modes.Run(
			mode,
			input,
			static _ => throw new NotSupportedException("A result has no async OrElse."),
			t => t.OrElse(next),
			completesAtOnce: false);

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrElse_OnNone_TheDelegateRuns_AndItsResultIsTheResult(Mode mode)
	{
		DbResult<int> value = await OrElse(mode, new DbResult<int>(new None()), static () => new DbResult<int>(7));
		DbResult<int> none = await OrElse(mode, new DbResult<int>(new None()), static () => new DbResult<int>(new None()));
		DbResult<int> failure = await OrElse(mode, new DbResult<int>(new None()), static () => new DbResult<int>(Boom));

		Assert.Equal(7, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrElse_OnAValueOrAFailure_TheDelegateDoesNotRun_AndTheInputPassesOn(Mode mode)
	{
		int calls = 0;

		DbResult<int> value = await OrElse(mode, new DbResult<int>(1), () => { calls++; return new DbResult<int>(2); });
		DbResult<int> failure = await OrElse(mode, new DbResult<int>(Boom), () => { calls++; return new DbResult<int>(2); });
		DbResult<int> unassigned = await OrElse(mode, default, () => { calls++; return new DbResult<int>(2); });
		DbResult<string?> found = await OrElse(mode, new DbResult<string?>((string?)null), () => { calls++; return new DbResult<string?>("x"); });

		Assert.Equal(0, calls);
		Assert.Equal(1, value.OrThrow());
		Assert.Same(Boom, failure.Error);
		Assert.True(unassigned.IsFailure);
		Assert.True(found.IsSuccess);
		Assert.Null(found.OrDefault());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrElse_ALambdaThatReturnsAPlainValueOrNone_FitsThroughTheUnionsConversion(Mode mode)
	{
		DbResult<int> plain = await OrElse(mode, new DbResult<int>(new None()), static () => 5);
		DbResult<int> none = await OrElse(mode, new DbResult<int>(new None()), static () => new None());

		Assert.Equal(5, plain.OrThrow());
		Assert.True(none.IsNone);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrElse_OfTwo_TheSecondRunsOnlyWhenTheFirstAlsoGaveNone(Mode mode)
	{
		int secondRuns = 0;

		DbResult<int> viaFirst = await Modes.Run(
			mode,
			new DbResult<int>(new None()),
			r => r.OrElse(static () => new DbResult<int>(1)).OrElse(() => { secondRuns++; return new DbResult<int>(2); }),
			t => t.OrElse(static () => new DbResult<int>(1)).OrElse(() => { secondRuns++; return new DbResult<int>(2); }));
		DbResult<int> viaSecond = await Modes.Run(
			mode,
			new DbResult<int>(new None()),
			r => r.OrElse(static () => new None()).OrElse(() => { secondRuns++; return 2; }),
			t => t.OrElse(static () => new None()).OrElse(() => { secondRuns++; return 2; }));

		Assert.Equal(1, viaFirst.OrThrow());
		Assert.Equal(2, viaSecond.OrThrow());
		Assert.Equal(1, secondRuns);
	}

	public static TheoryData<Mode, bool> TasksAndSuspendedNext
		=> ThenTests.TasksAndSuspendedNext;

	[Theory]
	[MemberData(nameof(TasksAndSuspendedNext))]
	public static async Task OrElseAsync_OnNone_TheDelegatesTaskGivesTheResult(Mode mode, bool nextSuspends)
	{
		ValueTask<DbResult<int>> Step(DbResult<int> result)
			=> Modes.Of(nextSuspends ? Mode.Suspended : Mode.Completed, result);

		DbResult<int> value = await OrElseAsync(mode, new DbResult<int>(new None()), () => Step(new DbResult<int>(7)));
		DbResult<int> none = await OrElseAsync(mode, new DbResult<int>(new None()), () => Step(new DbResult<int>(new None())));
		DbResult<int> failure = await OrElseAsync(mode, new DbResult<int>(new None()), () => Step(new DbResult<int>(Boom)));

		Assert.Equal(7, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task OrElseAsync_OnAValueOrAFailure_TheDelegateDoesNotRun(Mode mode)
	{
		int calls = 0;

		DbResult<int> value = await OrElseAsync(mode, new DbResult<int>(1), () => { calls++; return new(new DbResult<int>(2)); });
		DbResult<int> failure = await OrElseAsync(mode, new DbResult<int>(Boom), () => { calls++; return new(new DbResult<int>(2)); });

		Assert.Equal(0, calls);
		Assert.Equal(1, value.OrThrow());
		Assert.Same(Boom, failure.Error);
	}

	[Fact]
	public static async Task OrElseAsync_ASecondQuery_RunsOnlyAfterNone_NotAfterAFailure()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		PostCommands broken = new(BlogDatabase.Broken);
		CancellationToken ct = TestContext.Current.CancellationToken;
		int fallbacks = 0;

		DbResult<Post> found = await posts.ById(99)
			.Try().SingleAsync(ct)
			.OrElse(() =>
			{
				fallbacks++;
				return posts.ById(1).Try().SingleAsync(ct);
			});
		DbResult<Post> failed = await broken.ById(99)
			.Try().SingleAsync(ct)
			.OrElse(() =>
			{
				fallbacks++;
				return posts.ById(1).Try().SingleAsync(ct);
			});

		Assert.Equal(1, found.OrThrow().Id);
		Assert.True(failed.IsFailure);
		Assert.Equal(1, fallbacks);
	}
}
