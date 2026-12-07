#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use.

namespace Open.Database.Extensions.Unions.Tests;

// Then (map, continue, async continue) and OnlyIf, on a result and on the task of one (completed and suspended).
[ExcludeFromCodeCoverage]
public static class ThenTests
{
	static readonly InvalidOperationException Boom = new("x");

	static readonly Post Sample = new(1, 1, "First post", true);

	static DbResult<int> Failure => new(Boom);

	static DbResult<int> NoneResult => new(new None());

	static Task<DbResult<U>> Map<T, U>(Mode mode, DbResult<T> input, Func<T, U> map)
		=> Modes.Run(mode, input, r => r.Then(map), t => t.Then(map));

	static Task<DbResult<U>> Next<T, U>(Mode mode, DbResult<T> input, Func<T, DbResult<U>> next)
		=> Modes.Run(mode, input, r => r.Then(next), t => t.Then(next));

	static Task<DbResult<U>> NextAsync<T, U>(Mode mode, DbResult<T> input, Func<T, ValueTask<DbResult<U>>> next)
		=> Modes.Run(
			mode,
			input,
			static _ => throw new NotSupportedException("A result has no async continue."),
			t => t.Then(next),
			completesAtOnce: false);

	// ---- Then(map) ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Map_AValue_IsMapped(Mode mode)
	{
		DbResult<string> result = await Map(mode, new DbResult<int>(4), static x => $"n{x}");

		Assert.Equal("n4", result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Map_NoneAndAFailure_PassOn_WithoutCallingTheMap(Mode mode)
	{
		int calls = 0;

		DbResult<string> none = await Map(mode, NoneResult, x => { calls++; return $"n{x}"; });
		DbResult<string> failure = await Map(mode, Failure, x => { calls++; return $"n{x}"; });

		Assert.True(none.IsNone);
		Assert.True(failure.IsFailure);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Map_AFoundNull_ReachesTheMap_AsNull(Mode mode)
	{
		string?[] seen = new string?[1];

		DbResult<int> result = await Map(
			mode,
			new DbResult<string?>((string?)null),
			text =>
			{
				seen[0] = text;
				return 1;
			});

		Assert.Null(seen[0]);
		Assert.Equal(1, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Map_MayGiveANullableValue_AndItIsTheValueCase(Mode mode)
	{
		DbResult<string?> result = await Map(mode, new DbResult<int>(1), static string? (int _) => null);

		Assert.True(result.IsSuccess);
		Assert.False(result.IsNone);
	}

	// ---- Then(continue) ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Continue_AValue_GivesWhatTheNextStepGives_NeverNested(Mode mode)
	{
		DbResult<int> value = await Next(mode, new DbResult<int>(1), static x => new DbResult<int>(x + 1));
		DbResult<int> none = await Next(mode, new DbResult<int>(1), static _ => new DbResult<int>(new None()));
		DbResult<int> failure = await Next(mode, new DbResult<int>(1), static _ => new DbResult<int>(Boom));

		Assert.Equal(2, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Continue_TheFirstNone_AndTheFirstFailure_Win(Mode mode)
	{
		int calls = 0;

		DbResult<int> none = await Next(mode, NoneResult, x => { calls++; return new DbResult<int>(x); });
		DbResult<int> failure = await Next(mode, Failure, _ => { calls++; return new DbResult<int>(new None()); });

		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Continue_AChainOfThree_StopsAtTheFirstNone(Mode mode)
	{
		int third = 0;

		DbResult<int> first = await Next(mode, new DbResult<int>(1), static _ => new DbResult<int>(new None()));
		DbResult<int> chained = await Next(mode, first, x => { third++; return new DbResult<int>(x); });

		Assert.True(chained.IsNone);
		Assert.Equal(0, third);
	}

	// ---- Then(async continue) ----

	public static TheoryData<Mode, bool> TasksAndSuspendedNext
		=> new()
		{
			{ Mode.Completed, false },
			{ Mode.Completed, true },
			{ Mode.Suspended, false },
			{ Mode.Suspended, true },
		};

	[Theory]
	[MemberData(nameof(TasksAndSuspendedNext))]
	public static async Task AsyncContinue_AValue_GivesWhatTheNextTaskGives(Mode mode, bool nextSuspends)
	{
		static ValueTask<DbResult<int>> Step(int _, DbResult<int> result, bool nextSuspends)
			=> Modes.Of(nextSuspends ? Mode.Suspended : Mode.Completed, result);

		DbResult<int> value = await NextAsync(mode, new DbResult<int>(1), x => Step(x, new DbResult<int>(x + 1), nextSuspends));
		DbResult<int> none = await NextAsync(mode, new DbResult<int>(1), x => Step(x, new DbResult<int>(new None()), nextSuspends));
		DbResult<int> failure = await NextAsync(mode, new DbResult<int>(1), x => Step(x, new DbResult<int>(Boom), nextSuspends));

		Assert.Equal(2, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task AsyncContinue_NoneAndAFailure_PassOn_WithoutCallingTheNext(Mode mode)
	{
		int calls = 0;

		DbResult<int> none = await NextAsync<int, int>(mode, NoneResult, x => { calls++; return new(new DbResult<int>(x)); });
		DbResult<int> failure = await NextAsync<int, int>(mode, Failure, x => { calls++; return new(new DbResult<int>(x)); });

		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task AsyncContinue_ANextTaskThatThrows_IsTheFailure(Mode mode)
	{
		DbResult<int> result = await NextAsync(
			mode,
			new DbResult<int>(1),
			static ValueTask<DbResult<int>> (int _) => throw Boom);
		DbResult<int> faulted = await NextAsync(
			mode,
			new DbResult<int>(1),
			static async ValueTask<DbResult<int>> (int _) =>
			{
				await Task.Yield();
				throw Boom;
			});

		Assert.Same(Boom, result.Error);
		Assert.Same(Boom, faulted.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task AsyncContinue_TheFirstOfTwoNones_Wins(Mode mode)
	{
		int second = 0;

		DbResult<int> result = await Modes.Run(
			mode,
			new DbResult<int>(1),
			static r => r.Then(static _ => new DbResult<int>(new None())),
			t => t
				.Then(static _ => new ValueTask<DbResult<int>>(new DbResult<int>(new None())))
				.Then(x => { second++; return new ValueTask<DbResult<int>>(new DbResult<int>(x)); }));

		Assert.True(result.IsNone);
		Assert.Equal(0, second);
	}

	[Fact]
	public static async Task AsyncContinue_AChainOfQueries_IsOneResult()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		AuthorCommands authors = new(db.Factory);
		CancellationToken ct = TestContext.Current.CancellationToken;

		DbResult<string> byline = await posts.ById(1)
			.Try().SingleAsync(ct)
			.Then(post => authors.ById(post.AuthorId)
				.Try().SingleAsync(ct)
				.Then(author => $"{post.Title}, by {author.Name}"));
		DbResult<string> missing = await posts.ById(99)
			.Try().SingleAsync(ct)
			.Then(post => authors.ById(post.AuthorId)
				.Try().SingleAsync(ct)
				.Then(author => $"{post.Title}, by {author.Name}"));

		Assert.Equal("First post, by Ada", byline.OrThrow());
		Assert.True(missing.IsNone);
	}

	// ---- OnlyIf ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnlyIf_True_Keeps_False_GivesNone(Mode mode)
	{
		DbResult<Post> kept = await Modes.Run(mode, new DbResult<Post>(Sample), static r => r.OnlyIf(static p => p.IsPublished), static t => t.OnlyIf(static p => p.IsPublished));
		DbResult<Post> dropped = await Modes.Run(mode, new DbResult<Post>(Sample), static r => r.OnlyIf(static p => !p.IsPublished), static t => t.OnlyIf(static p => !p.IsPublished));

		Assert.Same(Sample, kept.OrThrow());
		Assert.True(dropped.IsNone);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnlyIf_NoneAndAFailure_PassOn_WithoutCallingTheTest(Mode mode)
	{
		int calls = 0;

		DbResult<int> none = await Modes.Run(mode, NoneResult, r => r.OnlyIf(_ => { calls++; return true; }), t => t.OnlyIf(_ => { calls++; return true; }));
		DbResult<int> failure = await Modes.Run(mode, Failure, r => r.OnlyIf(_ => { calls++; return true; }), t => t.OnlyIf(_ => { calls++; return true; }));

		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnlyIf_AFoundNull_ReachesTheTest(Mode mode)
	{
		int calls = 0;
		DbResult<string?> found = new((string?)null);

		DbResult<string?> kept = await Modes.Run(mode, found, r => r.OnlyIf(text => { calls++; return text is null; }), t => t.OnlyIf(text => { calls++; return text is null; }));
		DbResult<string?> dropped = await Modes.Run(mode, found, r => r.OnlyIf(text => { calls++; return text is not null; }), t => t.OnlyIf(text => { calls++; return text is not null; }));

		Assert.Equal(2, calls);
		Assert.True(kept.IsSuccess);
		Assert.True(dropped.IsNone);
	}

	// ---- the T rule at Then ----

	const string ObjectFix
		= "A DbResult<Object> cannot tell a value from no row or a failure. Return the value's own type from the delegate.";

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static void Then_ToObject_Throws_WithTheFix_EvenOnAFailedInput(Mode mode)
	{
		Func<int, object> map = static x => x;
		Func<int, DbResult<object>> next = static x => new DbResult<object>(x);

		Assert.Equal(ObjectFix, ThrowsFor(mode, Failure, map));
		Assert.Equal(ObjectFix, ThrowsFor(mode, new DbResult<int>(1), next));
		Assert.Equal(ObjectFix, ThrowsFor(mode, NoneResult, map));
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static void Then_ToNone_Throws_WithTheFix(Mode mode)
	{
		Func<int, None> map = static _ => new None();
		Func<int, DbResult<None>> next = static _ => new DbResult<None>(new None());

		Assert.Equal(
			"A DbResult<None> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, new DbResult<int>(1), map));
		Assert.Equal(
			"A DbResult<None> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, new DbResult<int>(1), next));
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static void Then_ToAnExceptionType_Throws_WithTheFix(Mode mode)
	{
		Func<int, InvalidOperationException> map = static _ => new();
		Func<int, Exception> baseMap = static _ => new();
		Func<int, DbResult<InvalidOperationException>> next = static _ => new DbResult<InvalidOperationException>(new InvalidOperationException());

		Assert.Equal(
			"A DbResult<InvalidOperationException> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, new DbResult<int>(1), map));
		Assert.Equal(
			"A DbResult<Exception> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, new DbResult<int>(1), baseMap));
		Assert.Equal(
			"A DbResult<InvalidOperationException> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, new DbResult<int>(1), next));
	}

	[Fact]
	public static void Then_AsyncContinue_ToAnObject_OnATask_Throws_WithTheFix()
	{
		Func<int, ValueTask<DbResult<object>>> next = static x => new(new DbResult<object>(x));
		var task = new ValueTask<DbResult<int>>(new DbResult<int>(1));

#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
		NotSupportedException ex = Assert.Throws<NotSupportedException>(() => task.Then(next));
#pragma warning restore CA2012

		Assert.Equal(ObjectFix, ex.Message);
	}

	[Fact]
	public static void Then_AsyncContinue_ToNone_OnATask_Throws_WithTheFix()
	{
		Func<int, ValueTask<DbResult<None>>> next = static _ => new(new DbResult<None>(new None()));
		var task = new ValueTask<DbResult<int>>(new DbResult<int>(1));

#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
		NotSupportedException ex = Assert.Throws<NotSupportedException>(() => task.Then(next));
#pragma warning restore CA2012

		Assert.Equal(
			"A DbResult<None> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ex.Message);
	}

	[Fact]
	public static void Then_AsyncContinue_ToAnExceptionType_OnATask_Throws_WithTheFix()
	{
		Func<int, ValueTask<DbResult<InvalidOperationException>>> specific
			= static _ => new(new DbResult<InvalidOperationException>(new InvalidOperationException()));
		Func<int, ValueTask<DbResult<Exception>>> general
			= static _ => new(new DbResult<Exception>(new Exception()));
		var task = new ValueTask<DbResult<int>>(new DbResult<int>(1));

#pragma warning disable CA2012 // The calls throw before they return a ValueTask.
		NotSupportedException forSpecific = Assert.Throws<NotSupportedException>(() => task.Then(specific));
		NotSupportedException forGeneral = Assert.Throws<NotSupportedException>(() => task.Then(general));
#pragma warning restore CA2012

		Assert.Equal(
			"A DbResult<InvalidOperationException> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			forSpecific.Message);
		Assert.Equal(
			"A DbResult<Exception> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			forGeneral.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static void Then_OnATask_ToNone_OrAnExceptionType_Throws_WithTheFix_EvenOnAFailedInput(Mode mode)
	{
		// The receiver is the task of a result (completed or not), and the input a failure: the check runs at the call, before the input is looked at.
		Func<int, None> toNone = static _ => new None();
		Func<int, DbResult<InvalidOperationException>> toException = static _ => new DbResult<InvalidOperationException>(new InvalidOperationException());

		Assert.Equal(
			"A DbResult<None> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, Failure, toNone));
		Assert.Equal(
			"A DbResult<InvalidOperationException> cannot tell a value from no row or a failure. Return the value's own type from the delegate.",
			ThrowsFor(mode, Failure, toException));
	}

	// The message of the exception that Then throws at the call, in the form (a result or the task of one) the mode names.
	static string ThrowsFor<T, U>(Mode mode, DbResult<T> input, Func<T, U> map)
		=> mode == Mode.Plain
			? Assert.Throws<NotSupportedException>(() => input.Then(map)).Message
			: ThrowsForTask(mode, input, map);

	static string ThrowsFor<T, U>(Mode mode, DbResult<T> input, Func<T, DbResult<U>> next)
		=> mode == Mode.Plain
			? Assert.Throws<NotSupportedException>(() => input.Then(next)).Message
			: ThrowsForTask(mode, input, next);

#pragma warning disable CA2012 // The calls throw before they return a ValueTask.
	static string ThrowsForTask<T, U>(Mode mode, DbResult<T> input, Func<T, U> map)
	{
		ValueTask<DbResult<T>> task = Modes.Of(mode, input);
		return Assert.Throws<NotSupportedException>(() => task.Then(map)).Message;
	}

	static string ThrowsForTask<T, U>(Mode mode, DbResult<T> input, Func<T, DbResult<U>> next)
	{
		ValueTask<DbResult<T>> task = Modes.Of(mode, input);
		return Assert.Throws<NotSupportedException>(() => task.Then(next)).Message;
	}
#pragma warning restore CA2012
}
