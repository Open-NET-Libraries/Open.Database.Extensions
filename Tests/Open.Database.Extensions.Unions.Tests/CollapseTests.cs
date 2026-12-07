using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests;

// OrDefault, Or(value), Or(factory), OrThrow and Match (two and three handlers): each case, on a result and on the task of one.
// They return a plain value, so a failure is thrown again with its original stack; on a task, the await throws it.
[ExcludeFromCodeCoverage]
public static class CollapseTests
{
	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	const string NoneMessage
		= "The query returned no row. Use OrDefault or Or to accept that, or Match to handle it.";

	// An exception that has been thrown, so it has a stack trace to keep.
	static InvalidOperationException Thrown(string message = "x")
	{
		try
		{
			ThrowNow(message);
			return null!;
		}
		catch (InvalidOperationException ex)
		{
			return ex;
		}
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	static void ThrowNow(string message)
		=> throw new InvalidOperationException(message);

	static async Task<InvalidOperationException> Rethrown(Func<Task> call)
		=> await Assert.ThrowsAsync<InvalidOperationException>(call);

	static void AssertOriginalStackKept(InvalidOperationException original, InvalidOperationException rethrown, string originalStack)
	{
		Assert.Same(original, rethrown);
		Assert.StartsWith(originalStack, rethrown.StackTrace);
		Assert.Contains(nameof(ThrowNow), rethrown.StackTrace);
	}

	// ---- OrDefault ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrDefault_Value_None_FoundNull(Mode mode)
	{
		Post? post = await Modes.Collapse(mode, new DbResult<Post>(new Post(1, 1, "t", true)), static r => r.OrDefault(), static t => t.OrDefault());
		Post? none = await Modes.Collapse(mode, new DbResult<Post>(new None()), static r => r.OrDefault(), static t => t.OrDefault());
		string? found = await Modes.Collapse(mode, new DbResult<string?>((string?)null), static r => r.OrDefault(), static t => t.OrDefault());

		Assert.Equal(1, post!.Id);
		Assert.Null(none);
		Assert.Null(found);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrDefault_OnAnIntWithNoRow_GivesZero(Mode mode)
	{
		int none = await Modes.Collapse(mode, new DbResult<int>(new None()), static r => r.OrDefault(), static t => t.OrDefault());

		Assert.Equal(0, none);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrDefault_AFailure_IsRethrown_WithItsOriginalStack(Mode mode)
	{
		InvalidOperationException original = Thrown();
		string originalStack = original.StackTrace!;

		InvalidOperationException rethrown = await Rethrown(
			async () => await Modes.Collapse(mode, new DbResult<int>(original), static r => r.OrDefault(), static t => t.OrDefault()));

		AssertOriginalStackKept(original, rethrown, originalStack);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrDefault_ADefaultResult_ThrowsTheNeverAssignedException(Mode mode)
	{
		InvalidOperationException rethrown = await Rethrown(
			async () => await Modes.Collapse(mode, default(DbResult<int>), static r => r.OrDefault(), static t => t.OrDefault()));

		Assert.Equal(NeverAssigned, rethrown.Message);
	}

	// ---- Or(value) ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrValue_Value_None_FoundNull(Mode mode)
	{
		int value = await Modes.Collapse(mode, new DbResult<int>(3), static r => r.Or(9), static t => t.Or(9));
		int none = await Modes.Collapse(mode, new DbResult<int>(new None()), static r => r.Or(9), static t => t.Or(9));
		string? found = await Modes.Collapse(mode, new DbResult<string?>((string?)null), static r => r.Or("fallback"), static t => t.Or("fallback"));

		Assert.Equal(3, value);
		Assert.Equal(9, none);
		Assert.Null(found);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrValue_AFailureAndADefaultResult_AreThrown(Mode mode)
	{
		InvalidOperationException original = Thrown();
		string originalStack = original.StackTrace!;

		InvalidOperationException failure = await Rethrown(
			async () => await Modes.Collapse(mode, new DbResult<int>(original), static r => r.Or(9), static t => t.Or(9)));
		InvalidOperationException unassigned = await Rethrown(
			async () => await Modes.Collapse(mode, default(DbResult<int>), static r => r.Or(9), static t => t.Or(9)));

		AssertOriginalStackKept(original, failure, originalStack);
		Assert.Equal(NeverAssigned, unassigned.Message);
	}

	// ---- Or(factory) ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrFactory_RunsOnlyForNone(Mode mode)
	{
		int calls = 0;

		int value = await Modes.Collapse(mode, new DbResult<int>(3), r => r.Or(() => { calls++; return 9; }), t => t.Or(() => { calls++; return 9; }));
		int none = await Modes.Collapse(mode, new DbResult<int>(new None()), r => r.Or(() => { calls++; return 9; }), t => t.Or(() => { calls++; return 9; }));

		Assert.Equal(3, value);
		Assert.Equal(9, none);
		Assert.Equal(1, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrFactory_AFailureAndADefaultResult_AreThrown_WithoutRunningTheFactory(Mode mode)
	{
		InvalidOperationException original = Thrown();
		string originalStack = original.StackTrace!;
		int calls = 0;

		InvalidOperationException failure = await Rethrown(
			async () => await Modes.Collapse(mode, new DbResult<int>(original), r => r.Or(() => { calls++; return 9; }), t => t.Or(() => { calls++; return 9; })));
		InvalidOperationException unassigned = await Rethrown(
			async () => await Modes.Collapse(mode, default(DbResult<int>), r => r.Or(() => { calls++; return 9; }), t => t.Or(() => { calls++; return 9; })));

		AssertOriginalStackKept(original, failure, originalStack);
		Assert.Equal(NeverAssigned, unassigned.Message);
		Assert.Equal(0, calls);
	}

	// ---- OrThrow ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrThrow_Value_FoundNull(Mode mode)
	{
		int value = await Modes.Collapse(mode, new DbResult<int>(3), static r => r.OrThrow(), static t => t.OrThrow());
		string? found = await Modes.Collapse(mode, new DbResult<string?>((string?)null), static r => r.OrThrow(), static t => t.OrThrow());

		Assert.Equal(3, value);
		Assert.Null(found);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrThrow_None_ThrowsTheMessageWithTheFix(Mode mode)
	{
		InvalidOperationException ex = await Rethrown(
			async () => await Modes.Collapse(mode, new DbResult<int>(new None()), static r => r.OrThrow(), static t => t.OrThrow()));

		Assert.Equal(NoneMessage, ex.Message);
		Assert.Contains("OrDefault", ex.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrThrow_AFailure_IsRethrown_WithItsOriginalStack(Mode mode)
	{
		InvalidOperationException original = Thrown();
		string originalStack = original.StackTrace!;

		InvalidOperationException rethrown = await Rethrown(
			async () => await Modes.Collapse(mode, new DbResult<int>(original), static r => r.OrThrow(), static t => t.OrThrow()));
		InvalidOperationException unassigned = await Rethrown(
			async () => await Modes.Collapse(mode, default(DbResult<int>), static r => r.OrThrow(), static t => t.OrThrow()));

		AssertOriginalStackKept(original, rethrown, originalStack);
		Assert.Equal(NeverAssigned, unassigned.Message);
	}

	// ---- Match with two handlers ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Match_TwoHandlers_ValueNoneAndFoundNull(Mode mode)
	{
		string value = await Modes.Collapse(mode, new DbResult<int>(3), static r => r.Match(static x => $"v{x}", static () => "none"), static t => t.Match(static x => $"v{x}", static () => "none"));
		string none = await Modes.Collapse(mode, new DbResult<int>(new None()), static r => r.Match(static x => $"v{x}", static () => "none"), static t => t.Match(static x => $"v{x}", static () => "none"));
		string found = await Modes.Collapse(mode, new DbResult<string?>((string?)null), static r => r.Match(static x => x is null ? "null" : "text", static () => "none"), static t => t.Match(static x => x is null ? "null" : "text", static () => "none"));

		Assert.Equal("v3", value);
		Assert.Equal("none", none);
		Assert.Equal("null", found);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Match_TwoHandlers_AFailureAndADefaultResult_AreThrown(Mode mode)
	{
		InvalidOperationException original = Thrown();
		string originalStack = original.StackTrace!;

		InvalidOperationException failure = await Rethrown(
			async () => await Modes.Collapse(mode, new DbResult<int>(original), static r => r.Match(static x => x, static () => 0), static t => t.Match(static x => x, static () => 0)));
		InvalidOperationException unassigned = await Rethrown(
			async () => await Modes.Collapse(mode, default(DbResult<int>), static r => r.Match(static x => x, static () => 0), static t => t.Match(static x => x, static () => 0)));

		AssertOriginalStackKept(original, failure, originalStack);
		Assert.Equal(NeverAssigned, unassigned.Message);
	}

	// ---- Match with three handlers ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Match_ThreeHandlers_EachCase_AndTheFailureHandlerGetsTheException(Mode mode)
	{
		var original = new InvalidOperationException("x");

		string value = await Modes.Collapse(mode, new DbResult<int>(3), static r => r.Match(static x => $"v{x}", static () => "none", static ex => ex.Message), static t => t.Match(static x => $"v{x}", static () => "none", static ex => ex.Message));
		string none = await Modes.Collapse(mode, new DbResult<int>(new None()), static r => r.Match(static x => $"v{x}", static () => "none", static ex => ex.Message), static t => t.Match(static x => $"v{x}", static () => "none", static ex => ex.Message));
		string failure = await Modes.Collapse(mode, new DbResult<int>(original), static r => r.Match(static x => $"v{x}", static () => "none", static ex => ex.Message), static t => t.Match(static x => $"v{x}", static () => "none", static ex => ex.Message));
		string unassigned = await Modes.Collapse(mode, default(DbResult<int>), static r => r.Match(static x => $"v{x}", static () => "none", static ex => ex.Message), static t => t.Match(static x => $"v{x}", static () => "none", static ex => ex.Message));
		string found = await Modes.Collapse(mode, new DbResult<string?>((string?)null), static r => r.Match(static x => x is null ? "null" : "text", static () => "none", static ex => ex.Message), static t => t.Match(static x => x is null ? "null" : "text", static () => "none", static ex => ex.Message));

		Assert.Equal("v3", value);
		Assert.Equal("none", none);
		Assert.Equal("x", failure);
		Assert.Equal(NeverAssigned, unassigned);
		Assert.Equal("null", found);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Match_ThreeHandlers_OnlyTheHandlerOfTheCaseRuns(Mode mode)
	{
		List<string> ran = [];

		await Modes.Collapse(mode, new DbResult<int>(3), r => r.Match(x => { ran.Add("value"); return 0; }, () => { ran.Add("none"); return 0; }, ex => { ran.Add("failure"); return 0; }), t => t.Match(x => { ran.Add("value"); return 0; }, () => { ran.Add("none"); return 0; }, ex => { ran.Add("failure"); return 0; }));
		await Modes.Collapse(mode, new DbResult<int>(new None()), r => r.Match(x => { ran.Add("value"); return 0; }, () => { ran.Add("none"); return 0; }, ex => { ran.Add("failure"); return 0; }), t => t.Match(x => { ran.Add("value"); return 0; }, () => { ran.Add("none"); return 0; }, ex => { ran.Add("failure"); return 0; }));
		await Modes.Collapse(mode, new DbResult<int>(new Exception()), r => r.Match(x => { ran.Add("value"); return 0; }, () => { ran.Add("none"); return 0; }, ex => { ran.Add("failure"); return 0; }), t => t.Match(x => { ran.Add("value"); return 0; }, () => { ran.Add("none"); return 0; }, ex => { ran.Add("failure"); return 0; }));

		Assert.Equal(["value", "none", "failure"], ran);
	}

	// ---- a collapse on a completed task carries the failure in the task ----

	[Fact]
	public static void OnACompletedTask_AFailureIsCarriedByTheTask_NotThrownAtTheCall()
	{
		var original = new InvalidOperationException("x");
		var task = new ValueTask<DbResult<int>>(new DbResult<int>(original));

		ValueTask<int> orThrow = task.OrThrow();
		ValueTask<int> orDefault = task.OrDefault();
		ValueTask<int> or = task.Or(1);
		ValueTask<int> orFactory = task.Or(static () => 1);
		ValueTask<int> match = task.Match(static x => x, static () => 0);

		Assert.All(
			new[] { orThrow, orDefault, or, orFactory, match },
			static t =>
			{
				Assert.True(t.IsFaulted);
				Assert.True(t.IsCompleted);
			});
	}

	// ---- a query chain, end to end ----

	[Fact]
	public static async Task OrThrow_AFailedQuery_IsRethrownByTheAwait()
	{
		PostCommands posts = new(BlogDatabase.Broken);
		CancellationToken ct = TestContext.Current.CancellationToken;

		await Assert.ThrowsAsync<Microsoft.Data.Sqlite.SqliteException>(
			async () => await posts.ById(1).Try().SingleAsync(ct).OrThrow());
		await Assert.ThrowsAsync<Microsoft.Data.Sqlite.SqliteException>(
			async () => await posts.ById(1).Try().SingleAsync(ct).OrDefault());
		await Assert.ThrowsAsync<Microsoft.Data.Sqlite.SqliteException>(
			async () => await posts.ById(1).Try().SingleAsync(ct).Match(static p => p.Title, static () => "none"));
	}
}
