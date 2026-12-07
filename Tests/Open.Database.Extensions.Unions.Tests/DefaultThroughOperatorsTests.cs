#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use.

namespace Open.Database.Extensions.Unions.Tests;

// A default DbResult is a failure with a fresh "never assigned" exception per read.
// Every shape-keeping operator passes it on as a failure without running its delegate; Catch passes it on too, because a fallback must not hide a caller's defect, and OnFailure still runs for it; the collapses throw it (they are in CollapseTests).
[ExcludeFromCodeCoverage]
public static class DefaultThroughOperatorsTests
{
	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	static void AssertNeverAssignedFailure<T>(DbResult<T> result)
	{
		Assert.True(result.IsFailure);
		Assert.IsType<InvalidOperationException>(result.Error);
		Assert.Equal(NeverAssigned, result.Error.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_PassesADefaultResultOn_AsAFailure_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, string> map = x => { calls++; return "m"; };
		Func<int, DbResult<string>> next = x => { calls++; return new DbResult<string>("n"); };

		DbResult<string> mapped = await Modes.Run(mode, default(DbResult<int>), r => r.Then(map), t => t.Then(map));
		DbResult<string> continued = await Modes.Run(mode, default(DbResult<int>), r => r.Then(next), t => t.Then(next));

		AssertNeverAssignedFailure(mapped);
		AssertNeverAssignedFailure(continued);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task ThenAsync_PassesADefaultResultOn_AsAFailure_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, ValueTask<DbResult<string>>> next = x => { calls++; return new(new DbResult<string>("n")); };

		DbResult<string> result = await Modes.Run(
			mode,
			default(DbResult<int>),
			static r => throw new NotSupportedException("A result has no async continue."),
			t => t.Then(next),
			completesAtOnce: false);

		AssertNeverAssignedFailure(result);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnlyIf_PassesADefaultResultOn_AsAFailure(Mode mode)
	{
		int calls = 0;
		Func<int, bool> test = x => { calls++; return true; };

		DbResult<int> result = await Modes.Run(mode, default(DbResult<int>), r => r.OnlyIf(test), t => t.OnlyIf(test));

		AssertNeverAssignedFailure(result);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_PassesADefaultResultOn_AsAFailure(Mode mode)
	{
		int calls = 0;
		Action<int> action = x => calls++;

		DbResult<int> result = await Modes.Run(mode, default(DbResult<int>), r => r.OnSuccess(action), t => t.OnSuccess(action));

		AssertNeverAssignedFailure(result);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OrElse_PassesADefaultResultOn_AsAFailure_NotAsNone(Mode mode)
	{
		int calls = 0;
		Func<DbResult<int>> next = () => { calls++; return new DbResult<int>(2); };

		DbResult<int> result = await Modes.Run(mode, default(DbResult<int>), r => r.OrElse(next), t => t.OrElse(next));

		AssertNeverAssignedFailure(result);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Catch_PassesADefaultResultOn_AsAFailure_InEveryForm(Mode mode)
	{
		int calls = 0;
		Func<Exception, int> any = ex => { calls++; return 9; };
		Func<InvalidOperationException, int> typed = ex => { calls++; return 9; };
		Func<Exception, int> general = ex => { calls++; return 9; };

		AssertNeverAssignedFailure(await Modes.Run(mode, default(DbResult<int>), r => r.Catch(any), t => t.Catch(any)));
		AssertNeverAssignedFailure(await Modes.Run(mode, default(DbResult<int>), r => r.Catch(typed), t => t.Catch(typed)));
		AssertNeverAssignedFailure(await Modes.Run(mode, default(DbResult<int>), r => r.Catch<int, Exception>(general), t => t.Catch<int, Exception>(general)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Catch_StillCatchesARealFailure(Mode mode)
	{
		DbResult<int> caught = await Modes.Run(
			mode,
			new DbResult<int>(new InvalidOperationException("real")),
			static r => r.Catch(static ex => 9),
			static t => t.Catch(static ex => 9));

		Assert.Equal(9, caught.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_StillRunsForADefaultResult_AndPassesItOn(Mode mode)
	{
		Exception? seen = null;
		Action<Exception> note = ex => seen = ex;

		DbResult<int> result = await Modes.Run(mode, default(DbResult<int>), r => r.OnFailure(note), t => t.OnFailure(note));

		AssertNeverAssignedFailure(result);
		Assert.NotNull(seen);
		Assert.Equal(NeverAssigned, seen.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task SelectAndWhere_PassADefaultResultOn_AsAFailure(Mode mode)
	{
		DbResult<List<string>> selected = await Modes.Run(
			mode,
			default(DbResult<List<int>>),
			static r => r.Select(static x => $"{x}"),
			static t => t.Select(static x => $"{x}"));
		DbResult<int[]> filtered = await Modes.Run(
			mode,
			default(DbResult<int[]>),
			static r => r.Where(static x => true),
			static t => t.Where(static x => true));

		AssertNeverAssignedFailure(selected);
		AssertNeverAssignedFailure(filtered);
	}

	[Fact]
	public static void EachReadOfADefaultResult_HasItsOwnFreshException()
	{
		DbResult<int> result = default;

		Assert.NotSame(result.Error, result.Error);
	}
}
