namespace Open.Database.Extensions.Unions.Tests;

// Every terminal of a rows query after .Try(), from every starting point: found, no row, failure.
// Each starting point is a query over the blog database that reads the posts a Rig says it reads.
[ExcludeFromCodeCoverage]
public static class TerminalTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	public static TheoryData<Start> Starts
		=> new(
			Start.Query,
			Start.Skip,
			Start.Take,
			Start.SkipTake,
			Start.Command,
			Start.Table);

	// A comparer that treats every item as equal.
	sealed class AllEqual<T> : IEqualityComparer<T>
	{
		public bool Equals(T? x, T? y) => true;

		public int GetHashCode(T obj) => 0;
	}

	// ---- FirstAsync, SingleAsync ----

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task FirstAsync_Found_NoRow_Failure(Start start)
	{
		using Rig one = new(start, Scenario.One);
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Post> found = await one.Query.FirstAsync(Ct);
		DbResult<Post> first = await two.Query.FirstAsync(Ct);
		DbResult<Post> none = await empty.Query.FirstAsync(Ct);
		DbResult<Post> failure = await failing.Query.FirstAsync(Ct);

		Assert.True(found.TryGetValue(out Post? post));
		Assert.Equal(one.Expected[0], post.Id);
		Assert.True(first.TryGetValue(out Post? firstPost));
		Assert.Equal(two.Expected[0], firstPost.Id);
		Assert.True(none.IsNone);
		Assert.True(failure.IsFailure);
		Assert.NotNull(failure.Error);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task SingleAsync_Found_NoRow_TwoRows(Start start)
	{
		using Rig one = new(start, Scenario.One);
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Post> found = await one.Query.SingleAsync(Ct);
		DbResult<Post> none = await empty.Query.SingleAsync(Ct);
		DbResult<Post> tooMany = await two.Query.SingleAsync(Ct);
		DbResult<Post> failure = await failing.Query.SingleAsync(Ct);

		Assert.True(found.TryGetValue(out Post? post));
		Assert.Equal(one.Expected[0], post.Id);
		Assert.True(none.IsNone);
		Assert.True(tooMany.IsFailure);
		Assert.Equal("Sequence contains more than one element.", tooMany.Error!.Message);
		Assert.True(failure.IsFailure);
	}

	// ---- the collecting terminals ----

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToListAsync_Rows_Empty_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<List<Post>> rows = await two.Query.ToListAsync(Ct);
		DbResult<List<Post>> none = await empty.Query.ToListAsync(Ct);
		DbResult<List<Post>> failure = await failing.Query.ToListAsync(Ct);

		Assert.True(rows.TryGetValue(out List<Post>? list));
		Assert.Equal(two.Expected, list.Select(static p => p.Id));
		Assert.True(none.IsSuccess, "An empty list is a value, not None.");
		Assert.False(none.IsNone);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToArrayAsync_Rows_Empty_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Post[]> rows = await two.Query.ToArrayAsync(Ct);
		DbResult<Post[]> none = await empty.Query.ToArrayAsync(Ct);
		DbResult<Post[]> failure = await failing.Query.ToArrayAsync(Ct);

		Assert.True(rows.TryGetValue(out Post[]? array));
		Assert.Equal(two.Expected, array.Select(static p => p.Id));
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToImmutableArrayAsync_Rows_Empty_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<ImmutableArray<Post>> rows = await two.Query.ToImmutableArrayAsync(Ct);
		DbResult<ImmutableArray<Post>> none = await empty.Query.ToImmutableArrayAsync(Ct);
		DbResult<ImmutableArray<Post>> failure = await failing.Query.ToImmutableArrayAsync(Ct);

		Assert.True(rows.TryGetValue(out ImmutableArray<Post> array));
		Assert.Equal(two.Expected, array.Select(static p => p.Id));
		Assert.True(none.IsSuccess);
		Assert.True(none.OrThrow().IsEmpty);
		Assert.True(failure.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToHashSetAsync_Rows_Empty_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<HashSet<Post>> rows = await two.Query.ToHashSetAsync(Ct);
		DbResult<HashSet<Post>> none = await empty.Query.ToHashSetAsync(Ct);
		DbResult<HashSet<Post>> failure = await failing.Query.ToHashSetAsync(Ct);

		Assert.True(rows.TryGetValue(out HashSet<Post>? set));
		Assert.Equal(two.Expected.Order(), set.Select(static p => p.Id).Order());
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToHashSetAsync_WithAComparer_UsesIt_AndNullIsTheDefault(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<HashSet<Post>> collapsed = await two.Query.ToHashSetAsync(new AllEqual<Post>(), Ct);
		DbResult<HashSet<Post>> byDefault = await two.Query.ToHashSetAsync((IEqualityComparer<Post>?)null, Ct);
		DbResult<HashSet<Post>> none = await empty.Query.ToHashSetAsync(new AllEqual<Post>(), Ct);
		DbResult<HashSet<Post>> failure = await failing.Query.ToHashSetAsync(new AllEqual<Post>(), Ct);

		Assert.Single(collapsed.OrThrow());
		Assert.Equal(2, byDefault.OrThrow().Count);
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	// ---- ToDictionaryAsync, each overload ----

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToDictionaryAsync_KeyOnly_Rows_Empty_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Dictionary<int, Post>> rows = await two.Query.ToDictionaryAsync(static p => p.Id, Ct);
		DbResult<Dictionary<int, Post>> none = await empty.Query.ToDictionaryAsync(static p => p.Id, Ct);
		DbResult<Dictionary<int, Post>> failure = await failing.Query.ToDictionaryAsync(static p => p.Id, Ct);

		Assert.True(rows.TryGetValue(out Dictionary<int, Post>? map));
		Assert.Equal(two.Expected.Order(), map.Keys.Order());
		Assert.All(map, static pair => Assert.Equal(pair.Key, pair.Value.Id));
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	// The two rows of every starting point have an odd and an even id, so keys that differ only in case collide when the comparer ignores case.
	static string CaseKey(Post post)
		=> post.Id % 2 == 0 ? "a" : "A";

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToDictionaryAsync_WithAComparer_UsesIt(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Dictionary<string, Post>> distinct = await two.Query.ToDictionaryAsync(CaseKey, StringComparer.Ordinal, Ct);
		DbResult<Dictionary<string, Post>> duplicate = await two.Query.ToDictionaryAsync(CaseKey, StringComparer.OrdinalIgnoreCase, Ct);
		DbResult<Dictionary<string, Post>> none = await empty.Query.ToDictionaryAsync(CaseKey, StringComparer.Ordinal, Ct);
		DbResult<Dictionary<string, Post>> failure = await failing.Query.ToDictionaryAsync(CaseKey, StringComparer.Ordinal, Ct);

		Assert.Equal(2, distinct.OrThrow().Count);
		Assert.True(duplicate.IsFailure, "Two keys that are equal for the comparer are a duplicate key.");
		Assert.IsType<ArgumentException>(duplicate.Error);
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToDictionaryAsync_KeyAndValue_Rows_Empty_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Dictionary<int, string>> rows = await two.Query.ToDictionaryAsync(static p => p.Id, static p => p.Title, Ct);
		DbResult<Dictionary<int, string>> none = await empty.Query.ToDictionaryAsync(static p => p.Id, static p => p.Title, Ct);
		DbResult<Dictionary<int, string>> failure = await failing.Query.ToDictionaryAsync(static p => p.Id, static p => p.Title, Ct);

		Assert.True(rows.TryGetValue(out Dictionary<int, string>? map));
		Assert.Equal(two.Expected.Order(), map.Keys.Order());
		Assert.All(map, static pair => Assert.False(string.IsNullOrEmpty(pair.Value)));
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToDictionaryAsync_KeyValueAndComparer_UsesTheComparer(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<Dictionary<string, int>> distinct = await two.Query.ToDictionaryAsync(CaseKey, static p => p.Id, StringComparer.Ordinal, Ct);
		DbResult<Dictionary<string, int>> duplicate = await two.Query.ToDictionaryAsync(CaseKey, static p => p.Id, StringComparer.OrdinalIgnoreCase, Ct);
		DbResult<Dictionary<string, int>> none = await empty.Query.ToDictionaryAsync(CaseKey, static p => p.Id, StringComparer.Ordinal, Ct);
		DbResult<Dictionary<string, int>> failure = await failing.Query.ToDictionaryAsync(CaseKey, static p => p.Id, StringComparer.Ordinal, Ct);

		Assert.Equal(2, distinct.OrThrow().Count);
		Assert.True(duplicate.IsFailure);
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
		Assert.True(failure.IsFailure);
	}

	// ---- a selector that throws while the rows are read, and a selector that is missing ----

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToDictionaryAsync_AKeySelectorThatThrowsDuringTheRead_IsTheFailure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		var thrown = new InvalidOperationException("The key selector failed.");

		DbResult<Dictionary<int, Post>> keyOnly = await two.Query.ToDictionaryAsync<int>(
			p => throw thrown, Ct);
		DbResult<Dictionary<int, Post>> withComparer = await two.Query.ToDictionaryAsync<int>(
			p => throw thrown, null, Ct);
		DbResult<Dictionary<int, string>> withValue = await two.Query.ToDictionaryAsync(
			int (Post p) => throw thrown, static p => p.Title, Ct);

		Assert.Same(thrown, keyOnly.Error);
		Assert.Same(thrown, withComparer.Error);
		Assert.Same(thrown, withValue.Error);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task ToDictionaryAsync_AValueSelectorThatThrowsDuringTheRead_IsTheFailure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		var thrown = new InvalidOperationException("The value selector failed.");

		DbResult<Dictionary<int, string>> result = await two.Query.ToDictionaryAsync(
			static p => p.Id,
			string (Post p) => throw thrown,
			Ct);

		Assert.Same(thrown, result.Error);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static void ToDictionaryAsync_ANullSelector_ThrowsAtTheCall_NotAFailure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		TryQuery<Post> query = two.Query;

#pragma warning disable CA2012 // Each call throws before it returns a ValueTask.
		ArgumentNullException keyOnly = Assert.Throws<ArgumentNullException>(
			() => query.ToDictionaryAsync<int>(null!, Ct));
		ArgumentNullException withComparer = Assert.Throws<ArgumentNullException>(
			() => query.ToDictionaryAsync<int>(null!, null, Ct));
		ArgumentNullException keyWithValue = Assert.Throws<ArgumentNullException>(
			() => query.ToDictionaryAsync<int, string>(null!, static p => p.Title, Ct));
		ArgumentNullException valueMissing = Assert.Throws<ArgumentNullException>(
			() => query.ToDictionaryAsync<int, string>(static p => p.Id, null!, Ct));
		ArgumentNullException allWithComparer = Assert.Throws<ArgumentNullException>(
			() => query.ToDictionaryAsync<int, string>(static p => p.Id, null!, null, Ct));
#pragma warning restore CA2012

		Assert.Equal("keySelector", keyOnly.ParamName);
		Assert.StartsWith("The keySelector is missing. Pass the delegate the operator runs.", keyOnly.Message);
		Assert.Equal("keySelector", withComparer.ParamName);
		Assert.Equal("keySelector", keyWithValue.ParamName);
		Assert.Equal("valueSelector", valueMissing.ParamName);
		Assert.StartsWith("The valueSelector is missing.", valueMissing.Message);
		Assert.Equal("valueSelector", allWithComparer.ParamName);
	}

	// ---- AnyAsync, CountAsync ----

	// A table that fails is a table whose id is text: counting its rows reads no post, so only the other starting points fail here.
	static void AssertFailsUnlessTable<T>(Start start, DbResult<T> failure)
	{
		if (start != Start.Table)
		{
			Assert.True(failure.IsFailure);
		}
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task AnyAsync_Value_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<bool> any = await two.Query.AnyAsync(Ct);
		DbResult<bool> none = await empty.Query.AnyAsync(Ct);
		DbResult<bool> failure = await failing.Query.AnyAsync(Ct);

		Assert.True(any.IsSuccess);
		Assert.True(any.OrThrow());
		Assert.True(none.IsSuccess, "No row is false, never None.");
		Assert.False(none.OrThrow());
		AssertFailsUnlessTable(start, failure);
	}

	[Theory]
	[MemberData(nameof(Starts))]
	public static async Task CountAsync_Value_Failure(Start start)
	{
		using Rig two = new(start, Scenario.Two);
		using Rig empty = new(start, Scenario.Empty);
		using Rig failing = new(start, Scenario.Failing);

		DbResult<int> count = await two.Query.CountAsync(Ct);
		DbResult<int> none = await empty.Query.CountAsync(Ct);
		DbResult<int> failure = await failing.Query.CountAsync(Ct);

		Assert.Equal(2, count.OrThrow());
		Assert.True(none.IsSuccess, "No row is 0, never None.");
		Assert.Equal(0, none.OrThrow());
		AssertFailsUnlessTable(start, failure);
	}
}
