namespace Open.Database.Extensions.Unions.Tests;

// Select and Where per item, on the results of a List<T> and a T[], on a result and on the task of one (completed and suspended).
[ExcludeFromCodeCoverage]
public static class ItemsTests
{
	static readonly InvalidOperationException Boom = new("x");

	// ---- a list ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Select_OnAList_MapsEachItem_AndKeepsTheKind(Mode mode)
	{
		DbResult<List<int>> input = new(new List<int> { 1, 2, 3 });

		DbResult<List<string>> result = await Modes.Run(
			mode, input, static r => r.Select(static x => $"n{x}"), static t => t.Select(static x => $"n{x}"));

		List<string> list = result.OrThrow();
		Assert.Equal(["n1", "n2", "n3"], list);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Where_OnAList_KeepsTheItemsThatPass_AndTheKind(Mode mode)
	{
		DbResult<List<int>> input = new(new List<int> { 1, 2, 3, 4 });

		DbResult<List<int>> result = await Modes.Run(
			mode, input, static r => r.Where(static x => x % 2 == 0), static t => t.Where(static x => x % 2 == 0));

		Assert.Equal([2, 4], result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task SelectAndWhere_OnAnEmptyList_GiveAnEmptyList_NotNone(Mode mode)
	{
		DbResult<List<int>> input = new(new List<int>());

		DbResult<List<string>> selected = await Modes.Run(
			mode, input, static r => r.Select(static x => $"n{x}"), static t => t.Select(static x => $"n{x}"));
		DbResult<List<int>> filtered = await Modes.Run(
			mode, input, static r => r.Where(static _ => true), static t => t.Where(static _ => true));

		Assert.True(selected.IsSuccess);
		Assert.Empty(selected.OrThrow());
		Assert.True(filtered.IsSuccess);
		Assert.Empty(filtered.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Where_OnAList_WhenNoItemPasses_GivesAnEmptyList(Mode mode)
	{
		DbResult<List<int>> input = new(new List<int> { 1, 3 });

		DbResult<List<int>> result = await Modes.Run(
			mode, input, static r => r.Where(static x => x > 10), static t => t.Where(static x => x > 10));

		Assert.True(result.IsSuccess);
		Assert.Empty(result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task SelectAndWhere_OnAList_NoneAndAFailureAndDefault_PassOn_WithoutCallingTheDelegate(Mode mode)
	{
		int calls = 0;

		DbResult<List<int>> none = new(new None());
		DbResult<List<int>> failure = new(Boom);
		DbResult<List<int>> unassigned = default;

		foreach (DbResult<List<int>> input in new[] { none, failure, unassigned })
		{
			DbResult<List<int>> selected = await Modes.Run(
				mode, input, r => r.Select(x => { calls++; return x; }), t => t.Select(x => { calls++; return x; }));
			DbResult<List<int>> filtered = await Modes.Run(
				mode, input, r => r.Where(_ => { calls++; return true; }), t => t.Where(_ => { calls++; return true; }));

			Assert.Equal(input.IsNone, selected.IsNone);
			Assert.Equal(input.IsFailure, selected.IsFailure);
			Assert.Equal(input.IsNone, filtered.IsNone);
			Assert.Equal(input.IsFailure, filtered.IsFailure);
		}

		Assert.Equal(0, calls);
		Assert.Same(
			Boom,
			(await Modes.Run(mode, failure, static r => r.Select(static x => x), static t => t.Select(static x => x))).Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Select_ToObject_IsAllowed(Mode mode)
	{
		DbResult<List<int>> input = new(new List<int> { 1, 2 });

		DbResult<List<object>> list = await Modes.Run(
			mode,
			input,
			static r => r.Select<int, object>(static x => x),
			static t => t.Select<int, object>(static x => x));
		DbResult<object[]> array = await Modes.Run(
			mode,
			new DbResult<int[]>([1, 2]),
			static r => r.Select<int, object>(static x => x),
			static t => t.Select<int, object>(static x => x));

		Assert.Equal<object>([1, 2], list.OrThrow());
		Assert.Equal<object>([1, 2], array.OrThrow());
	}

	// ---- an array ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Select_OnAnArray_MapsEachItem_AndKeepsTheKind(Mode mode)
	{
		DbResult<int[]> input = new([1, 2, 3]);

		DbResult<string[]> result = await Modes.Run(
			mode, input, static r => r.Select(static x => $"n{x}"), static t => t.Select(static x => $"n{x}"));

		string[] array = result.OrThrow();
		Assert.Equal(["n1", "n2", "n3"], array);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Where_OnAnArray_KeepsTheItemsThatPass_AndTheKind(Mode mode)
	{
		DbResult<int[]> input = new([1, 2, 3, 4]);

		DbResult<int[]> result = await Modes.Run(
			mode, input, static r => r.Where(static x => x % 2 == 0), static t => t.Where(static x => x % 2 == 0));

		int[] array = result.OrThrow();
		Assert.Equal([2, 4], array);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task SelectAndWhere_OnAnEmptyArray_GiveAnEmptyArray_NotNone(Mode mode)
	{
		DbResult<int[]> input = new(Array.Empty<int>());

		DbResult<string[]> selected = await Modes.Run(
			mode, input, static r => r.Select(static x => $"n{x}"), static t => t.Select(static x => $"n{x}"));
		DbResult<int[]> filtered = await Modes.Run(
			mode, input, static r => r.Where(static _ => true), static t => t.Where(static _ => true));

		Assert.True(selected.IsSuccess);
		Assert.Empty(selected.OrThrow());
		Assert.True(filtered.IsSuccess);
		Assert.Empty(filtered.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Where_OnAnArray_WhenNoItemPasses_GivesAnEmptyArray(Mode mode)
	{
		DbResult<int[]> input = new([1, 3]);

		DbResult<int[]> result = await Modes.Run(
			mode, input, static r => r.Where(static x => x > 10), static t => t.Where(static x => x > 10));

		Assert.True(result.IsSuccess);
		Assert.Empty(result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task SelectAndWhere_OnAnArray_NoneAndAFailureAndDefault_PassOn_WithoutCallingTheDelegate(Mode mode)
	{
		int calls = 0;

		DbResult<int[]> none = new(new None());
		DbResult<int[]> failure = new(Boom);
		DbResult<int[]> unassigned = default;

		foreach (DbResult<int[]> input in new[] { none, failure, unassigned })
		{
			DbResult<int[]> selected = await Modes.Run(
				mode, input, r => r.Select(x => { calls++; return x; }), t => t.Select(x => { calls++; return x; }));
			DbResult<int[]> filtered = await Modes.Run(
				mode, input, r => r.Where(_ => { calls++; return true; }), t => t.Where(_ => { calls++; return true; }));

			Assert.Equal(input.IsNone, selected.IsNone);
			Assert.Equal(input.IsFailure, selected.IsFailure);
			Assert.Equal(input.IsNone, filtered.IsNone);
			Assert.Equal(input.IsFailure, filtered.IsFailure);
		}

		Assert.Equal(0, calls);
	}

	[Fact]
	public static async Task Select_AndWhere_OnAQuerysList_AndArray()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken ct = TestContext.Current.CancellationToken;

		DbResult<List<string>> titles = await posts.ByAuthor(1)
			.Try().ToListAsync(ct)
			.Where(static p => p.IsPublished)
			.Select(static p => p.Title);
		DbResult<string[]> titlesOfArray = await posts.ByAuthor(1)
			.Try().ToArrayAsync(ct)
			.Where(static p => p.IsPublished)
			.Select(static p => p.Title);

		Assert.Equal(["First post"], titles.OrThrow());
		Assert.Equal(["First post"], titlesOfArray.OrThrow());
	}
}
