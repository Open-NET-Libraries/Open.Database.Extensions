#pragma warning disable CA2012 // The null-argument checks throw from inside a lambda before a ValueTask exists; nothing here is stored or awaited twice.
namespace Open.Database.Extensions.Unions.Tests;

// SelectAsync and WhereAsync: a function that returns a ValueTask, run on each item of a List<T> or a T[] result, one item at a time, in order,
// on a result and on the task of one (completed and suspended). Per-item Select and Where stay synchronous, as LINQ: ItemsTests.
[ExcludeFromCodeCoverage]
public static class ItemsAsyncTests
{
	static readonly InvalidOperationException Boom = new("x");

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	// A theory's two axes: the three modes, and a list or an array.
	public static TheoryData<Mode, bool> ModesAndKinds
	{
		get
		{
			TheoryData<Mode, bool> data = new();

			foreach (Mode mode in new[] { Mode.Plain, Mode.Completed, Mode.Suspended })
			{
				data.Add(mode, false);
				data.Add(mode, true);
			}

			return data;
		}
	}

	// The failures of the function: where it fails (the first, a middle and the last of three items) and how (before it returns a task, as a faulted task, after a yield).
	public static TheoryData<Mode, bool, int, int> Failures
	{
		get
		{
			TheoryData<Mode, bool, int, int> data = new();

			foreach (Mode mode in new[] { Mode.Plain, Mode.Completed, Mode.Suspended })
			{
				foreach (bool array in new[] { false, true })
				{
					for (int at = 0; at < 3; at++)
					{
						for (int how = 0; how < 3; how++)
						{
							data.Add(mode, array, at, how);
						}
					}
				}
			}

			return data;
		}
	}

	// ---- both collection kinds through one shape ----

	static DbResult<List<T>> AsList<T>(DbResult<T[]> input)
		=> input.IsSuccess
			? new DbResult<List<T>>([.. input.OrThrow()])
			: input.IsNone
				? new DbResult<List<T>>(new None())
				: input.Error!.Message == NeverAssigned
					? default
					: new DbResult<List<T>>(input.Error);

	static DbResult<T[]> Arrayed<T>(DbResult<List<T>> result)
		=> result.IsSuccess
			? new DbResult<T[]>(result.OrThrow().ToArray())
			: result.IsNone
				? new DbResult<T[]>(new None())
				: result.Error!.Message == NeverAssigned
					? default
					: new DbResult<T[]>(result.Error);

	// Runs SelectAsync on the kind, in the mode, and gives the result as an array whatever the kind was.
	static async Task<DbResult<U[]>> SelectAsync<T, U>(Mode mode, bool array, DbResult<T[]> input, Func<T, ValueTask<U>> map, bool completesAtOnce = true)
		=> array
			? await Modes.RunAsync(mode, input, r => r.SelectAsync(map), t => t.SelectAsync(map), completesAtOnce)
			: Arrayed(await Modes.RunAsync(mode, AsList(input), r => r.SelectAsync(map), t => t.SelectAsync(map), completesAtOnce));

	static async Task<DbResult<T[]>> WhereAsync<T>(Mode mode, bool array, DbResult<T[]> input, Func<T, ValueTask<bool>> test, bool completesAtOnce = true)
		=> array
			? await Modes.RunAsync(mode, input, r => r.WhereAsync(test), t => t.WhereAsync(test), completesAtOnce)
			: Arrayed(await Modes.RunAsync(mode, AsList(input), r => r.WhereAsync(test), t => t.WhereAsync(test), completesAtOnce));

	static DbResult<int[]> Items(params int[] items) => new(items);

	// ---- what they give ----

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task SelectAsync_MapsEachItem_InOrder_AndGivesTheFinishedCollection(Mode mode, bool array)
	{
		DbResult<string[]> result = await SelectAsync(mode, array, Items(1, 2, 3), static async x =>
		{
			await Task.Yield();
			return $"n{x}";
		}, completesAtOnce: false);

		Assert.Equal(["n1", "n2", "n3"], result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task WhereAsync_KeepsTheItemsThatPass_InOrder(Mode mode, bool array)
	{
		DbResult<int[]> result = await WhereAsync(mode, array, Items(1, 2, 3, 4), static async x =>
		{
			await Task.Yield();
			return x % 2 == 0;
		}, completesAtOnce: false);

		Assert.Equal([2, 4], result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task WhenEveryFunctionCompletesAtOnce_TheTaskHasCompleted(Mode mode, bool array)
	{
		DbResult<int[]> selected = await SelectAsync(mode, array, Items(1, 2, 3), static x => new ValueTask<int>(x + 1));
		DbResult<int[]> filtered = await WhereAsync(mode, array, Items(1, 2, 3), static x => new ValueTask<bool>(x > 1));

		Assert.Equal([2, 3, 4], selected.OrThrow());
		Assert.Equal([2, 3], filtered.OrThrow());
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task AnEmptyCollection_StaysAnEmptyCollection_NotNone(Mode mode, bool array)
	{
		DbResult<int[]> selected = await SelectAsync(mode, array, Items(), static x => new ValueTask<int>(x));
		DbResult<int[]> filtered = await WhereAsync(mode, array, Items(), static x => new ValueTask<bool>(true));
		DbResult<int[]> none = await WhereAsync(mode, array, Items(1, 2), static x => new ValueTask<bool>(false));

		Assert.True(selected.IsSuccess);
		Assert.Empty(selected.OrThrow());
		Assert.True(filtered.IsSuccess);
		Assert.Empty(filtered.OrThrow());
		Assert.True(none.IsSuccess);
		Assert.Empty(none.OrThrow());
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task NoRow_AFailure_AndAnUnassignedResult_PassThrough_AndTheFunctionIsNotCalled(Mode mode, bool array)
	{
		int calls = 0;
		ValueTask<int> Map(int x)
		{
			calls++;
			return new(x);
		}
		ValueTask<bool> Test(int x)
		{
			calls++;
			return new(true);
		}

		DbResult<int[]> failed = new(Boom);
		DbResult<int[]> none = new(new None());

		Assert.True((await SelectAsync(mode, array, none, Map)).IsNone);
		Assert.Same(Boom, (await SelectAsync(mode, array, failed, Map)).Error);
		Assert.Equal(NeverAssigned, (await SelectAsync(mode, array, default(DbResult<int[]>), Map)).Error!.Message);
		Assert.True((await WhereAsync(mode, array, none, Test)).IsNone);
		Assert.Same(Boom, (await WhereAsync(mode, array, failed, Test)).Error);
		Assert.Equal(NeverAssigned, (await WhereAsync(mode, array, default(DbResult<int[]>), Test)).Error!.Message);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task AFunctionThatReturnsADefaultValueTask_GivesTheDefaultOfItsType(Mode mode, bool array)
	{
		DbResult<string?[]> selected = await SelectAsync<int, string?>(mode, array, Items(1, 2), static _ => default);
		DbResult<int[]> filtered = await WhereAsync<int>(mode, array, Items(1, 2), static _ => default);

		Assert.Equal([null, null], selected.OrThrow());
		Assert.Empty(filtered.OrThrow());
	}

	// ---- order: at most one item in flight, in input order ----

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task Items_AreRunOneAtATime_InInputOrder_WhateverTheirOwnTimings(Mode mode, bool array)
	{
		int inFlight = 0;
		int mostInFlight = 0;
		List<int> started = [];

		async ValueTask<int> Run(int x)
		{
			started.Add(x);
			mostInFlight = Math.Max(mostInFlight, Interlocked.Increment(ref inFlight));

			// The first item takes the longest, so a version that started them together would finish them out of order.
			await Task.Delay(x == 1 ? 40 : 1);
			Interlocked.Decrement(ref inFlight);
			return x * 10;
		}

		DbResult<int[]> selected = await SelectAsync(mode, array, Items(1, 2, 3, 4), Run, completesAtOnce: false);
		started.Clear();
		DbResult<int[]> filtered = await WhereAsync(mode, array, Items(1, 2, 3, 4), async x => await Run(x) > 10, completesAtOnce: false);

		Assert.Equal([10, 20, 30, 40], selected.OrThrow());
		Assert.Equal([2, 3, 4], filtered.OrThrow());
		Assert.Equal([1, 2, 3, 4], started);
		Assert.Equal(1, mostInFlight);
	}

	// ---- failure: the first item that fails is the failure, and later items are not run ----

	static Func<int, ValueTask<int>> FailingMap(int at, int how, List<int> calls)
		=> x =>
		{
			calls.Add(x);

			if (x != at)
			{
				return new(x);
			}

			return how switch
			{
				0 => throw Boom,
				1 => ValueTask.FromException<int>(Boom),
				_ => Late(),
			};

			static async ValueTask<int> Late()
			{
				await Task.Yield();
				throw Boom;
			}
		};

	static Func<int, ValueTask<bool>> FailingTest(int at, int how, List<int> calls)
	{
		Func<int, ValueTask<int>> map = FailingMap(at, how, calls);

		return async x => await map(x) >= 0;
	}

	[Theory]
	[MemberData(nameof(Failures))]
	public static async Task SelectAsync_TheFirstItemThatFails_IsTheFailure_AndLaterItemsAreNotRun(Mode mode, bool array, int at, int how)
	{
		List<int> calls = [];

		DbResult<int[]> result = await SelectAsync(mode, array, Items(0, 1, 2), FailingMap(at, how, calls), completesAtOnce: false);

		Assert.Same(Boom, result.Error);
		Assert.Equal(Enumerable.Range(0, at + 1), calls);
	}

	[Theory]
	[MemberData(nameof(Failures))]
	public static async Task WhereAsync_TheFirstItemThatFails_IsTheFailure_AndLaterItemsAreNotRun(Mode mode, bool array, int at, int how)
	{
		List<int> calls = [];

		DbResult<int[]> result = await WhereAsync(mode, array, Items(0, 1, 2), FailingTest(at, how, calls), completesAtOnce: false);

		Assert.Same(Boom, result.Error);
		Assert.Equal(Enumerable.Range(0, at + 1), calls);
	}

	// ---- a cancellation is not a case ----

	static OperationCanceledException CanceledWithItsOwnToken()
	{
		using CancellationTokenSource source = new();
		source.Cancel();
		return new(source.Token);
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task ACancellationWithItsTokenCanceled_IsThrown_ByBoth(Mode mode, bool array)
	{
		OperationCanceledException canceled = CanceledWithItsOwnToken();
		List<int> calls = [];

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await SelectAsync<int, int>(mode, array, Items(0, 1, 2), async x =>
			{
				calls.Add(x);
				await Task.Yield();
				throw canceled;
			}, completesAtOnce: false));
		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await WhereAsync<int>(mode, array, Items(0, 1, 2), x => throw canceled, completesAtOnce: false));

		Assert.Equal([0], calls);
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task ACancellationWithNoTokenCanceled_IsTheFailure_ForBoth(Mode mode, bool array)
	{
		using CancellationTokenSource other = new();
		OperationCanceledException uncanceled = new(other.Token);

		DbResult<int[]> selected = await SelectAsync<int, int>(mode, array, Items(0, 1), _ => throw uncanceled);
		DbResult<int[]> filtered = await WhereAsync(mode, array, Items(0, 1), async _ =>
		{
			await Task.Yield();
			throw uncanceled;
		}, completesAtOnce: false);

		Assert.Same(uncanceled, selected.Error);
		Assert.Same(uncanceled, filtered.Error);
	}

	[Fact]
	public static async Task AReceiverTaskThatFaultedWithACanceledToken_IsThrown_AndTheFunctionIsNotCalled()
	{
		using CancellationTokenSource source = new();
		source.Cancel();
		int calls = 0;
		ValueTask<DbResult<List<int>>> list = new(Task.FromCanceled<DbResult<List<int>>>(source.Token));
		ValueTask<DbResult<int[]>> array = new(Task.FromCanceled<DbResult<int[]>>(source.Token));

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await list.SelectAsync(x =>
		{
			calls++;
			return new ValueTask<int>(x);
		}));
		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await array.WhereAsync(x =>
		{
			calls++;
			return new ValueTask<bool>(true);
		}));

		Assert.Equal(0, calls);
	}

	// ---- a missing function is refused at the call ----

	[Fact]
	public static void AMissingFunction_IsRefusedAtTheCall_OnBothReceivers()
	{
		DbResult<List<int>> list = new([1]);
		DbResult<int[]> array = new([1]);
		ValueTask<DbResult<List<int>>> listTask = new(list);
		ValueTask<DbResult<int[]>> arrayTask = new(array);

		Assert.Equal("map", Assert.Throws<ArgumentNullException>(() => list.SelectAsync((Func<int, ValueTask<string>>)null!)).ParamName);
		Assert.Equal("test", Assert.Throws<ArgumentNullException>(() => list.WhereAsync((Func<int, ValueTask<bool>>)null!)).ParamName);
		Assert.Equal("map", Assert.Throws<ArgumentNullException>(() => array.SelectAsync((Func<int, ValueTask<string>>)null!)).ParamName);
		Assert.Equal("test", Assert.Throws<ArgumentNullException>(() => array.WhereAsync((Func<int, ValueTask<bool>>)null!)).ParamName);
		Assert.Equal("map", Assert.Throws<ArgumentNullException>(() => listTask.SelectAsync((Func<int, ValueTask<string>>)null!)).ParamName);
		Assert.Equal("test", Assert.Throws<ArgumentNullException>(() => listTask.WhereAsync((Func<int, ValueTask<bool>>)null!)).ParamName);
		Assert.Equal("map", Assert.Throws<ArgumentNullException>(() => arrayTask.SelectAsync((Func<int, ValueTask<string>>)null!)).ParamName);
		Assert.Equal("test", Assert.Throws<ArgumentNullException>(() => arrayTask.WhereAsync((Func<int, ValueTask<bool>>)null!)).ParamName);
	}

	// ---- the synchronous forms are untouched ----

	[Fact]
	public static async Task Select_WithAnAsyncLambda_StaysLinqs_AListOfTasks_WithNoException()
	{
		DbResult<List<int>> list = new([1, 2]);
		DbResult<int[]> array = new([1, 2]);

		DbResult<List<Task<int>>> onList = list.Select(static async x => x * 10);
		DbResult<Task<int>[]> onArray = array.Select(static async x => x * 10);
		DbResult<List<Task<int>>> onTask = await new ValueTask<DbResult<List<int>>>(list).Select(static async x => x * 10);

		int[] expected = [10, 20];
		Assert.Equal(expected, await Task.WhenAll(onList.OrThrow()));
		Assert.Equal(expected, await Task.WhenAll(onArray.OrThrow()));
		Assert.Equal(expected, await Task.WhenAll(onTask.OrThrow()));
	}

	// ---- binding: what compiles, what does not, with Core's reader SelectAsync in scope ----

	sealed record Post(int Id, string Title);

	static ValueTask<string> TitleTask(Post post) => new(post.Title);

	static ValueTask<bool> IsFirst(Post post) => new(post.Id == 1);

	[Fact]
	public static async Task TheAwaitedShapes_Bind_OnBothReceiversAndBothCollections()
	{
		Post[] items = [new(1, "one"), new(2, "two")];
		DbResult<List<Post>> list = new([.. items]);
		DbResult<Post[]> array = new(items);
		ValueTask<DbResult<List<Post>>> listTask = new(list);
		ValueTask<DbResult<Post[]>> arrayTask = new(array);

		ValueTask<DbResult<List<string>>> a1 = list.SelectAsync(async p => p.Title);
		ValueTask<DbResult<List<string>>> a2 = list.SelectAsync(async ValueTask<string> (Post p) => p.Title);
		ValueTask<DbResult<List<string>>> a3 = list.SelectAsync(p => new ValueTask<string>(p.Title));
		ValueTask<DbResult<List<string>>> a4 = list.SelectAsync(TitleTask);
		ValueTask<DbResult<List<Post>>> w1 = list.WhereAsync(async p => p.Id == 1);
		ValueTask<DbResult<List<Post>>> w2 = list.WhereAsync(async ValueTask<bool> (Post p) => p.Id == 1);
		ValueTask<DbResult<List<Post>>> w3 = list.WhereAsync(p => new ValueTask<bool>(p.Id == 1));
		ValueTask<DbResult<List<Post>>> w4 = list.WhereAsync(IsFirst);

		ValueTask<DbResult<Post[]>> w5 = array.WhereAsync(IsFirst);
		ValueTask<DbResult<string[]>> a5 = array.SelectAsync(TitleTask);
		ValueTask<DbResult<List<string>>> a6 = listTask.SelectAsync(async p => p.Title);
		ValueTask<DbResult<Post[]>> w6 = arrayTask.WhereAsync(async p => p.Id == 1);
		ValueTask<DbResult<string[]>> a7 = arrayTask.SelectAsync(TitleTask);
		ValueTask<DbResult<List<Post>>> w7 = listTask.WhereAsync(IsFirst);

		foreach (ValueTask<DbResult<List<string>>> task in new[] { a1, a2, a3, a4, a6 })
		{
			Assert.Equal(["one", "two"], (await task).OrThrow());
		}

		foreach (ValueTask<DbResult<List<Post>>> task in new[] { w1, w2, w3, w4, w7 })
		{
			Assert.Equal([items[0]], (await task).OrThrow());
		}

		Assert.Equal([items[0]], (await w5).OrThrow());
		Assert.Equal([items[0]], (await w6).OrThrow());
		Assert.Equal(["one", "two"], (await a5).OrThrow());
		Assert.Equal(["one", "two"], (await a7).OrThrow());
	}

	static void AssertErrors(List<string> mismatches, string body, params string[] ids)
	{
		var found = ShapeCompileTests.Diagnose(body);
		string[] errors = [.. found.Where(static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error).Select(static d => d.Id).Distinct().Order()];

		if (!ids.Order().SequenceEqual(errors))
		{
			mismatches.Add($"{body} => expected [{string.Join(", ", ids)}], got [{string.Join(", ", errors)}]: {ShapeCompileTests.Show(found)}");
		}
	}

	// Which error Roslyn reports depends on the receiver and on Core's reader SelectAsync that is also in scope, so what is pinned is that the call does not compile.
	static void AssertRefused(List<string> mismatches, string body)
	{
		var found = ShapeCompileTests.Diagnose(body);

		if (!found.Any(static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error))
		{
			mismatches.Add($"{body} => compiled");
		}
	}
	[Fact]
	public static void APlainFunction_ATaskFunction_AndATaskMethodGroup_DoNotCompile()
	{
		List<string> bad = [];

		foreach (string receiver in new[] { "DbResult<List<Post>> r", "ValueTask<DbResult<List<Post>>> r", "DbResult<Post[]> r", "ValueTask<DbResult<Post[]>> r" })
		{
			string head = $"static Task<string> TitleOf(Post p) => Task.FromResult(p.Title); static void M({receiver}) {{ ";

			AssertRefused(bad, $"{head}r.SelectAsync(p => p.Title); }}");
			AssertRefused(bad, $"{head}r.SelectAsync(async Task<string> (Post p) => p.Title); }}");
			AssertRefused(bad, $"{head}r.SelectAsync(TitleOf); }}");
			AssertRefused(bad, $"{head}r.WhereAsync(p => p.Id == 1); }}");
			AssertRefused(bad, $"{head}r.WhereAsync(async Task<bool> (Post p) => true); }}");
		}

		Assert.True(bad.Count == 0, string.Join(Environment.NewLine, bad));
	}

	[Fact]
	public static void ACallOnAResult_BindsThisMethod_WithCoresReaderSelectAsyncInScope()
	{
		// Core's reader SelectAsync is in the same namespace: a result and a reader never meet, so nothing is ambiguous.
		var found = ShapeCompileTests.Diagnose("""
			static ValueTask<DbResult<List<string>>> M(DbResult<List<Post>> r) => r.SelectAsync(async p => p.Title);
			static ValueTask<DbResult<Post[]>> N(ValueTask<DbResult<Post[]>> t) => t.WhereAsync(async p => p.Id > 0);
			""");

		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}

	// ---- laws, each also against the synchronous form with the same function ----

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task SelectAsync_OfTheIdentity_GivesAnEqualCollection_AndComposes_LikeSelect(Mode mode, bool array)
	{
		DbResult<int[]> input = Items(1, 2, 3, 4);
		static int F(int x) => x + 1;
		static int G(int x) => x * 3;

		Func<int, int> f = F;
		Func<int, int> g = G;

		DbResult<int[]> identity = await SelectAsync(mode, array, input, static x => new ValueTask<int>(x));
		DbResult<int[]> twice = await SelectAsync(mode, array, await SelectAsync(mode, array, input, x => new ValueTask<int>(f(x))), x => new ValueTask<int>(g(x)));
		DbResult<int[]> once = await SelectAsync(mode, array, input, x => new ValueTask<int>(g(f(x))));

		Assert.Equal(input.OrThrow(), identity.OrThrow());
		Assert.Equal(once.OrThrow(), twice.OrThrow());
		Assert.Equal(input.Select(f).Select(g).OrThrow(), twice.OrThrow());
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task WhereAsync_OfAlwaysTrue_GivesAnEqualCollection_OfAlwaysFalse_AnEmptyOne_LikeWhere(Mode mode, bool array)
	{
		DbResult<int[]> input = Items(1, 2, 3, 4);

		DbResult<int[]> all = await WhereAsync(mode, array, input, static x => new ValueTask<bool>(true));
		DbResult<int[]> nothing = await WhereAsync(mode, array, input, static x => new ValueTask<bool>(false));

		Assert.Equal(input.OrThrow(), all.OrThrow());
		Assert.True(nothing.IsSuccess);
		Assert.Empty(nothing.OrThrow());
		Assert.Equal(input.Where(static x => true).OrThrow(), all.OrThrow());
		Assert.Empty(input.Where(static x => false).OrThrow());
	}

	[Theory]
	[MemberData(nameof(ModesAndKinds))]
	public static async Task NoRow_AFailure_AndAnUnassignedResult_PassThrough_AsTheSameCase_AndTheSameExceptionObject(Mode mode, bool array)
	{
		var ex = new InvalidOperationException("same");
		var failed = new DbResult<int[]>(ex);

		DbResult<int[]> none = await SelectAsync(mode, array, new DbResult<int[]>(new None()), static x => new ValueTask<int>(x));
		DbResult<int[]> failure = await WhereAsync(mode, array, failed, static x => new ValueTask<bool>(true));
		DbResult<int[]> failureSelected = await SelectAsync(mode, array, failed, static x => new ValueTask<int>(x));
		DbResult<int[]> unassigned = await SelectAsync(mode, array, default(DbResult<int[]>), static x => new ValueTask<int>(x));

		Assert.True(none.IsNone);
		Assert.Same(ex, failure.Error);
		Assert.Same(ex, failureSelected.Error);
		Assert.Equal(NeverAssigned, unassigned.Error!.Message);
	}
}