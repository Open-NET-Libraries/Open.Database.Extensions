#pragma warning disable CA2012 // The operators measured here complete on the calling thread; a ValueTask that is stored is not awaited twice.

namespace Open.Database.Extensions.Unions.Tests;

// What the operators that await a function allocate when the function completes at once, with a static lambda: nothing, on both receivers.
// Measured as AllocationTests measures, on the calling thread, after warm-up, in the collection that runs alone.
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class AsyncAllocationTests
{
	static readonly DbResult<int> Five = new(5);
	static readonly DbResult<int> NoRow = new(new None());
	static readonly DbResult<int> Failed = new(new InvalidOperationException("x"));

	static ValueTask<DbResult<T>> Completed<T>(DbResult<T> result) => new(result);

	[Fact]
	public static void ThenDo_WithAFunctionThatCompletesAtOnce_AllocatesNothing_OnBothReceivers()
	{
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Five.ThenDo(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Five.ThenDo(Sink<int>.Value, static (s, x) => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Five).ThenDo(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Five).ThenDo(Sink<int>.Value, static (s, x) => ValueTask.CompletedTask));
	}

	[Fact]
	public static void OnFailure_WithAFunctionThatCompletesAtOnce_AllocatesNothing_OnBothReceivers()
	{
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Failed.OnFailure(static ex => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Failed.OnFailure(Sink<int>.Value, static (s, ex) => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Failed).OnFailure(static ex => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Failed).OnFailure(Sink<int>.Value, static (s, ex) => ValueTask.CompletedTask));
	}

	[Fact]
	public static void TheAsyncForms_OnTheStatesThatSkipTheFunction_AllocateNothing()
	{
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = NoRow.ThenDo(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Failed.ThenDo(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Five.OnFailure(static ex => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(NoRow).ThenDo(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Five).OnFailure(static ex => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = NoRow.Then(static x => new ValueTask<int>(x)));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Failed.Then(static x => new ValueTask<DbResult<int>>(new DbResult<int>(x))));
	}

	// The three Then overloads that await: on the completed path each costs what the existing Then on the task receiver costs, which is the reference.
	[Fact]
	public static void Then_WithAFunctionThatCompletesAtOnce_CostsWhatTheExistingTaskReceiverFormCosts()
	{
		const int iterations = 10_000;
		ValueTask<DbResult<int>> task = Completed(Five);

		long reference = Alloc.Measure(() => Sink<ValueTask<DbResult<int>>>.Value = task.Then(static x => new ValueTask<DbResult<int>>(new DbResult<int>(x + 1))), iterations);
		long onTaskOfValue = Alloc.Measure(() => Sink<ValueTask<DbResult<int>>>.Value = task.Then(static x => new ValueTask<int>(x + 1)), iterations);
		long onResultOfValue = Alloc.Measure(() => Sink<ValueTask<DbResult<int>>>.Value = Five.Then(static x => new ValueTask<int>(x + 1)), iterations);
		long onResultOfResult = Alloc.Measure(() => Sink<ValueTask<DbResult<int>>>.Value = Five.Then(static x => new ValueTask<DbResult<int>>(new DbResult<int>(x + 1))), iterations);

		Alloc.Report($"ALLOC Then, completed path, bytes per call: existing task-receiver form {reference / (double)iterations:0.##}; task receiver, ValueTask<U> {onTaskOfValue / (double)iterations:0.##}; result, ValueTask<U> {onResultOfValue / (double)iterations:0.##}; result, ValueTask<DbResult<U>> {onResultOfResult / (double)iterations:0.##}");

		Assert.Equal(reference, onTaskOfValue);
		Assert.Equal(reference, onResultOfValue);
		Assert.Equal(reference, onResultOfResult);
		Assert.Equal(0L, reference);
	}

	// Exact equality with the synchronous form is a Release claim: a Debug build allocates a class for each async state machine.
#if DEBUG
	const bool DebugBuild = true;
#else
	const bool DebugBuild = false;
#endif

	static readonly DbResult<List<int>> List = new(new List<int> { 1, 2, 3, 4 });
	static readonly DbResult<int[]> Array = new(new[] { 1, 2, 3, 4 });

	// SelectAsync and WhereAsync, when every function completes at once: a list costs what the synchronous form costs, and so does SelectAsync on an array.
	// WhereAsync on an array shares the synchronous form's keep-and-trim, so it costs no more.
	[Fact]
	public static void SelectAsyncAndWhereAsync_WhenEveryFunctionCompletesAtOnce_CostWhatTheSynchronousFormsCost()
	{
		Assert.SkipWhen(DebugBuild, "Release only.");

		const int iterations = 10_000;

		long selectList = Alloc.Measure(() => Sink<DbResult<List<int>>>.Value = List.Select(static x => x + 1), iterations);
		long selectListAsync = Alloc.Measure(() => Sink<ValueTask<DbResult<List<int>>>>.Value = List.SelectAsync(static x => new ValueTask<int>(x + 1)), iterations);
		long selectListTask = Alloc.Measure(() => Sink<ValueTask<DbResult<List<int>>>>.Value = Completed(List).SelectAsync(static x => new ValueTask<int>(x + 1)), iterations);
		long whereList = Alloc.Measure(() => Sink<DbResult<List<int>>>.Value = List.Where(static x => x > 1), iterations);
		long whereListAsync = Alloc.Measure(() => Sink<ValueTask<DbResult<List<int>>>>.Value = List.WhereAsync(static x => new ValueTask<bool>(x > 1)), iterations);
		long selectArray = Alloc.Measure(() => Sink<DbResult<int[]>>.Value = Array.Select(static x => x + 1), iterations);
		long selectArrayAsync = Alloc.Measure(() => Sink<ValueTask<DbResult<int[]>>>.Value = Array.SelectAsync(static x => new ValueTask<int>(x + 1)), iterations);
		long whereArray = Alloc.Measure(() => Sink<DbResult<int[]>>.Value = Array.Where(static x => x > 1), iterations);
		long whereArrayAsync = Alloc.Measure(() => Sink<ValueTask<DbResult<int[]>>>.Value = Array.WhereAsync(static x => new ValueTask<bool>(x > 1)), iterations);

		Alloc.Report($"ALLOC SelectAsync/WhereAsync, completed path, bytes per call (synchronous form in brackets): Select list {selectListAsync / (double)iterations:0.##} [{selectList / (double)iterations:0.##}]; Select list on a task {selectListTask / (double)iterations:0.##}; Where list {whereListAsync / (double)iterations:0.##} [{whereList / (double)iterations:0.##}]; Select array {selectArrayAsync / (double)iterations:0.##} [{selectArray / (double)iterations:0.##}]; Where array {whereArrayAsync / (double)iterations:0.##} [{whereArray / (double)iterations:0.##}]");

		Assert.Equal(selectList, selectListAsync);
		Assert.Equal(selectList, selectListTask);
		Assert.Equal(whereList, whereListAsync);
		Assert.Equal(selectArray, selectArrayAsync);
		Assert.True(whereArrayAsync <= whereArray, $"WhereAsync on an array allocated {whereArrayAsync / (double)iterations:0.##} B per call, the synchronous form {whereArray / (double)iterations:0.##} B.");
	}
}