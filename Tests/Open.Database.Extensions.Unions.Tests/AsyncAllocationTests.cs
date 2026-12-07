#pragma warning disable CA2012 // The operators measured here complete on the calling thread; a ValueTask that is stored is not awaited twice.

namespace Open.Database.Extensions.Unions.Tests;

// What the operators that await a function allocate when the function completes at once, with a static lambda: nothing, on both receivers.
// Measured as AllocationTests measures, on the calling thread, after warm-up, in the collection that runs alone.
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class AsyncAllocationTests
{
	static readonly DbResult<int> Five = new(5);
	static readonly DbResult<int> NoneResult = new(new None());
	static readonly DbResult<int> Failed = new(new InvalidOperationException("x"));

	static ValueTask<DbResult<T>> Completed<T>(DbResult<T> result) => new(result);

	[Fact]
	public static void OnSuccess_WithAFunctionThatCompletesAtOnce_AllocatesNothing_OnBothReceivers()
	{
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Five.OnSuccess(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Five.OnSuccess(Sink<int>.Value, static (s, x) => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Five).OnSuccess(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Five).OnSuccess(Sink<int>.Value, static (s, x) => ValueTask.CompletedTask));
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
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = NoneResult.OnSuccess(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Failed.OnSuccess(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Five.OnFailure(static ex => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(NoneResult).OnSuccess(static x => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = Completed(Five).OnFailure(static ex => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = NoneResult.Then(static x => new ValueTask<int>(x)));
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
	static readonly DbResult<int[]> Array = new([1, 2, 3, 4]);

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

	// The suspended paths are reported, not asserted: the function yields once, so the operator needs a state machine, and the figures are what a user pays for the await.
	// Measured over every thread (the continuation runs on the pool), sequentially, after a warm-up.
	static async Task<double> PerCall(Func<Task> call)
	{
		const int calls = 3_000;

		for (int i = 0; i < 500; i++)
		{
			await call();
		}

		GC.Collect();
		long before = GC.GetTotalAllocatedBytes(precise: true);

		for (int i = 0; i < calls; i++)
		{
			await call();
		}

		return (GC.GetTotalAllocatedBytes(precise: true) - before) / (double)calls;
	}

	static async ValueTask<int> Yielded(int x)
	{
		await Task.Yield();
		return x + 1;
	}

	static async ValueTask<bool> YieldedTest(int x)
	{
		await Task.Yield();
		return x > 1;
	}

	[Fact]
	public static async Task TheSuspendedPaths_AreReported()
	{
		double baseline = await PerCall(static async () => await Task.Yield());
		double onSuccess = await PerCall(static async () => Sink<DbResult<int>>.Value = await Five.OnSuccess(static async x => await Task.Yield()));
		double then = await PerCall(static async () => Sink<DbResult<int>>.Value = await Five.Then(static x => Yielded(x)));
		double onFailure = await PerCall(static async () => Sink<DbResult<int>>.Value = await Failed.OnFailure(static async ex => await Task.Yield()));
		double suspendedReceiver = await PerCall(static async () => Sink<DbResult<int>>.Value = await Modes.Later(Five).Then(static x => x + 1));
		double suspendedThen = await PerCall(static async () => Sink<DbResult<int>>.Value = await Modes.Later(Five).Then(static x => Yielded(x)));
		double selectAsync = await PerCall(static async () => Sink<DbResult<List<int>>>.Value = await List.SelectAsync(static x => Yielded(x)));
		double whereAsync = await PerCall(static async () => Sink<DbResult<List<int>>>.Value = await List.WhereAsync(static x => YieldedTest(x)));
		double selectAsyncArray = await PerCall(static async () => Sink<DbResult<int[]>>.Value = await Array.SelectAsync(static x => Yielded(x)));
		double whereAsyncArray = await PerCall(static async () => Sink<DbResult<int[]>>.Value = await Array.WhereAsync(static x => YieldedTest(x)));

		Alloc.Report($"ALLOC suspended paths, bytes per call over all threads (a bare Task.Yield await costs {baseline:0.#}): OnSuccess {onSuccess:0.#}; Then(ValueTask<U>) {then:0.#}; OnFailure {onFailure:0.#}; suspended receiver, plain Then {suspendedReceiver:0.#}; suspended receiver, Then(ValueTask<U>) {suspendedThen:0.#}; SelectAsync list of 4 {selectAsync:0.#}; WhereAsync list of 4 {whereAsync:0.#}; SelectAsync array of 4 {selectAsyncArray:0.#}; WhereAsync array of 4 {whereAsyncArray:0.#}");
	}
}