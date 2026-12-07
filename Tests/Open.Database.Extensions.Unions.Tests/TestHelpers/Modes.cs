namespace Open.Database.Extensions.Unions.Tests;

/// <summary>
/// What an operator is given: a result itself, the task of one that has already completed, or the task of one that has not (it completes only when the test lets it).
/// </summary>
public enum Mode
{
	/// <summary>A <see cref="DbResult{T}"/>.</summary>
	Plain,

	/// <summary>A <see cref="ValueTask{TResult}"/> that has completed.</summary>
	Completed,

	/// <summary>A <see cref="ValueTask{TResult}"/> that is still running when the operator is called.</summary>
	Suspended,
}

/// <summary>
/// Runs an operator on each of the three inputs, so one test states what the operator does once, in a plain form and in the form of a task, completed and suspended.
/// </summary>
[ExcludeFromCodeCoverage]
public static class Modes
{
	/// <summary>The three modes, as theory data.</summary>
	public static TheoryData<Mode> All
		=> new(Mode.Plain, Mode.Completed, Mode.Suspended);

	/// <summary>The two modes that have a task.</summary>
	public static TheoryData<Mode> Tasks
		=> new(Mode.Completed, Mode.Suspended);

	/// <summary>
	/// Runs a shape-keeping operator.
	/// In <see cref="Mode.Completed"/> the task it returns must itself have completed (the operator worked synchronously);
	/// in <see cref="Mode.Suspended"/> it must not have (the operator waited for its input).
	/// <paramref name="completesAtOnce"/> is false when the operator awaits a task of its own that may suspend.
	/// </summary>
	public static async Task<DbResult<TOut>> Run<TIn, TOut>(
		Mode mode,
		DbResult<TIn> input,
		Func<DbResult<TIn>, DbResult<TOut>> plain,
		Func<ValueTask<DbResult<TIn>>, ValueTask<DbResult<TOut>>> task,
		bool completesAtOnce = true)
	{
		switch (mode)
		{
			case Mode.Plain:
				return plain(input);

			case Mode.Completed:
				{
					ValueTask<DbResult<TOut>> done = task(new(input));
					if (completesAtOnce)
					{
						Assert.True(
							done.IsCompleted,
							"The operator was given a completed task and should have completed at once.");
					}

					return await done;
				}

			default:
				{
					TaskCompletionSource<DbResult<TIn>> gate = Gate<DbResult<TIn>>();
					ValueTask<DbResult<TOut>> pending = task(new(gate.Task));
					Assert.False(
						pending.IsCompleted,
						"The operator was given a task that has not completed and cannot have completed.");
					gate.SetResult(input);
					return await pending;
				}
		}
	}

	/// <summary>
	/// Runs a shape-keeping operator that awaits a function of its own: on a result it gives a task, as on the task of one.
	/// In <see cref="Mode.Completed"/> the task must itself have completed when <paramref name="completesAtOnce"/> is true (the function completed at once, so the operator worked synchronously);
	/// in <see cref="Mode.Suspended"/> it must not have (the operator waited for its input).
	/// </summary>
	public static async Task<DbResult<TOut>> RunAsync<TIn, TOut>(
		Mode mode,
		DbResult<TIn> input,
		Func<DbResult<TIn>, ValueTask<DbResult<TOut>>> plain,
		Func<ValueTask<DbResult<TIn>>, ValueTask<DbResult<TOut>>> task,
		bool completesAtOnce = true)
	{
		switch (mode)
		{
			case Mode.Plain:
				{
					ValueTask<DbResult<TOut>> done = plain(input);
					if (completesAtOnce)
					{
						Assert.True(
							done.IsCompleted,
							"The operator was given a result and a function that completes at once, and should have completed at once.");
					}

					return await done;
				}

			case Mode.Completed:
				{
					ValueTask<DbResult<TOut>> done = task(new(input));
					if (completesAtOnce)
					{
						Assert.True(
							done.IsCompleted,
							"The operator was given a completed task and a function that completes at once, and should have completed at once.");
					}

					return await done;
				}

			default:
				{
					TaskCompletionSource<DbResult<TIn>> gate = Gate<DbResult<TIn>>();
					ValueTask<DbResult<TOut>> pending = task(new(gate.Task));
					Assert.False(
						pending.IsCompleted,
						"The operator was given a task that has not completed and cannot have completed.");
					gate.SetResult(input);
					return await pending;
				}
		}
	}
	/// <summary>
	/// Runs an operator that collapses the result to a plain value; on a task it returns a task of the value, which carries a failure.
	/// </summary>
	public static async Task<TOut> Collapse<TIn, TOut>(
		Mode mode,
		DbResult<TIn> input,
		Func<DbResult<TIn>, TOut> plain,
		Func<ValueTask<DbResult<TIn>>, ValueTask<TOut>> task)
	{
		switch (mode)
		{
			case Mode.Plain:
				return plain(input);

			case Mode.Completed:
				{
					ValueTask<TOut> done = task(new(input));
					Assert.True(
						done.IsCompleted,
						"The operator was given a completed task and should have completed at once.");
					return await done;
				}

			default:
				{
					TaskCompletionSource<DbResult<TIn>> gate = Gate<DbResult<TIn>>();
					ValueTask<TOut> pending = task(new(gate.Task));
					Assert.False(
						pending.IsCompleted,
						"The operator was given a task that has not completed and cannot have completed.");
					gate.SetResult(input);
					return await pending;
				}
		}
	}

	/// <summary>A source that completes on its own thread, so a continuation never runs inside the code that completes it.</summary>
	public static TaskCompletionSource<T> Gate<T>()
		=> new(TaskCreationOptions.RunContinuationsAsynchronously);

	/// <summary>The task of a result that has not completed: it completes after the first yield.</summary>
	public static async ValueTask<DbResult<T>> Later<T>(DbResult<T> result)
	{
		await Task.Yield();
		return result;
	}

	/// <summary>
	/// A task of <paramref name="result"/> in the given mode: <see cref="Mode.Suspended"/> is incomplete until it is awaited a moment later, the others are completed.
	/// </summary>
	public static ValueTask<DbResult<T>> Of<T>(Mode mode, DbResult<T> result)
		=> mode == Mode.Suspended
			? Later(result)
			: new(result);
}
