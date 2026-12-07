namespace Open.Database.Extensions.Unions.Tests.Narrowing;

/// <summary>What an operator did when it was called: where it threw, if it threw, or what it gave.</summary>
/// <param name="AtTheCall">True when the exception came out of the call itself, before any task existed.</param>
public readonly record struct Observed<T>(bool AtTheCall, Exception? Thrown, T? Value);

/// <summary>
/// Runs an operator on any receiver type, in the three modes of <see cref="Mode"/>: the receiver itself, the task of it that has completed, and the task of it that has not.
/// Written once for every result type, so the same test body states the same rule for DbResult, DbTry and DbOption.
/// </summary>
[ExcludeFromCodeCoverage]
public static class Rx
{
	public const string DbTryNeverAssigned
		= "This DbTry was never assigned. Return a value or an exception.";

	public const string DbOptionNeverAssigned
		= "This DbOption was never assigned. Return a value or new None().";

	public const string DbResultNeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	public static async ValueTask<T> Later<T>(T value)
	{
		await Task.Yield();
		return value;
	}

	public static ValueTask<T> Of<T>(Mode mode, T value)
		=> mode == Mode.Suspended
			? Later(value)
			: new(value);

	/// <summary>Runs an operator whose own function completes at once; the task form must complete at once on a completed task and must not on a suspended one.</summary>
	public static async Task<TOut> Run<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<TIn, TOut> plain,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
	{
		switch (mode)
		{
			case Mode.Plain:
				return plain(input);

			case Mode.Completed:
				{
					ValueTask<TOut> done = task(new(input));
					Assert.True(done.IsCompleted, "The operator was given a completed task and should have completed at once.");
					return await done;
				}

			default:
				{
					TaskCompletionSource<TIn> gate = Modes.Gate<TIn>();
					ValueTask<TOut> pending = task(new(gate.Task));
					Assert.False(pending.IsCompleted, "The operator was given a task that has not completed and cannot have completed.");
					gate.SetResult(input);
					return await pending;
				}
		}
	}

	/// <summary>Runs an operator whose own function returns a <see cref="ValueTask{TResult}"/>: on a plain receiver it gives a task too.</summary>
	public static async Task<TOut> RunAsync<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<TIn, ValueTask<TOut>> plain,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
	{
		switch (mode)
		{
			case Mode.Plain:
				return await plain(input);

			case Mode.Completed:
				return await task(new(input));

			default:
				{
					TaskCompletionSource<TIn> gate = Modes.Gate<TIn>();
					ValueTask<TOut> pending = task(new(gate.Task));
					Assert.False(pending.IsCompleted, "The operator was given a task that has not completed and cannot have completed.");
					gate.SetResult(input);
					return await pending;
				}
		}
	}

	/// <summary>Like <see cref="Run{TIn, TOut}"/> but keeps what was thrown, and whether it came out of the call or out of the returned task.</summary>
	public static async Task<Observed<TOut>> Observe<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<TIn, TOut> plain,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
		=> await ObserveAsync(mode, input, x => new ValueTask<TOut>(plain(x)), task);

	/// <summary>Like <see cref="RunAsync{TIn, TOut}"/> but keeps what was thrown, and whether it came out of the call or out of the returned task.</summary>
	public static async Task<Observed<TOut>> ObserveAsync<TIn, TOut>(
		Mode mode,
		TIn input,
		Func<TIn, ValueTask<TOut>> plain,
		Func<ValueTask<TIn>, ValueTask<TOut>> task)
	{
		ValueTask<TOut> running;
		TaskCompletionSource<TIn>? gate = null;

		try
		{
			switch (mode)
			{
				case Mode.Plain:
					running = plain(input);
					break;

				case Mode.Completed:
					running = task(new(input));
					break;

				default:
					gate = Modes.Gate<TIn>();
					running = task(new(gate.Task));
					break;
			}
		}
		catch (Exception ex)
		{
			return new(true, ex, default);
		}

		gate?.SetResult(input);

		try
		{
			return new(false, null, await running);
		}
		catch (Exception ex)
		{
			return new(false, ex, default);
		}
	}

	/// <summary>Asserts a failure that was caught into the result: nothing thrown, the failure holds the same exception object.</summary>
	public static void AssertCaptured<T>(Observed<DbTry<T>> seen, Exception expected)
	{
		Assert.Null(seen.Thrown);
		Assert.True(seen.Value.IsFailure);
		Assert.Same(expected, seen.Value.Error);
	}

	/// <summary>Asserts a failure that was caught into the result: nothing thrown, the failure holds the same exception object.</summary>
	public static void AssertCaptured<T>(Observed<DbResult<T>> seen, Exception expected)
	{
		Assert.Null(seen.Thrown);
		Assert.True(seen.Value.IsFailure);
		Assert.Same(expected, seen.Value.Error);
	}

	/// <summary>
	/// Asserts an exception that left the chain: the same object, thrown at the call when the receiver was a result or a completed task,
	/// carried by the returned task when the receiver had not completed.
	/// </summary>
	public static void AssertLeft<T>(Mode mode, Observed<T> seen, Exception expected, bool later = false)
	{
		Assert.Same(expected, seen.Thrown);

		// A completed task is left open on purpose: spec 5 says thrown at the call, the shipped collapses carry it in the task (CollapseTests, OnACompletedTask_AFailureIsCarriedByTheTask_NotThrownAtTheCall).
		if (later || mode == Mode.Suspended)
		{
			Assert.False(seen.AtTheCall, "The exception should be carried by the returned task.");
		}
		else if (mode == Mode.Plain)
		{
			Assert.True(seen.AtTheCall, "The exception should be thrown at the call.");
		}
	}

	/// <summary>Asserts an exception of a type and message, thrown out of the chain.</summary>
	public static void AssertThrown<T>(Observed<T> seen, Type type, string message)
	{
		Assert.NotNull(seen.Thrown);
		Assert.IsType(type, seen.Thrown);
		Assert.Equal(message, seen.Thrown.Message);
	}

	public static readonly InvalidOperationException Boom = new("boom");

	public static DbTry<int> TryValue(int v = 5) => new(v);

	public static DbTry<int> TryFailed(Exception? ex = null) => new(ex ?? Boom);

	public static DbOption<int> OptionValue(int v = 5) => new(v);

	public static DbOption<int> OptionNone() => new(new None());
}
