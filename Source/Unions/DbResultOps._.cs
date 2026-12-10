using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

/// <summary>
/// What the operators of <see cref="DbResultExtensions"/> and <see cref="DbResultTaskExtensions"/> do, without their guards: the public methods check their arguments once, and call these.
/// </summary>
/// <remarks>
/// The three result types share these: a <see cref="DbTry{T}"/> and a <see cref="DbOption{T}"/> hold a <see cref="DbResult{T}"/>, and <see cref="IResultShape{TSelf, T}"/> reads and makes them.
/// An operator whose result can be a failure turns what its delegate throws into that case, except an <see cref="OperationCanceledException"/> whose own token is canceled, which passes through (<see cref="TryRun.IsCase"/>).
/// An operator whose result cannot be a failure, or is a plain value, lets it leave the chain (the "leaving" members).
/// A collapse operator throws a failure with its original stack.
/// </remarks>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Roslynator", "RCS1229:Use async/await when necessary")]
static partial class DbResultOps
{
	// ---- Then, OnlyIf, Catch ----

	public static DbResult<U> ThenMap<T, U>(
		DbResult<T> result,
		Func<T, U> map)
	{
		if (!result.IsSuccess)
		{
			return result.Forward<U>();
		}

		try
		{
			return new DbResult<U>(map(result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<U>(ex);
		}
	}

	public static DbResult<U> ThenNext<T, TNext, U>(
		DbResult<T> result,
		Func<T, TNext> next)
		where TNext : struct, IResultShape<TNext, U>
	{
		if (!result.IsSuccess)
		{
			return result.Forward<U>();
		}

		try
		{
			return next(result.GetValue()).Core;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<U>(ex);
		}
	}

	public static ValueTask<TOut> ThenNextAsync<TOut, T, TNext, U>(
		DbResult<T> result,
		Func<T, ValueTask<TNext>> next)
		where TOut : struct, IResultShape<TOut, U>
		where TNext : struct, IResultShape<TNext, U>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<U>()));
		}

		try
		{
			return SettleAs<TOut, TNext, U>(next(result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<U>(ex)));
		}
	}

	public static ValueTask<TOut> ThenMapAsync<TOut, T, U>(
		DbResult<T> result,
		Func<T, ValueTask<U>> map)
		where TOut : struct, IResultShape<TOut, U>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<U>()));
		}

		try
		{
			ValueTask<U> step = map(result.GetValue());

			return step.IsCompletedSuccessfully
				? new(TOut.Wrap(new DbResult<U>(step.Result)))
				: MapAwaited<TOut, U>(step);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<U>(ex)));
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> MapAwaited<TOut, U>(ValueTask<U> step)
		where TOut : struct, IResultShape<TOut, U>
	{
		try
		{
			return TOut.Wrap(new DbResult<U>(await step.ConfigureAwait(false)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<U>(ex));
		}
	}

	public static DbResult<T> OnlyIf<T>(
		DbResult<T> result,
		Func<T, bool> test)
	{
		if (!result.IsSuccess)
		{
			return result;
		}

		try
		{
			return test(result.GetValue()) ? result : new DbResult<T>(new None());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> Catch<T, TException>(
		DbResult<T> result,
		Func<TException, T> recover)
		where TException : Exception
	{
		if (result.IsUnassigned || result.Error is not TException error)
		{
			return result;
		}

		try
		{
			return new DbResult<T>(recover(error));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	// ---- OnSuccess, OnNone, OnFailure, OrElse ----

	public static DbResult<T> OnSuccess<T>(
		DbResult<T> result,
		Action<T> action)
	{
		if (!result.IsSuccess)
		{
			return result;
		}

		try
		{
			action(result.GetValue());
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OnSuccess<T, TState>(
		DbResult<T> result,
		TState state,
		Action<TState, T> action)
	{
		if (!result.IsSuccess)
		{
			return result;
		}

		try
		{
			action(state, result.GetValue());
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OnNone<T>(
		DbResult<T> result,
		Action action)
	{
		if (!result.IsNone)
		{
			return result;
		}

		try
		{
			action();
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OnNone<T, TState>(
		DbResult<T> result,
		TState state,
		Action<TState> action)
	{
		if (!result.IsNone)
		{
			return result;
		}

		try
		{
			action(state);
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}
	public static DbResult<T> OnFailure<TShape, T>(
		DbResult<T> result,
		Action<Exception> action)
		where TShape : struct, IResultShape<TShape, T>
	{
		if (!result.IsFailure)
		{
			return result;
		}

		try
		{
			action(ErrorOf<TShape, T>(result));
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OnFailure<TShape, T, TState>(
		DbResult<T> result,
		TState state,
		Action<TState, Exception> action)
		where TShape : struct, IResultShape<TShape, T>
	{
		if (!result.IsFailure)
		{
			return result;
		}

		try
		{
			action(state, ErrorOf<TShape, T>(result));
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	// The exception of a failure, with the message of its own type for a result that was never assigned.
	static Exception ErrorOf<TShape, T>(DbResult<T> result)
		where TShape : struct, IResultShape<TShape, T>
		=> result.IsUnassigned
			? new InvalidOperationException(TShape.NeverAssignedMessage)
			: result.Error!;

	public static ValueTask<TOut> OnSuccessAsync<TOut, T>(
		DbResult<T> result,
		Func<T, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return Awaited<TOut, T>(result, action(result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	public static ValueTask<TOut> OnSuccessAsync<TOut, T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, T, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return Awaited<TOut, T>(result, action(state, result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	public static ValueTask<TOut> OnNoneAsync<TOut, T>(
		DbResult<T> result,
		Func<ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsNone)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return Awaited<TOut, T>(result, action());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	public static ValueTask<TOut> OnNoneAsync<TOut, T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsNone)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return Awaited<TOut, T>(result, action(state));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	public static ValueTask<TOut> OnFailureAsync<TOut, T>(
		DbResult<T> result,
		Func<Exception, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsFailure)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return Awaited<TOut, T>(result, action(ErrorOf<TOut, T>(result)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	public static ValueTask<TOut> OnFailureAsync<TOut, T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, Exception, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsFailure)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return Awaited<TOut, T>(result, action(state, ErrorOf<TOut, T>(result)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	// A step that has completed is done at once, with nothing allocated. Any other is awaited, and what it threw becomes the failure case, except a cancellation.
	static ValueTask<TOut> Awaited<TOut, T>(DbResult<T> result, ValueTask step)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (step.IsCompletedSuccessfully)
		{
			step.GetAwaiter().GetResult();
			return new(TOut.Wrap(result));
		}

		return AwaitedStep<TOut, T>(result, step);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> AwaitedStep<TOut, T>(DbResult<T> result, ValueTask step)
		where TOut : struct, IResultShape<TOut, T>
	{
		try
		{
			await step.ConfigureAwait(false);
			return TOut.Wrap(result);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<T>(ex));
		}
	}

	// A failure goes to the other step. A never-assigned result is a defect in the caller's code: it passes through, as it does through Catch.
	public static DbResult<T> OrElseError<T, TNext>(
		DbResult<T> result,
		Func<Exception, TNext> next)
		where TNext : struct, IResultShape<TNext, T>
	{
		if (!result.IsFailure || result.IsUnassigned)
		{
			return result;
		}

		try
		{
			return next(result.Error).Core;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OrElseNone<T, TNext>(
		DbResult<T> result,
		Func<TNext> next)
		where TNext : struct, IResultShape<TNext, T>
	{
		if (!result.IsNone)
		{
			return result;
		}

		try
		{
			return next().Core;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OrElseValue<T>(
		DbResult<T> result,
		Func<T> next)
	{
		if (!result.IsNone)
		{
			return result;
		}

		try
		{
			return new DbResult<T>(next());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static ValueTask<TOut> OrElseNoneAsync<TOut, T>(
		DbResult<T> result,
		Func<ValueTask<TOut>> next)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (!result.IsNone)
		{
			return new(TOut.Wrap(result));
		}

		try
		{
			return SettleAs<TOut, TOut, T>(next());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T>(ex)));
		}
	}

	// ---- Tasks ----
	// Every async method behind the operators uses the pooling builder, as TryRun.Await does and for its reason: a step that waits takes its state machine from the runtime's small cache.
	// It relies on the ordinary rule that a ValueTask is awaited once.

	// A result's task that has completed is taken at once. Any other (and one that faulted) is awaited, and what it threw becomes the failure case, except a cancellation.
	static ValueTask<TOut> SettleAs<TOut, TIn, T>(ValueTask<TIn> task)
		where TOut : struct, IResultShape<TOut, T>
		where TIn : struct, IResultShape<TIn, T>
		=> task.IsCompletedSuccessfully
			? new(TOut.Wrap(task.Result.Core))
			: SettledAs<TOut, TIn, T>(task);

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> SettledAs<TOut, TIn, T>(ValueTask<TIn> task)
		where TOut : struct, IResultShape<TOut, T>
		where TIn : struct, IResultShape<TIn, T>
	{
		try
		{
			return TOut.Wrap((await task.ConfigureAwait(false)).Core);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<T>(ex));
		}
	}

	// The source of a chain that can fail: what its task threw becomes the failure case. A DbOption's task cannot fail into a case, and is awaited as it is.
	// An awaitable rather than a task: the operator's own method awaits the input, so settling it adds no state machine.
	public static SettledAwaitable<DbResult<T>, T> Settled<T>(ValueTask<DbResult<T>> task)
		=> new(task);

	public static SettledAwaitable<DbTry<T>, T> Settled<T>(ValueTask<DbTry<T>> task)
		=> new(task);

	public readonly struct SettledAwaitable<TIn, T>(ValueTask<TIn> task)
		where TIn : struct, IResultShape<TIn, T>
	{
		public SettledAwaiter<TIn, T> ConfigureAwait(bool continueOnCapturedContext)
			=> new(task.ConfigureAwait(continueOnCapturedContext).GetAwaiter());
	}

	public readonly struct SettledAwaiter<TIn, T>(
		ConfiguredValueTaskAwaitable<TIn>.ConfiguredValueTaskAwaiter awaiter)
		: ICriticalNotifyCompletion
		where TIn : struct, IResultShape<TIn, T>
	{
		public bool IsCompleted
			=> awaiter.IsCompleted;

		public SettledAwaiter<TIn, T> GetAwaiter()
			=> this;

		public void OnCompleted(Action continuation)
			=> awaiter.OnCompleted(continuation);

		public void UnsafeOnCompleted(Action continuation)
			=> awaiter.UnsafeOnCompleted(continuation);

		public DbResult<T> GetResult()
		{
			try
			{
				return awaiter.GetResult().Core;
			}
			catch (Exception ex) when (TryRun.IsCase(ex))
			{
				return new DbResult<T>(ex);
			}
		}
	}
}
