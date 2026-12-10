using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

static partial class DbResultOps
{
	// ---- Leaving: the result cannot be a failure, so what a delegate throws is not caught ----

	public static DbResult<U> ThenMapLeaving<T, U>(
		DbResult<T> result,
		Func<T, U> map)
		=> result.IsSuccess
			? new DbResult<U>(map(result.GetValue()))
			: result.Forward<U>();

	public static DbResult<U> ThenNextLeaving<T, TNext, U>(
		DbResult<T> result,
		Func<T, TNext> next)
		where TNext : struct, IResultShape<TNext, U>
		=> result.IsSuccess
			? next(result.GetValue()).Core
			: result.Forward<U>();

	public static ValueTask<TOut> ThenMapLeavingAsync<TOut, T, U>(
		DbResult<T> result,
		Func<T, ValueTask<U>> map)
		where TOut : struct, IResultShape<TOut, U>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<U>()));
		}

		ValueTask<U> step = map(result.GetValue());

		return step.IsCompletedSuccessfully
			? new(TOut.Wrap(new DbResult<U>(step.Result)))
			: MapLeaving<TOut, U>(step);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> MapLeaving<TOut, U>(ValueTask<U> step)
		where TOut : struct, IResultShape<TOut, U>
		=> TOut.Wrap(new DbResult<U>(await step.ConfigureAwait(false)));

	public static ValueTask<TOut> ThenNextLeavingAsync<TOut, T, U>(
		DbResult<T> result,
		Func<T, ValueTask<TOut>> next)
		where TOut : struct, IResultShape<TOut, U>
		=> result.IsSuccess
			? next(result.GetValue())
			: new(TOut.Wrap(result.Forward<U>()));

	public static DbResult<T> OnlyIfLeaving<T>(
		DbResult<T> result,
		Func<T, bool> test)
		=> !result.IsSuccess || test(result.GetValue())
			? result
			: new DbResult<T>(new None());

	public static DbResult<T> OnSuccessLeaving<T>(
		DbResult<T> result,
		Action<T> action)
	{
		if (result.IsSuccess)
		{
			action(result.GetValue());
		}

		return result;
	}

	public static DbResult<T> OnSuccessLeaving<T, TState>(
		DbResult<T> result,
		TState state,
		Action<TState, T> action)
	{
		if (result.IsSuccess)
		{
			action(state, result.GetValue());
		}

		return result;
	}

	public static DbResult<T> OnNoneLeaving<T>(
		DbResult<T> result,
		Action action)
	{
		if (result.IsNone)
		{
			action();
		}

		return result;
	}

	public static DbResult<T> OnNoneLeaving<T, TState>(
		DbResult<T> result,
		TState state,
		Action<TState> action)
	{
		if (result.IsNone)
		{
			action(state);
		}

		return result;
	}

	public static ValueTask<TOut> OnSuccessLeavingAsync<TOut, T>(
		DbResult<T> result,
		Func<T, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
		=> result.IsSuccess
			? AwaitedLeaving<TOut, T>(result, action(result.GetValue()))
			: new(TOut.Wrap(result));

	public static ValueTask<TOut> OnSuccessLeavingAsync<TOut, T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, T, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
		=> result.IsSuccess
			? AwaitedLeaving<TOut, T>(result, action(state, result.GetValue()))
			: new(TOut.Wrap(result));

	public static ValueTask<TOut> OnNoneLeavingAsync<TOut, T>(
		DbResult<T> result,
		Func<ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
		=> result.IsNone
			? AwaitedLeaving<TOut, T>(result, action())
			: new(TOut.Wrap(result));

	public static ValueTask<TOut> OnNoneLeavingAsync<TOut, T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, ValueTask> action)
		where TOut : struct, IResultShape<TOut, T>
		=> result.IsNone
			? AwaitedLeaving<TOut, T>(result, action(state))
			: new(TOut.Wrap(result));

	static ValueTask<TOut> AwaitedLeaving<TOut, T>(DbResult<T> result, ValueTask step)
		where TOut : struct, IResultShape<TOut, T>
	{
		if (step.IsCompletedSuccessfully)
		{
			step.GetAwaiter().GetResult();
			return new(TOut.Wrap(result));
		}

		return AwaitedStepLeaving<TOut, T>(result, step);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> AwaitedStepLeaving<TOut, T>(DbResult<T> result, ValueTask step)
		where TOut : struct, IResultShape<TOut, T>
	{
		await step.ConfigureAwait(false);
		return TOut.Wrap(result);
	}

	public static DbResult<T> OrElseNoneLeaving<T, TNext>(
		DbResult<T> result,
		Func<TNext> next)
		where TNext : struct, IResultShape<TNext, T>
		=> result.IsNone
			? next().Core
			: result;

	public static ValueTask<TOut> OrElseNoneLeavingAsync<TOut, T>(
		DbResult<T> result,
		Func<ValueTask<TOut>> next)
		where TOut : struct, IResultShape<TOut, T>
		=> result.IsNone
			? next()
			: new(TOut.Wrap(result));

	// The catch-all Catch of a DbResult: the failure case is gone from what it returns. A never-assigned result is a defect in the caller's code, and passes through.
	public static DbResult<T> CatchAll<T>(
		DbResult<T> result,
		Func<Exception, T> recover)
		=> !result.IsFailure || result.IsUnassigned
			? result
			: new DbResult<T>(recover(result.Error));
}
