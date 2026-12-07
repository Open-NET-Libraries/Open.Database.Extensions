using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions;

/// <summary>
/// What the operators of <see cref="DbResultExtensions"/> and <see cref="DbResultTaskExtensions"/> do, without their guards: the public methods check their arguments once, and call these.
/// </summary>
/// <remarks>
/// A shape-keeping operator turns what its delegate throws into the failure case, except an <see cref="OperationCanceledException"/> whose own token is canceled, which passes through (<see cref="TryRun.IsCase"/>).
/// A collapse operator throws a failure with its original stack and does not catch what its own delegate throws.
/// </remarks>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Roslynator", "RCS1229:Use async/await when necessary")]
static class DbResultOps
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

	public static DbResult<U> ThenNext<T, U>(
		DbResult<T> result,
		Func<T, DbResult<U>> next)
	{
		if (!result.IsSuccess)
		{
			return result.Forward<U>();
		}

		try
		{
			return next(result.GetValue());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<U>(ex);
		}
	}

	public static ValueTask<DbResult<U>> ThenNextAsync<T, U>(
		DbResult<T> result,
		Func<T, ValueTask<DbResult<U>>> next)
	{
		if (!result.IsSuccess)
		{
			return new(result.Forward<U>());
		}

		try
		{
			return Settle(next(result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<U>(ex));
		}
	}

	public static ValueTask<DbResult<U>> ThenMapAsync<T, U>(
		DbResult<T> result,
		Func<T, ValueTask<U>> map)
	{
		if (!result.IsSuccess)
		{
			return new(result.Forward<U>());
		}

		try
		{
			ValueTask<U> step = map(result.GetValue());

			return step.IsCompletedSuccessfully
				? new(new DbResult<U>(step.Result))
				: MapAwaited(step);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<U>(ex));
		}
	}

	static async ValueTask<DbResult<U>> MapAwaited<U>(ValueTask<U> step)
	{
		try
		{
			return new DbResult<U>(await step.ConfigureAwait(false));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<U>(ex);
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

	public static DbResult<T> Catch<T>(
		DbResult<T> result,
		Func<Exception, T> recover)
	{
		// A fallback must not hide a result that was never assigned.
		if (!result.IsFailure || result.IsUnassigned)
		{
			return result;
		}

		try
		{
			return new DbResult<T>(recover(result.Error!));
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

	public static DbResult<T> OnFailure<T>(
		DbResult<T> result,
		Action<Exception> action)
	{
		if (!result.IsFailure)
		{
			return result;
		}

		try
		{
			action(result.Error!);
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OnFailure<T, TState>(
		DbResult<T> result,
		TState state,
		Action<TState, Exception> action)
	{
		if (!result.IsFailure)
		{
			return result;
		}

		try
		{
			action(state, result.Error!);
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static ValueTask<DbResult<T>> OnSuccessAsync<T>(
		DbResult<T> result,
		Func<T, ValueTask> action)
	{
		if (!result.IsSuccess)
		{
			return new(result);
		}

		try
		{
			return Awaited(result, action(result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	public static ValueTask<DbResult<T>> OnSuccessAsync<T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		if (!result.IsSuccess)
		{
			return new(result);
		}

		try
		{
			return Awaited(result, action(state, result.GetValue()));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	public static ValueTask<DbResult<T>> OnNoneAsync<T>(
		DbResult<T> result,
		Func<ValueTask> action)
	{
		if (!result.IsNone)
		{
			return new(result);
		}

		try
		{
			return Awaited(result, action());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	public static ValueTask<DbResult<T>> OnNoneAsync<T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, ValueTask> action)
	{
		if (!result.IsNone)
		{
			return new(result);
		}

		try
		{
			return Awaited(result, action(state));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	public static ValueTask<DbResult<T>> OnFailureAsync<T>(
		DbResult<T> result,
		Func<Exception, ValueTask> action)
	{
		if (!result.IsFailure)
		{
			return new(result);
		}

		try
		{
			return Awaited(result, action(result.Error!));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	public static ValueTask<DbResult<T>> OnFailureAsync<T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, Exception, ValueTask> action)
	{
		if (!result.IsFailure)
		{
			return new(result);
		}

		try
		{
			return Awaited(result, action(state, result.Error!));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	// A step that has completed is done at once, with nothing allocated. Any other is awaited, and what it threw becomes the failure case, except a cancellation.
	static ValueTask<DbResult<T>> Awaited<T>(DbResult<T> result, ValueTask step)
	{
		if (step.IsCompletedSuccessfully)
		{
			step.GetAwaiter().GetResult();
			return new(result);
		}

		return AwaitedStep(result, step);
	}

	static async ValueTask<DbResult<T>> AwaitedStep<T>(DbResult<T> result, ValueTask step)
	{
		try
		{
			await step.ConfigureAwait(false);
			return result;
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OrElse<T>(
		DbResult<T> result,
		Func<Exception, DbResult<T>> next)
	{
		// A never-assigned result is a defect in the caller's code: it passes through, as it does through Catch.
		if (!result.IsFailure || result.IsUnassigned)
		{
			return result;
		}

		try
		{
			return next(result.Error!);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static DbResult<T> OrElse<T>(
		DbResult<T> result,
		Func<DbResult<T>> next)
	{
		if (!result.IsNone)
		{
			return result;
		}

		try
		{
			return next();
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}

	public static ValueTask<DbResult<T>> OrElseAsync<T>(
		DbResult<T> result,
		Func<ValueTask<DbResult<T>>> next)
	{
		if (!result.IsNone)
		{
			return new(result);
		}

		try
		{
			return Settle(next());
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T>(ex));
		}
	}

	// ---- Per item, on list and array results ----

	public static DbResult<List<U>> Select<T, U>(
		DbResult<List<T>> result,
		Func<T, U> map)
	{
		if (!result.IsSuccess)
		{
			return result.Forward<List<U>>();
		}

		try
		{
			List<T> list = result.GetValue();
			List<U> to = new(list.Count);

			foreach (T item in list)
			{
				to.Add(map(item));
			}

			return new DbResult<List<U>>(to);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<List<U>>(ex);
		}
	}

	public static DbResult<List<T>> Where<T>(
		DbResult<List<T>> result,
		Func<T, bool> test)
	{
		if (!result.IsSuccess)
		{
			return result.Forward<List<T>>();
		}

		try
		{
			List<T> to = [];

			foreach (T item in result.GetValue())
			{
				if (test(item))
				{
					to.Add(item);
				}
			}

			return new DbResult<List<T>>(to);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<List<T>>(ex);
		}
	}

	public static DbResult<U[]> Select<T, U>(
		DbResult<T[]> result,
		Func<T, U> map)
	{
		if (!result.IsSuccess)
		{
			return result.Forward<U[]>();
		}

		try
		{
			T[] array = result.GetValue();
			var to = new U[array.Length];

			for (int i = 0; i < array.Length; i++)
			{
				to[i] = map(array[i]);
			}

			return new DbResult<U[]>(to);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<U[]>(ex);
		}
	}

	public static DbResult<T[]> Where<T>(
		DbResult<T[]> result,
		Func<T, bool> test)
	{
		if (!result.IsSuccess)
		{
			return result.Forward<T[]>();
		}

		try
		{
			T[] array = result.GetValue();
			var kept = new T[array.Length];
			int count = 0;

			foreach (T item in array)
			{
				if (test(item))
				{
					kept[count++] = item;
				}
			}

			if (count != kept.Length)
			{
				Array.Resize(ref kept, count);
			}

			return new DbResult<T[]>(kept);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T[]>(ex);
		}
	}

	// ---- Per item, awaited: one item at a time, in order ----

	// A loop that stays synchronous while every function completes at once, and enters a state machine only at the first item whose task has not. The items before it have already run.

	public static ValueTask<DbResult<List<U>>> SelectAsync<T, U>(
		DbResult<List<T>> result,
		Func<T, ValueTask<U>> map)
	{
		if (!result.IsSuccess)
		{
			return new(result.Forward<List<U>>());
		}

		try
		{
			List<T> list = result.GetValue();
			List<U> to = new(list.Count);

			for (int i = 0; i < list.Count; i++)
			{
				ValueTask<U> step = map(list[i]);

				if (!step.IsCompletedSuccessfully)
				{
					return SelectRest(list, to, i, step, map);
				}

				to.Add(step.Result);
			}

			return new(new DbResult<List<U>>(to));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<List<U>>(ex));
		}
	}

	static async ValueTask<DbResult<List<U>>> SelectRest<T, U>(
		List<T> list,
		List<U> to,
		int index,
		ValueTask<U> pending,
		Func<T, ValueTask<U>> map)
	{
		try
		{
			to.Add(await pending.ConfigureAwait(false));

			for (int i = index + 1; i < list.Count; i++)
			{
				to.Add(await map(list[i]).ConfigureAwait(false));
			}

			return new DbResult<List<U>>(to);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<List<U>>(ex);
		}
	}

	public static ValueTask<DbResult<List<T>>> WhereAsync<T>(
		DbResult<List<T>> result,
		Func<T, ValueTask<bool>> test)
	{
		if (!result.IsSuccess)
		{
			return new(result.Forward<List<T>>());
		}

		try
		{
			List<T> list = result.GetValue();
			List<T> to = [];

			for (int i = 0; i < list.Count; i++)
			{
				T item = list[i];
				ValueTask<bool> step = test(item);

				if (!step.IsCompletedSuccessfully)
				{
					return WhereRest(list, to, i, step, test);
				}

				if (step.Result)
				{
					to.Add(item);
				}
			}

			return new(new DbResult<List<T>>(to));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<List<T>>(ex));
		}
	}

	static async ValueTask<DbResult<List<T>>> WhereRest<T>(
		List<T> list,
		List<T> to,
		int index,
		ValueTask<bool> pending,
		Func<T, ValueTask<bool>> test)
	{
		try
		{
			if (await pending.ConfigureAwait(false))
			{
				to.Add(list[index]);
			}

			for (int i = index + 1; i < list.Count; i++)
			{
				T item = list[i];

				if (await test(item).ConfigureAwait(false))
				{
					to.Add(item);
				}
			}

			return new DbResult<List<T>>(to);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<List<T>>(ex);
		}
	}

	[System.Diagnostics.CodeAnalysis.SuppressMessage("Roslynator", "RCS1229:Use async/await when necessary")]
	public static ValueTask<DbResult<U[]>> SelectAsync<T, U>(
		DbResult<T[]> result,
		Func<T, ValueTask<U>> map)
	{
		if (!result.IsSuccess)
		{
			return new(result.Forward<U[]>());
		}

		try
		{
			T[] array = result.GetValue();
			var to = new U[array.Length];

			for (int i = 0; i < array.Length; i++)
			{
				ValueTask<U> step = map(array[i]);

				if (!step.IsCompletedSuccessfully)
				{
					return SelectRest(array, to, i, step, map);
				}

				to[i] = step.Result;
			}

			return new(new DbResult<U[]>(to));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<U[]>(ex));
		}
	}

	static async ValueTask<DbResult<U[]>> SelectRest<T, U>(
		T[] array,
		U[] to,
		int index,
		ValueTask<U> pending,
		Func<T, ValueTask<U>> map)
	{
		try
		{
			to[index] = await pending.ConfigureAwait(false);

			for (int i = index + 1; i < array.Length; i++)
			{
				to[i] = await map(array[i]).ConfigureAwait(false);
			}

			return new DbResult<U[]>(to);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<U[]>(ex);
		}
	}

	public static ValueTask<DbResult<T[]>> WhereAsync<T>(
		DbResult<T[]> result,
		Func<T, ValueTask<bool>> test)
	{
		if (!result.IsSuccess)
		{
			return new(result.Forward<T[]>());
		}

		try
		{
			T[] array = result.GetValue();
			var kept = new T[array.Length];
			int count = 0;

			for (int i = 0; i < array.Length; i++)
			{
				T item = array[i];
				ValueTask<bool> step = test(item);

				if (!step.IsCompletedSuccessfully)
				{
					return WhereRest(array, kept, count, i, step, test);
				}

				if (step.Result)
				{
					kept[count++] = item;
				}
			}

			return new(new DbResult<T[]>(Trim(kept, count)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(new DbResult<T[]>(ex));
		}
	}

	static async ValueTask<DbResult<T[]>> WhereRest<T>(
		T[] array,
		T[] kept,
		int count,
		int index,
		ValueTask<bool> pending,
		Func<T, ValueTask<bool>> test)
	{
		try
		{
			if (await pending.ConfigureAwait(false))
			{
				kept[count++] = array[index];
			}

			for (int i = index + 1; i < array.Length; i++)
			{
				T item = array[i];

				if (await test(item).ConfigureAwait(false))
				{
					kept[count++] = item;
				}
			}

			return new DbResult<T[]>(Trim(kept, count));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T[]>(ex);
		}
	}

	static T[] Trim<T>(T[] kept, int count)
	{
		if (count != kept.Length)
		{
			Array.Resize(ref kept, count);
		}

		return kept;
	}

	// ---- Collapse: these return plain values and throw a failure ----

	// Throws the failure with the stack it had.
	static void ThrowFailure<T>(DbResult<T> result)
		=> ExceptionDispatchInfo.Capture(result.Error!).Throw();

	public static T? OrNull<T>(DbResult<T> result)
		where T : struct
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return null;
	}

	public static T? OrDefault<T>(DbResult<T> result)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return default;
	}

	public static T Or<T>(DbResult<T> result, T fallback)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return fallback;
	}

	public static T Or<T>(DbResult<T> result, Func<T> fallback)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return fallback();
	}

	public static T OrThrow<T>(DbResult<T> result)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (result.IsNone)
		{
			throw new InvalidOperationException(UnionMessages.None);
		}

		ThrowFailure(result);
		return default!;
	}

	public static T OrThrow<T>(
		DbResult<T> result,
		Func<Exception> none)
	{
		if (!result.IsNone)
		{
			return OrThrow(result);
		}

		throw none() ?? new InvalidOperationException(UnionMessages.NoneFunctionGaveNull);
	}

	public static T OrThrow<T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, Exception> none)
	{
		if (!result.IsNone)
		{
			return OrThrow(result);
		}

		throw none(state) ?? new InvalidOperationException(UnionMessages.NoneFunctionGaveNull);
	}

	public static TResult Match<T, TResult>(
		DbResult<T> result,
		Func<T, TResult> value,
		Func<TResult> none)
	{
		if (result.IsSuccess)
		{
			return value(result.GetValue());
		}

		if (result.IsNone)
		{
			return none();
		}

		ThrowFailure(result);
		return default!;
	}

	public static TResult Match<T, TResult>(
		DbResult<T> result,
		Func<T, TResult> value,
		Func<TResult> none,
		Func<Exception, TResult> failure)
	{
		if (result.IsSuccess)
		{
			return value(result.GetValue());
		}

		return result.IsNone
			? none()
			: failure(result.Error!);
	}

	// ---- Tasks ----

	// A task that has completed is handed on as it is. Any other (and a task that faulted) is awaited, and what it threw becomes the failure case, except a cancellation.
	public static ValueTask<DbResult<T>> Settle<T>(ValueTask<DbResult<T>> task)
		=> task.IsCompletedSuccessfully
			? task
			: Settled(task);

	public static async ValueTask<DbResult<T>> Settled<T>(
		ValueTask<DbResult<T>> task)
	{
		try
		{
			return await task.ConfigureAwait(false);
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new DbResult<T>(ex);
		}
	}
}
