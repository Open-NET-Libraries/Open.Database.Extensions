using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions;

/// <summary>
/// What the operators of <see cref="DbResultExtensions"/> and <see cref="DbResultTaskExtensions"/> do, without their guards: the public methods check their arguments once, and call these.
/// </summary>
/// <remarks>
/// A shape-keeping operator turns what its delegate throws into the failure case, except an <see cref="OperationCanceledException"/> whose own token is canceled, which passes through (<see cref="TryRun.IsCase"/>).
/// A collapse operator throws a failure with its original stack and does not catch what its own delegate throws.
/// </remarks>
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
			return test(result.GetValue()) ? result : DbResult<T>.NoRows;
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
		if (!result.IsFailure)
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
		if (result.Error is not TException error)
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

	// ---- ThenDo, OnFailure, OrElse ----

	public static DbResult<T> ThenDo<T>(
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

	public static DbResult<T> ThenDo<T, TState>(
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
			U[] to = new U[array.Length];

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
			T[] kept = new T[array.Length];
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

	// ---- Collapse: these return plain values and throw a failure ----

	// Throws the failure with the stack it had.
	static void ThrowFailure<T>(DbResult<T> result)
		=> ExceptionDispatchInfo.Capture(result.Error!).Throw();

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
			throw new InvalidOperationException(UnionMessages.NoRow);
		}

		ThrowFailure(result);
		return default!;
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
