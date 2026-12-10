using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

static partial class DbResultOps
{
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

	public static ValueTask<TOut> SelectAsync<TOut, T, U>(
		DbResult<List<T>> result,
		Func<T, ValueTask<U>> map)
		where TOut : struct, IResultShape<TOut, List<U>>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<List<U>>()));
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
					return SelectRest<TOut, T, U>(list, to, i, step, map);
				}

				to.Add(step.Result);
			}

			return new(TOut.Wrap(new DbResult<List<U>>(to)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<List<U>>(ex)));
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> SelectRest<TOut, T, U>(
		List<T> list,
		List<U> to,
		int index,
		ValueTask<U> pending,
		Func<T, ValueTask<U>> map)
		where TOut : struct, IResultShape<TOut, List<U>>
	{
		try
		{
			to.Add(await pending.ConfigureAwait(false));

			for (int i = index + 1; i < list.Count; i++)
			{
				to.Add(await map(list[i]).ConfigureAwait(false));
			}

			return TOut.Wrap(new DbResult<List<U>>(to));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<List<U>>(ex));
		}
	}

	public static ValueTask<TOut> WhereAsync<TOut, T>(
		DbResult<List<T>> result,
		Func<T, ValueTask<bool>> test)
		where TOut : struct, IResultShape<TOut, List<T>>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<List<T>>()));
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
					return WhereRest<TOut, T>(list, to, i, step, test);
				}

				if (step.Result)
				{
					to.Add(item);
				}
			}

			return new(TOut.Wrap(new DbResult<List<T>>(to)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<List<T>>(ex)));
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> WhereRest<TOut, T>(
		List<T> list,
		List<T> to,
		int index,
		ValueTask<bool> pending,
		Func<T, ValueTask<bool>> test)
		where TOut : struct, IResultShape<TOut, List<T>>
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

			return TOut.Wrap(new DbResult<List<T>>(to));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<List<T>>(ex));
		}
	}

	public static ValueTask<TOut> SelectAsync<TOut, T, U>(
		DbResult<T[]> result,
		Func<T, ValueTask<U>> map)
		where TOut : struct, IResultShape<TOut, U[]>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<U[]>()));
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
					return SelectRest<TOut, T, U>(array, to, i, step, map);
				}

				to[i] = step.Result;
			}

			return new(TOut.Wrap(new DbResult<U[]>(to)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<U[]>(ex)));
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> SelectRest<TOut, T, U>(
		T[] array,
		U[] to,
		int index,
		ValueTask<U> pending,
		Func<T, ValueTask<U>> map)
		where TOut : struct, IResultShape<TOut, U[]>
	{
		try
		{
			to[index] = await pending.ConfigureAwait(false);

			for (int i = index + 1; i < array.Length; i++)
			{
				to[i] = await map(array[i]).ConfigureAwait(false);
			}

			return TOut.Wrap(new DbResult<U[]>(to));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<U[]>(ex));
		}
	}

	public static ValueTask<TOut> WhereAsync<TOut, T>(
		DbResult<T[]> result,
		Func<T, ValueTask<bool>> test)
		where TOut : struct, IResultShape<TOut, T[]>
	{
		if (!result.IsSuccess)
		{
			return new(TOut.Wrap(result.Forward<T[]>()));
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
					return WhereRest<TOut, T>(array, kept, count, i, step, test);
				}

				if (step.Result)
				{
					kept[count++] = item;
				}
			}

			return new(TOut.Wrap(new DbResult<T[]>(Trim(kept, count))));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return new(TOut.Wrap(new DbResult<T[]>(ex)));
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TOut> WhereRest<TOut, T>(
		T[] array,
		T[] kept,
		int count,
		int index,
		ValueTask<bool> pending,
		Func<T, ValueTask<bool>> test)
		where TOut : struct, IResultShape<TOut, T[]>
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

			return TOut.Wrap(new DbResult<T[]>(Trim(kept, count)));
		}
		catch (Exception ex) when (TryRun.IsCase(ex))
		{
			return TOut.Wrap(new DbResult<T[]>(ex));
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
}
