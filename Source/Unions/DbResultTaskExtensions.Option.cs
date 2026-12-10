using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- Side effects and the test on the task of a DbOption ----

	/// <summary>
	/// Runs a side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnSuccess<T>(
		this ValueTask<DbOption<T>> task,
		Action<T> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnSuccessAwaited(task, action);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.OnSuccessLeaving(task.Result.Core, action)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnSuccessAwaited<T>(
		ValueTask<DbOption<T>> task,
		Action<T> action)
		=> new(DbResultOps.OnSuccessLeaving((await task.ConfigureAwait(false)).Core, action));

	/// <summary>
	/// Runs a side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnSuccess<T, TState>(
		this ValueTask<DbOption<T>> task,
		TState state,
		Action<TState, T> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnSuccessAwaited(task, state, action);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.OnSuccessLeaving(task.Result.Core, state, action)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnSuccessAwaited<T, TState>(
		ValueTask<DbOption<T>> task,
		TState state,
		Action<TState, T> action)
		=> new(DbResultOps.OnSuccessLeaving((await task.ConfigureAwait(false)).Core, state, action));

	/// <summary>
	/// Runs an async side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnSuccess<T>(
		this ValueTask<DbOption<T>> task,
		Func<T, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnSuccessAwaited(task, action);
		}

		try
		{
			return DbResultOps.OnSuccessLeavingAsync<DbOption<T>, T>(task.Result.Core, action);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnSuccessAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<T, ValueTask> action)
		=> await DbResultOps.OnSuccessLeavingAsync<DbOption<T>, T>((await task.ConfigureAwait(false)).Core, action)
			.ConfigureAwait(false);

	/// <summary>
	/// Runs an async side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnSuccess<T, TState>(
		this ValueTask<DbOption<T>> task,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnSuccessAwaited(task, state, action);
		}

		try
		{
			return DbResultOps.OnSuccessLeavingAsync<DbOption<T>, T, TState>(task.Result.Core, state, action);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnSuccessAwaited<T, TState>(
		ValueTask<DbOption<T>> task,
		TState state,
		Func<TState, T, ValueTask> action)
		=> await DbResultOps.OnSuccessLeavingAsync<DbOption<T>, T, TState>((await task.ConfigureAwait(false)).Core, state, action)
			.ConfigureAwait(false);

	/// <summary>
	/// Runs a side effect when there is no row, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnNone<T>(
		this ValueTask<DbOption<T>> task,
		Action action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnNoneAwaited(task, action);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.OnNoneLeaving(task.Result.Core, action)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnNoneAwaited<T>(
		ValueTask<DbOption<T>> task,
		Action action)
		=> new(DbResultOps.OnNoneLeaving((await task.ConfigureAwait(false)).Core, action));

	/// <summary>
	/// Runs a side effect when there is no row, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnNone<T, TState>(
		this ValueTask<DbOption<T>> task,
		TState state,
		Action<TState> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnNoneAwaited(task, state, action);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.OnNoneLeaving(task.Result.Core, state, action)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnNoneAwaited<T, TState>(
		ValueTask<DbOption<T>> task,
		TState state,
		Action<TState> action)
		=> new(DbResultOps.OnNoneLeaving((await task.ConfigureAwait(false)).Core, state, action));

	/// <summary>
	/// Runs an async side effect when there is no row, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnNone<T>(
		this ValueTask<DbOption<T>> task,
		Func<ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnNoneAwaited(task, action);
		}

		try
		{
			return DbResultOps.OnNoneLeavingAsync<DbOption<T>, T>(task.Result.Core, action);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnNoneAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<ValueTask> action)
		=> await DbResultOps.OnNoneLeavingAsync<DbOption<T>, T>((await task.ConfigureAwait(false)).Core, action)
			.ConfigureAwait(false);

	/// <summary>
	/// Runs an async side effect when there is no row, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnNone<T, TState>(
		this ValueTask<DbOption<T>> task,
		TState state,
		Func<TState, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		if (!task.IsCompletedSuccessfully)
		{
			return OnNoneAwaited(task, state, action);
		}

		try
		{
			return DbResultOps.OnNoneLeavingAsync<DbOption<T>, T, TState>(task.Result.Core, state, action);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnNoneAwaited<T, TState>(
		ValueTask<DbOption<T>> task,
		TState state,
		Func<TState, ValueTask> action)
		=> await DbResultOps.OnNoneLeavingAsync<DbOption<T>, T, TState>((await task.ConfigureAwait(false)).Core, state, action)
			.ConfigureAwait(false);

	/// <summary>
	/// Keeps the value only when it passes the test: otherwise the result is <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests the value.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnlyIf<T>(
		this ValueTask<DbOption<T>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		if (!task.IsCompletedSuccessfully)
		{
			return OnlyIfAwaited(task, test);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.OnlyIfLeaving(task.Result.Core, test)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OnlyIfAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<T, bool> test)
		=> new(DbResultOps.OnlyIfLeaving((await task.ConfigureAwait(false)).Core, test));
}
