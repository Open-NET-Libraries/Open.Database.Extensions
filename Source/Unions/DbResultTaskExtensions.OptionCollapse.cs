using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- The task of a DbOption to its value ----

	/// <summary>
	/// Collapses the result to its value, or <see langword="default"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T?> OrDefault<T>(
		this ValueTask<DbOption<T>> task)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrDefaultAwaited(task);
		}

		try
		{
			return new(DbResultOps.OrDefault(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T?>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T?> OrDefaultAwaited<T>(
		ValueTask<DbOption<T>> task)
		=> DbResultOps.OrDefault(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core));

	/// <summary>
	/// Collapses a result of a value type to a nullable one: <see langword="null"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T?> OrNull<T>(
		this ValueTask<DbOption<T>> task)
		where T : struct
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrNullAwaited(task);
		}

		try
		{
			return new(DbResultOps.OrNull(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T?>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T?> OrNullAwaited<T>(
		ValueTask<DbOption<T>> task)
		where T : struct
		=> DbResultOps.OrNull(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core));

	/// <summary>
	/// Collapses the result to its value, or the fallback for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="fallback">The value for no row.</param>
	/// <returns>A task of the value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> Or<T>(
		this ValueTask<DbOption<T>> task,
		T fallback)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrAwaited(task, fallback);
		}

		try
		{
			return new(DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core), fallback));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrAwaited<T>(
		ValueTask<DbOption<T>> task,
		T fallback)
		=> DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core), fallback);

	/// <summary>
	/// Collapses the result to its value, or what the function returns for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="fallback">Makes the value for no row.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> Or<T>(
		this ValueTask<DbOption<T>> task,
		Func<T> fallback)
	{
		DbResultExtensions.Need(fallback, nameof(fallback));

		if (!task.IsCompletedSuccessfully)
		{
			return OrAwaited(task, fallback);
		}

		try
		{
			return new(DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core), fallback));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<T> fallback)
		=> DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core), fallback);

	/// <summary>
	/// Collapses the result to its value. No row is thrown as an <see cref="InvalidOperationException"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> OrThrow<T>(
		this ValueTask<DbOption<T>> task)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAwaited(task);
		}

		try
		{
			return new(DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAwaited<T>(
		ValueTask<DbOption<T>> task)
		=> DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core));

	/// <summary>
	/// Collapses the result to its value, and throws your own exception for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="none">Makes the exception to throw for no row.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> OrThrow<T>(
		this ValueTask<DbOption<T>> task,
		Func<Exception> none)
	{
		DbResultExtensions.Need(none, nameof(none));

		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAwaited(task, none);
		}

		try
		{
			return new(DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core), none));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<Exception> none)
		=> DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core), none);

	/// <summary>
	/// Collapses the result to its value, and throws your own exception, made from a state, for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="none">Makes the exception to throw for no row.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> OrThrow<T, TState>(
		this ValueTask<DbOption<T>> task,
		TState state,
		Func<TState, Exception> none)
	{
		DbResultExtensions.Need(none, nameof(none));

		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAwaited(task, state, none);
		}

		try
		{
			return new(DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core), state, none));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAwaited<T, TState>(
		ValueTask<DbOption<T>> task,
		TState state,
		Func<TState, Exception> none)
		=> DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core), state, none);

	/// <summary>
	/// Collapses the result to one value, with a handler for each of the two cases.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="value">Handles the value.</param>
	/// <param name="none">Handles no row.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<TResult> Match<T, TResult>(
		this ValueTask<DbOption<T>> task,
		Func<T, TResult> value,
		Func<TResult> none)
	{
		DbResultExtensions.Need(value, nameof(value));
		DbResultExtensions.Need(none, nameof(none));
		HandlerResult<TResult>.Check();

		if (!task.IsCompletedSuccessfully)
		{
			return MatchAwaited(task, value, none);
		}

		try
		{
			return new(DbResultOps.Match(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core), value, none));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<TResult>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TResult> MatchAwaited<T, TResult>(
		ValueTask<DbOption<T>> task,
		Func<T, TResult> value,
		Func<TResult> none)
		=> DbResultOps.Match(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core), value, none);
}
