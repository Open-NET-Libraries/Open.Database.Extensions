using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- Per item, on list and array results ----

	/// <summary>
	/// <see cref="DbResultExtensions.Select{T, U}(DbResult{List{T}}, Func{T, U})"/> on the task of a list result: maps each item.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="task">The task of the result of a list.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of a list of the mapped items; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.Select{T, U}(DbResult{List{T}}, Func{T, U})"/>
	/// <seealso cref="Where{T}(ValueTask{DbResult{List{T}}}, Func{T, bool})"/>
	/// <seealso cref="Select{T, U}(ValueTask{DbResult{T[]}}, Func{T, U})"/>
	public static ValueTask<DbResult<List<U>>> Select<T, U>(
		this ValueTask<DbResult<List<T>>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.Select(task.Result, map))
			: SelectSettled(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<List<U>>> SelectSettled<T, U>(
		ValueTask<DbResult<List<T>>> task,
		Func<T, U> map)
		=> DbResultOps.Select(
			await DbResultOps.Settled(task).ConfigureAwait(false), map);

	/// <summary>
	/// <see cref="DbResultExtensions.Where{T}(DbResult{List{T}}, Func{T, bool})"/> on the task of a list result: keeps the items that pass the test.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result of a list.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of a list of the items that pass; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="test"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;List&lt;Post&gt;&gt; published = await posts.ByAuthor(authorId)
	///     .Try().ToListAsync(ct)
	///     .Where(static post => post.IsPublished);
	/// </code>
	/// </example>
	/// <seealso cref="DbResultExtensions.Where{T}(DbResult{List{T}}, Func{T, bool})"/>
	/// <seealso cref="Select{T, U}(ValueTask{DbResult{List{T}}}, Func{T, U})"/>
	/// <seealso cref="Where{T}(ValueTask{DbResult{T[]}}, Func{T, bool})"/>
	public static ValueTask<DbResult<List<T>>> Where<T>(
		this ValueTask<DbResult<List<T>>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.Where(task.Result, test))
			: WhereSettled(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<List<T>>> WhereSettled<T>(
		ValueTask<DbResult<List<T>>> task,
		Func<T, bool> test)
		=> DbResultOps.Where(
			await DbResultOps.Settled(task).ConfigureAwait(false), test);

	/// <summary>
	/// <see cref="DbResultExtensions.Select{T, U}(DbResult{T[]}, Func{T, U})"/> on the task of an array result: maps each item.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="task">The task of the result of an array.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of an array of the mapped items; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.Select{T, U}(DbResult{T[]}, Func{T, U})"/>
	/// <seealso cref="Where{T}(ValueTask{DbResult{T[]}}, Func{T, bool})"/>
	/// <seealso cref="Select{T, U}(ValueTask{DbResult{List{T}}}, Func{T, U})"/>
	public static ValueTask<DbResult<U[]>> Select<T, U>(
		this ValueTask<DbResult<T[]>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.Select(task.Result, map))
			: SelectSettled(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U[]>> SelectSettled<T, U>(
		ValueTask<DbResult<T[]>> task,
		Func<T, U> map)
		=> DbResultOps.Select(
			await DbResultOps.Settled(task).ConfigureAwait(false), map);

	/// <summary>
	/// <see cref="DbResultExtensions.Where{T}(DbResult{T[]}, Func{T, bool})"/> on the task of an array result: keeps the items that pass the test.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result of an array.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of an array of the items that pass; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="test"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.Where{T}(DbResult{T[]}, Func{T, bool})"/>
	/// <seealso cref="Select{T, U}(ValueTask{DbResult{T[]}}, Func{T, U})"/>
	/// <seealso cref="Where{T}(ValueTask{DbResult{List{T}}}, Func{T, bool})"/>
	public static ValueTask<DbResult<T[]>> Where<T>(
		this ValueTask<DbResult<T[]>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.Where(task.Result, test))
			: WhereSettled(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T[]>> WhereSettled<T>(
		ValueTask<DbResult<T[]>> task,
		Func<T, bool> test)
		=> DbResultOps.Where(
			await DbResultOps.Settled(task).ConfigureAwait(false), test);

	// ---- Per item, awaited, on list and array results ----

	/// <summary>
	/// <see cref="DbResultExtensions.SelectAsync{T, U}(DbResult{List{T}}, Func{T, ValueTask{U}})"/> on the task of a list result: maps each item with a function that returns a <see cref="ValueTask{TResult}"/>, one item at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="task">The task of the result of a list.</param>
	/// <param name="map">Starts the mapping of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished list of the mapped items; or <see cref="None"/> or the failure of the result, or of the first item whose function fails.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.SelectAsync{T, U}(DbResult{List{T}}, Func{T, ValueTask{U}})"/>
	/// <seealso cref="WhereAsync{T}(ValueTask{DbResult{List{T}}}, Func{T, ValueTask{bool}})"/>
	public static ValueTask<DbResult<List<U>>> SelectAsync<T, U>(
		this ValueTask<DbResult<List<T>>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? DbResultOps.SelectAsync<DbResult<List<U>>, T, U>(task.Result, map)
			: SelectAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<List<U>>> SelectAwaited<T, U>(
		ValueTask<DbResult<List<T>>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps
			.SelectAsync<DbResult<List<U>>, T, U>(
				await DbResultOps.Settled(task).ConfigureAwait(false), map)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.WhereAsync{T}(DbResult{List{T}}, Func{T, ValueTask{bool}})"/> on the task of a list result: keeps the items whose test gives <see langword="true"/>, one item at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result of a list.</param>
	/// <param name="test">Starts the test of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished list of the items that pass; or <see cref="None"/> or the failure of the result, or of the first item whose function fails.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.WhereAsync{T}(DbResult{List{T}}, Func{T, ValueTask{bool}})"/>
	/// <seealso cref="SelectAsync{T, U}(ValueTask{DbResult{List{T}}}, Func{T, ValueTask{U}})"/>
	public static ValueTask<DbResult<List<T>>> WhereAsync<T>(
		this ValueTask<DbResult<List<T>>> task,
		Func<T, ValueTask<bool>> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? DbResultOps.WhereAsync<DbResult<List<T>>, T>(task.Result, test)
			: WhereAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<List<T>>> WhereAwaited<T>(
		ValueTask<DbResult<List<T>>> task,
		Func<T, ValueTask<bool>> test)
		=> await DbResultOps
			.WhereAsync<DbResult<List<T>>, T>(
				await DbResultOps.Settled(task).ConfigureAwait(false), test)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.SelectAsync{T, U}(DbResult{T[]}, Func{T, ValueTask{U}})"/> on the task of an array result: maps each item with a function that returns a <see cref="ValueTask{TResult}"/>, one item at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="task">The task of the result of an array.</param>
	/// <param name="map">Starts the mapping of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished array of the mapped items; or <see cref="None"/> or the failure of the result, or of the first item whose function fails.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.SelectAsync{T, U}(DbResult{T[]}, Func{T, ValueTask{U}})"/>
	/// <seealso cref="WhereAsync{T}(ValueTask{DbResult{T[]}}, Func{T, ValueTask{bool}})"/>
	public static ValueTask<DbResult<U[]>> SelectAsync<T, U>(
		this ValueTask<DbResult<T[]>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? DbResultOps.SelectAsync<DbResult<U[]>, T, U>(task.Result, map)
			: SelectAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U[]>> SelectAwaited<T, U>(
		ValueTask<DbResult<T[]>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps
			.SelectAsync<DbResult<U[]>, T, U>(
				await DbResultOps.Settled(task).ConfigureAwait(false), map)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.WhereAsync{T}(DbResult{T[]}, Func{T, ValueTask{bool}})"/> on the task of an array result: keeps the items whose test gives <see langword="true"/>, one item at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result of an array.</param>
	/// <param name="test">Starts the test of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished array of the items that pass; or <see cref="None"/> or the failure of the result, or of the first item whose function fails.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.WhereAsync{T}(DbResult{T[]}, Func{T, ValueTask{bool}})"/>
	/// <seealso cref="SelectAsync{T, U}(ValueTask{DbResult{T[]}}, Func{T, ValueTask{U}})"/>
	public static ValueTask<DbResult<T[]>> WhereAsync<T>(
		this ValueTask<DbResult<T[]>> task,
		Func<T, ValueTask<bool>> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? DbResultOps.WhereAsync<DbResult<T[]>, T>(task.Result, test)
			: WhereAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T[]>> WhereAwaited<T>(
		ValueTask<DbResult<T[]>> task,
		Func<T, ValueTask<bool>> test)
		=> await DbResultOps
			.WhereAsync<DbResult<T[]>, T>(
				await DbResultOps.Settled(task).ConfigureAwait(false), test)
			.ConfigureAwait(false);
}
