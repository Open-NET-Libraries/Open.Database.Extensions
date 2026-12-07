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
			: SelectAsync(task, map);
	}

	static async ValueTask<DbResult<List<U>>> SelectAsync<T, U>(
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
			: WhereAsync(task, test);
	}

	static async ValueTask<DbResult<List<T>>> WhereAsync<T>(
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
			: SelectAsync(task, map);
	}

	static async ValueTask<DbResult<U[]>> SelectAsync<T, U>(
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
			: WhereAsync(task, test);
	}

	static async ValueTask<DbResult<T[]>> WhereAsync<T>(
		ValueTask<DbResult<T[]>> task,
		Func<T, bool> test)
		=> DbResultOps.Where(
			await DbResultOps.Settled(task).ConfigureAwait(false), test);
}
