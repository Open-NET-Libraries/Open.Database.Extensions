namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- Per item, on list and array results ----

	/// <summary>
	/// Maps each item of a list result. The result keeps its kind: a <see cref="List{T}"/> stays one. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="result">The result of a list.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A list of the mapped items, which is empty for an empty list; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// For a set, an immutable array or a dictionary, use <see cref="Then{T, U}(DbResult{T}, Func{T, U})"/>.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;List&lt;string&gt;&gt; titles = await posts.ByAuthor(authorId)
	///     .Try().ToListAsync(ct)
	///     .Select(static post => post.Title);
	/// </code>
	/// </example>
	/// <seealso cref="Where{T}(DbResult{List{T}}, Func{T, bool})"/>
	/// <seealso cref="Select{T, U}(DbResult{T[]}, Func{T, U})"/>
	public static DbResult<List<U>> Select<T, U>(
		this DbResult<List<T>> result,
		Func<T, U> map)
	{
		Need(map, nameof(map));
		return DbResultOps.Select(result, map);
	}

	/// <summary>
	/// Keeps the items of a list result that pass the test. The result keeps its kind: a <see cref="List{T}"/> stays one. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result of a list.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A list of the items that pass, which is empty when none does; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="test"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;List&lt;Post&gt;&gt; published = await posts.ByAuthor(authorId)
	///     .Try().ToListAsync(ct)
	///     .Where(static post => post.IsPublished);
	/// </code>
	/// </example>
	/// <seealso cref="Select{T, U}(DbResult{List{T}}, Func{T, U})"/>
	/// <seealso cref="Where{T}(DbResult{T[]}, Func{T, bool})"/>
	public static DbResult<List<T>> Where<T>(
		this DbResult<List<T>> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return DbResultOps.Where(result, test);
	}

	/// <summary>
	/// Maps each item of an array result. The result keeps its kind: an array stays one. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="result">The result of an array.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>An array of the mapped items, which is empty for an empty array; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Where{T}(DbResult{T[]}, Func{T, bool})"/>
	/// <seealso cref="Select{T, U}(DbResult{List{T}}, Func{T, U})"/>
	public static DbResult<U[]> Select<T, U>(
		this DbResult<T[]> result,
		Func<T, U> map)
	{
		Need(map, nameof(map));
		return DbResultOps.Select(result, map);
	}

	/// <summary>
	/// Keeps the items of an array result that pass the test. The result keeps its kind: an array stays one. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result of an array.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>An array of the items that pass, which is empty when none does; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="test"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Select{T, U}(DbResult{T[]}, Func{T, U})"/>
	/// <seealso cref="Where{T}(DbResult{List{T}}, Func{T, bool})"/>
	public static DbResult<T[]> Where<T>(
		this DbResult<T[]> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return DbResultOps.Where(result, test);
	}

	// ---- Per item, awaited, on list and array results ----

	/// <summary>
	/// Maps each item of a list result with a function that returns a <see cref="ValueTask{TResult}"/>, one item at a time, in order: the next call starts only after the previous one has completed. Eager, per item, awaited in order. <see cref="None"/> and a failure pass on unchanged, and the function is not called.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="result">The result of a list.</param>
	/// <param name="map">Starts the mapping of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished list of the mapped items, which is empty for an empty list; or <see cref="None"/> or the failure of <paramref name="result"/>. The first item whose function throws, or whose task faults, makes the whole result that failure; later items are not run, and the items before it have already run. Await it: a task that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// It is the awaited form of <see cref="Select{T, U}(DbResult{List{T}}, Func{T, U})"/>, which takes what the function returns as it is, as LINQ does: with an <see langword="async"/> lambda that one gives a list of tasks.
	/// The reader's <c>SelectAsync</c> in Core is lazy and on a reader; this one is on a result and gives the finished list.
	/// </remarks>
	/// <seealso cref="WhereAsync{T}(DbResult{List{T}}, Func{T, ValueTask{bool}})"/>
	/// <seealso cref="SelectAsync{T, U}(DbResult{T[]}, Func{T, ValueTask{U}})"/>
	public static ValueTask<DbResult<List<U>>> SelectAsync<T, U>(
		this DbResult<List<T>> result,
		Func<T, ValueTask<U>> map)
	{
		Need(map, nameof(map));
		return DbResultOps.SelectAsync<DbResult<List<U>>, T, U>(result, map);
	}

	/// <summary>
	/// Keeps the items of a list result whose test, a function that returns a <see cref="ValueTask{TResult}"/>, gives <see langword="true"/>, one item at a time, in order. Eager, per item, awaited in order. <see cref="None"/> and a failure pass on unchanged, and the function is not called.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result of a list.</param>
	/// <param name="test">Starts the test of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished list of the items that pass, which is empty when none does; or <see cref="None"/> or the failure of <paramref name="result"/>. The first item whose function throws, or whose task faults, makes the whole result that failure; later items are not run. Await it: a task that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Where{T}(DbResult{List{T}}, Func{T, bool})"/>
	/// <seealso cref="SelectAsync{T, U}(DbResult{List{T}}, Func{T, ValueTask{U}})"/>
	public static ValueTask<DbResult<List<T>>> WhereAsync<T>(
		this DbResult<List<T>> result,
		Func<T, ValueTask<bool>> test)
	{
		Need(test, nameof(test));
		return DbResultOps.WhereAsync<DbResult<List<T>>, T>(result, test);
	}

	/// <summary>
	/// Maps each item of an array result with a function that returns a <see cref="ValueTask{TResult}"/>, one item at a time, in order. Eager, per item, awaited in order. <see cref="None"/> and a failure pass on unchanged, and the function is not called.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type the items are mapped to; <see cref="object"/> is allowed.</typeparam>
	/// <param name="result">The result of an array.</param>
	/// <param name="map">Starts the mapping of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished array of the mapped items; or <see cref="None"/> or the failure of <paramref name="result"/>. The first item whose function throws, or whose task faults, makes the whole result that failure; later items are not run. Await it: a task that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Select{T, U}(DbResult{T[]}, Func{T, U})"/>
	/// <seealso cref="WhereAsync{T}(DbResult{T[]}, Func{T, ValueTask{bool}})"/>
	public static ValueTask<DbResult<U[]>> SelectAsync<T, U>(
		this DbResult<T[]> result,
		Func<T, ValueTask<U>> map)
	{
		Need(map, nameof(map));
		return DbResultOps.SelectAsync<DbResult<U[]>, T, U>(result, map);
	}

	/// <summary>
	/// Keeps the items of an array result whose test, a function that returns a <see cref="ValueTask{TResult}"/>, gives <see langword="true"/>, one item at a time, in order. Eager, per item, awaited in order. <see cref="None"/> and a failure pass on unchanged, and the function is not called.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result of an array.</param>
	/// <param name="test">Starts the test of an item; an <see langword="async"/> lambda is awaited. There is no cancellation token parameter: the lambda captures the token.</param>
	/// <returns>A task of the finished array of the items that pass, which is empty when none does; or <see cref="None"/> or the failure of <paramref name="result"/>. The first item whose function throws, or whose task faults, makes the whole result that failure; later items are not run. Await it: a task that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Where{T}(DbResult{T[]}, Func{T, bool})"/>
	/// <seealso cref="SelectAsync{T, U}(DbResult{T[]}, Func{T, ValueTask{U}})"/>
	public static ValueTask<DbResult<T[]>> WhereAsync<T>(
		this DbResult<T[]> result,
		Func<T, ValueTask<bool>> test)
	{
		Need(test, nameof(test));
		return DbResultOps.WhereAsync<DbResult<T[]>, T>(result, test);
	}
}
