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
}
