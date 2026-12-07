using System.Collections.Immutable;

namespace Open.Database.Extensions;

/// <summary>
/// The stage after <c>.Try()</c> on a rows query: its terminals read the rows and give a <see cref="DbResult{T}"/> instead of throwing.
/// </summary>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
/// <remarks>
/// <para>
/// Made by <see cref="TryExtensions.Try{T}(MappedQuery{T})"/> and its overloads for the other query types; it is rarely written by name.
/// A terminal runs the query as the same terminal of the query does, with the same connection handling and the same cost on a read that completes at once.
/// What it throws, apart from a cancellation and a misuse (see each terminal), is the failure case of the result; for a collecting terminal that includes an exception thrown by a selector or a comparer.
/// </para>
/// <para>
/// Which case a terminal can give:
/// <list type="table">
/// <listheader><term>Terminal</term><description>Value, <see cref="None"/>, failure</description></listheader>
/// <item><term><c>FirstAsync</c>, <c>SingleAsync</c></term><description>the row; no row; anything thrown, and more than one row for <c>SingleAsync</c></description></item>
/// <item><term><c>ToListAsync</c> and the other collecting terminals</term><description>the collection, possibly empty; never; anything thrown</description></item>
/// <item><term><c>AnyAsync</c>, <c>CountAsync</c></term><description><see cref="bool"/> or <see cref="int"/>; never; anything thrown</description></item>
/// </list>
/// </para>
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// List&lt;Post&gt; drafts = await posts.Drafts()
///     .Try().ToListAsync(ct)
///     .OnFailure(log, static (log, ex) => log.LogError(ex, "The drafts could not be read. This run is skipped.")) switch
///     {
///         List&lt;Post&gt; list => list,
///         None or Exception => [],
///     };
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="TryExtensions"/>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Roslynator", "RCS1229:Use async/await when necessary")]
public readonly struct TryQuery<T>
{
	readonly MappedQueryCore<T> _core;

	internal TryQuery(MappedQueryCore<T> core) => _core = core;

	/// <summary>
	/// Reads the first row, for a query that can return several of which you want one; any further rows are not read into the result.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the row; <see cref="None"/> when there is no row; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="SingleAsync(CancellationToken)"/>
	public ValueTask<DbResult<T>> FirstAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<(bool Found, T? Item), T, TryRun.Found<T>>(
				_core.TryFirstAsync(cancellationToken), cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<T>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads the only row, for a query that is expected to return exactly one (a lookup by key, for example): more than one row is a failure, not a quiet pick of the first.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the row; <see cref="None"/> when there is no row; or the failure that was thrown, which is the case when there is more than one row.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="FirstAsync(CancellationToken)"/>
	public ValueTask<DbResult<T>> SingleAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<(bool Found, T? Item), T, TryRun.Found<T>>(
				_core.TrySingleAsync(cancellationToken), cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<T>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads every row into a <see cref="List{T}"/>.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the list, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToArrayAsync(CancellationToken)"/>
	public ValueTask<DbResult<List<T>>> ToListAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<List<T>, List<T>, TryRun.Identity<List<T>>>(
				_core.ToListAsync(cancellationToken), cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<List<T>>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads every row into an array.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the array, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToListAsync(CancellationToken)"/>
	public ValueTask<DbResult<T[]>> ToArrayAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<T[], T[], TryRun.Identity<T[]>>(
				_core.ToArrayAsync(cancellationToken), cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<T[]>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads every row into an <see cref="ImmutableArray{T}"/>.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the array, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToArrayAsync(CancellationToken)"/>
	public ValueTask<DbResult<ImmutableArray<T>>> ToImmutableArrayAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<
				ImmutableArray<T>,
				ImmutableArray<T>,
				TryRun.Identity<ImmutableArray<T>>>(
				_core.ToImmutableArrayAsync(cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<ImmutableArray<T>>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads every row into a <see cref="HashSet{T}"/> that uses the default comparer.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the set, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToHashSetAsync(IEqualityComparer{T}, CancellationToken)"/>
	public ValueTask<DbResult<HashSet<T>>> ToHashSetAsync(
		CancellationToken cancellationToken = default)
		=> ToHashSetAsync(null, cancellationToken);

	/// <summary>
	/// Reads every row into a <see cref="HashSet{T}"/>.
	/// </summary>
	/// <param name="comparer">The comparer for the rows, or <see langword="null"/> to use the default comparer.</param>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the set, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToListAsync(CancellationToken)"/>
	public ValueTask<DbResult<HashSet<T>>> ToHashSetAsync(
		IEqualityComparer<T>? comparer,
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<HashSet<T>, HashSet<T>, TryRun.Identity<HashSet<T>>>(
				_core.ToHashSetAsync(comparer, cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<HashSet<T>>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads every row into a <see cref="Dictionary{TKey, TValue}"/> keyed by <paramref name="keySelector"/>, with the row as the value and the default key comparer.
	/// </summary>
	/// <typeparam name="TKey">The type of the key.</typeparam>
	/// <param name="keySelector">Produces the key of a row. A selector that throws while the rows are read gives the failure case holding that exception.</param>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the dictionary, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown, which is the case for a duplicate or a <see langword="null"/> key.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> is <see langword="null"/>. This is thrown at the call, not turned into a failure.</exception>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)"/>
	public ValueTask<DbResult<Dictionary<TKey, T>>> ToDictionaryAsync<TKey>(
		Func<T, TKey> keySelector,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> ToDictionaryAsync(keySelector, null, cancellationToken);

	/// <summary>
	/// Reads every row into a <see cref="Dictionary{TKey, TValue}"/> keyed by <paramref name="keySelector"/>, with the row as the value.
	/// </summary>
	/// <typeparam name="TKey">The type of the key.</typeparam>
	/// <param name="keySelector">Produces the key of a row. A selector that throws while the rows are read gives the failure case holding that exception.</param>
	/// <param name="comparer">The comparer for the keys, or <see langword="null"/> to use the default comparer.</param>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the dictionary, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown, which is the case for a duplicate or a <see langword="null"/> key.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> is <see langword="null"/>. This is thrown at the call, not turned into a failure.</exception>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToListAsync(CancellationToken)"/>
	public ValueTask<DbResult<Dictionary<TKey, T>>> ToDictionaryAsync<TKey>(
		Func<T, TKey> keySelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken = default)
		where TKey : notnull
	{
		if (keySelector is null)
		{
			throw UnionMessages.Missing(nameof(keySelector));
		}

		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<
				Dictionary<TKey, T>,
				Dictionary<TKey, T>,
				TryRun.Identity<Dictionary<TKey, T>>>(
				_core.ToDictionaryAsync(keySelector, comparer, cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<Dictionary<TKey, T>>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Reads every row into a <see cref="Dictionary{TKey, TValue}"/> keyed by <paramref name="keySelector"/>, with the value <paramref name="valueSelector"/> makes, and the default key comparer.
	/// </summary>
	/// <typeparam name="TKey">The type of the key.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="keySelector">Produces the key of a row. A selector that throws while the rows are read gives the failure case holding that exception.</param>
	/// <param name="valueSelector">Produces the value of a row. A selector that throws while the rows are read gives the failure case holding that exception.</param>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the dictionary, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown, which is the case for a duplicate or a <see langword="null"/> key.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> or <paramref name="valueSelector"/> is <see langword="null"/>. This is thrown at the call, not turned into a failure.</exception>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)"/>
	public ValueTask<DbResult<Dictionary<TKey, TValue>>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> ToDictionaryAsync(keySelector, valueSelector, null, cancellationToken);

	/// <summary>
	/// Reads every row into a <see cref="Dictionary{TKey, TValue}"/> keyed by <paramref name="keySelector"/>, with the value <paramref name="valueSelector"/> makes.
	/// </summary>
	/// <typeparam name="TKey">The type of the key.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="keySelector">Produces the key of a row. A selector that throws while the rows are read gives the failure case holding that exception.</param>
	/// <param name="valueSelector">Produces the value of a row. A selector that throws while the rows are read gives the failure case holding that exception.</param>
	/// <param name="comparer">The comparer for the keys, or <see langword="null"/> to use the default comparer.</param>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the dictionary, which is a value when it is empty and never <see cref="None"/>; or the failure that was thrown, which is the case for a duplicate or a <see langword="null"/> key.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> or <paramref name="valueSelector"/> is <see langword="null"/>. This is thrown at the call, not turned into a failure.</exception>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="ToListAsync(CancellationToken)"/>
	public ValueTask<DbResult<Dictionary<TKey, TValue>>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken = default)
		where TKey : notnull
	{
		if (keySelector is null)
		{
			throw UnionMessages.Missing(nameof(keySelector));
		}

		if (valueSelector is null)
		{
			throw UnionMessages.Missing(nameof(valueSelector));
		}

		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<
				Dictionary<TKey, TValue>,
				Dictionary<TKey, TValue>,
				TryRun.Identity<Dictionary<TKey, TValue>>>(
				_core.ToDictionaryAsync(
					keySelector, valueSelector, comparer, cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<Dictionary<TKey, TValue>>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Tells whether the query returns any row: it stops at the first row without mapping it, where <see cref="CountAsync(CancellationToken)"/> reads every row.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: <see langword="true"/> or <see langword="false"/>, never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="CountAsync(CancellationToken)"/>
	public ValueTask<DbResult<bool>> AnyAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<bool, bool, TryRun.Identity<bool>>(
				_core.AnyAsync(cancellationToken), cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<bool>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Counts the rows the query returns.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the count, never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-query']/*" />
	/// <seealso cref="AnyAsync(CancellationToken)"/>
	public ValueTask<DbResult<int>> CountAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_core);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<int, int, TryRun.Identity<int>>(
				_core.CountAsync(cancellationToken), cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<int>(ex, cancellationToken));
		}
	}
}
