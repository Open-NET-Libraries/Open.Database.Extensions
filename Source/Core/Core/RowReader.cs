namespace Open.Database.Extensions.Core;

/// <summary>Supplies the per-row mapping delegate for the layout of a reader's current result set.</summary>
/// <typeparam name="T">The type of a mapped row.</typeparam>
internal interface IRowSource<T>
{
	/// <summary>Returns the mapper for a <see cref="DbDataReader"/>.</summary>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <returns>The delegate that maps the current row of <paramref name="reader"/>.</returns>
	// The virtual-call mapper: the fast path.
	Func<DbDataReader, T> Mapper(DbDataReader reader);

	/// <summary>Returns the mapper for any other <see cref="IDataRecord"/>.</summary>
	/// <param name="reader">The record positioned on a result set.</param>
	/// <returns>The delegate that maps the current row of <paramref name="reader"/>.</returns>
	Func<IDataRecord, T> Mapper(IDataRecord reader);
}

/// <summary>Represents a caller-supplied projection.</summary>
/// <typeparam name="T">The type of a mapped row.</typeparam>
/// <param name="selector">The projection of a record to a row.</param>
internal sealed class SelectorSource<T>(Func<IDataRecord, T> selector) : IRowSource<T>
{
	/// <summary>
	/// Determines whether <paramref name="obj"/> is a source of an equal projection.
	/// </summary>
	/// <param name="obj">The object to compare with this source.</param>
	/// <returns>
	/// <see langword="true"/> if <paramref name="obj"/> is a <see cref="SelectorSource{T}"/> whose delegate equals this one; otherwise, <see langword="false"/>.
	/// </returns>
	// Equal when the delegates are: a static lambda or a method group is, a
	// capturing lambda is not (each call makes a new one). Used by the memoize
	// seam only, never on the path that reads rows.
	public override bool Equals(object? obj) => obj is SelectorSource<T> other && selector.Equals(other.Selector);

	/// <inheritdoc />
	public override int GetHashCode() => selector.GetHashCode();

	Func<IDataRecord, T> Selector => selector;

	/// <summary>Returns the projection as the mapper for a <see cref="DbDataReader"/>.</summary>
	/// <param name="reader">The reader, which is not used.</param>
	/// <returns>The projection.</returns>
	// A Func<IDataRecord, T> is a Func<DbDataReader, T> by contravariance: no
	// wrapper delegate is needed.
	public Func<DbDataReader, T> Mapper(DbDataReader reader) => selector;
	/// <summary>Returns the projection as the mapper for an <see cref="IDataRecord"/>.</summary>
	/// <param name="reader">The record, which is not used.</param>
	/// <returns>The projection.</returns>
	public Func<IDataRecord, T> Mapper(IDataRecord reader) => selector;
}

/// <summary>Receives each mapped row.</summary>
/// <typeparam name="T">The type of a mapped row.</typeparam>
// Implemented by structs, so the read loops specialize and inline Add.
internal interface IRowSink<in T>
{
	/// <summary>Receives one mapped row.</summary>
	/// <param name="item">The mapped row.</param>
	void Add(T item);

	/// <summary>Gets the number of rows received.</summary>
	// Read by the read loop's handler to name the failing row, so the loop
	// keeps no counter of its own that the handler reads.
	int Count { get; }
}

/// <summary>
/// Provides the read loops that turn a positioned reader into results.
/// </summary>
// The loops call the mapper directly per row: no iterator, no LINQ, no per-row
// allocation other than the mapped objects themselves. Skipped rows are advanced
// without being mapped; a take limit stops reading as soon as it is satisfied.
// What happens to each row is the sink's business, so one loop serves every
// collection type.
// The command has already run when a loop starts: the caller opened the reader
// (that is what executes the command, and what a Take(0) is still expected to do).
// A take of 0 therefore only means "read no rows": the loops return an empty
// result at once, without skipping or mapping anything, and the caller disposes
// the reader (and reads through later result sets) as for any other call.
// The abandon argument is null unless the query opted in with CancelOnEarlyStop() (see ReaderAbandon): a loop that stops while rows may be
// unread (a take of 0 or at its limit, First or Any with a row) tells it, and it cancels the command and closes the reader.
// A take at its limit, First and Any read once more first, so a result that ends there is not canceled.
// A reader that is not a DbDataReader (a bare IDataReader) takes the Stream path:
// it has no virtual-call fast path, so one lazy loop reads it, and that loop makes
// the same take-0 decision, so the result is the same.
internal static class RowReader
{
	#region Synchronous

	public static void Fill<T, TSink>(IRowSource<T> source, IDataReader reader, int skip, int take, ref TSink sink, ReaderAbandon? abandon = null, CancellationToken token = default)
		where TSink : struct, IRowSink<T>
	{
		if (reader is not DbDataReader db)
		{
			foreach (T item in Stream(source, reader, skip, take, false, abandon, token))
				sink.Add(item);
			return;
		}

		if (TakesNone(take, abandon, db)) return;

		if (!SkipRows(db, skip) || !db.Read()) return;

		Func<DbDataReader, T> map = source.Mapper(db);
		int n = 0;
		do
		{
			T item;
			try
			{
				item = map(db);
			}
			catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
			{
				// The handler reads the sink's count, not n: a local the handler
				// reads is stored to the frame on every update, once per row.
				throw RowErrors.Report<T>(ex, skip + sink.Count);
			}

			sink.Add(item);
			if (++n == take)
			{
				abandon?.CancelIfMore(db);
				break;
			}
		}
		while (db.Read());
	}

	/// <summary>Reads the rows into a <see cref="List{T}"/>.</summary>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="config">The pool and the clearing rule of the chain.</param>
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <param name="token">The token that cancels the read; only a reader that is not a <see cref="DbDataReader"/> observes it.</param>
	/// <returns>The rows, in a new list of exactly their number.</returns>
	// The two hottest terminals (this one and ToArray) keep their own loops:
	// the sink indirection of Fill is measurable with a tiny projection
	// (benchmarked), so the rows are written out directly, into the chain of pooled arrays
	// (as ToListAsync does) and copied once into the list.
	// A bare IDataReader has no DbDataReader fast path: Fill reads it through Stream into the same chain.
	public static List<T> ToList<T>(IRowSource<T> source, IDataReader reader, int skip, int take, ChunkConfig<T> config, ReaderAbandon? abandon = null, CancellationToken token = default)
	{
		if (reader is not DbDataReader db)
		{
			using var viaStream = ChunkChain<T>.Rent(config);
			var sink = new ChainSink<T>(viaStream);
			Fill(source, reader, skip, take, ref sink, abandon, token);
			return viaStream.ToList();
		}

		if (TakesNone(take, abandon, db)) return [];

		if (!SkipRows(db, skip) || !db.Read()) return [];

		Func<DbDataReader, T> map = source.Mapper(db);
		using var chain = ChunkChain<T>.Rent(config);
		int n = 0;
		do
		{
			T item;
			try
			{
				item = map(db);
			}
			catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
			{
				// The chain's count, not n (see Fill).
				throw RowErrors.Report<T>(ex, skip + chain.Count);
			}

			chain.Add(item);
			if (++n == take)
			{
				abandon?.CancelIfMore(db);
				break;
			}
		}
		while (db.Read());

		return chain.ToList();
	}

	/// <summary>
	/// Reads the rows into a chain of pooled arrays and makes the result from it right after the last row.
	/// The chain is disposed however the call ends.
	/// </summary>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <typeparam name="TBuild">The struct that makes the result from the chain.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="build">Makes the result from the chain.</param>
	/// <param name="config">The pool and the clearing rule of the chain.</param>
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <param name="token">The token that cancels the read; only a reader that is not a <see cref="DbDataReader"/> observes it.</param>
	/// <returns>The result <paramref name="build"/> made from the rows.</returns>
	// The one sync shape of the collecting terminals. The arrays come from the
	// pool of config (the shared array pool by default); config says what
	// PoolClearing decided for this call.
	public static TResult Collect<T, TBuild, TResult>(
		IRowSource<T> source, IDataReader reader, int skip, int take,
		TBuild build, ChunkConfig<T> config,
		ReaderAbandon? abandon = null, CancellationToken token = default)
		where TBuild : struct, IChainBuild<T, TResult>
	{
		using var chain = ChunkChain<T>.Rent(config);
		var sink = new ChainSink<T>(chain);
		Fill(source, reader, skip, take, ref sink, abandon, token);
		// The rows are read: a build that throws is not a read that failed.
		abandon?.EndRead();
		return build.Build(chain);
	}

	/// <summary>
	/// Reads the rows into an array.
	/// </summary>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="config">The pool and the clearing rule of the buffer.</param>
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <param name="token">The token that cancels the read; only a reader that is not a <see cref="DbDataReader"/> observes it.</param>
	/// <returns>The rows, in an array that is as long as their count.</returns>
	// Keeps its own loop, like ToList, rather than using Fill.
	public static T[] ToArray<T>(
		IRowSource<T> source, IDataReader reader, int skip, int take,
		ChunkConfig<T> config, ReaderAbandon? abandon = null,
		CancellationToken token = default)
	{
		// A bare IDataReader has no DbDataReader fast path: Fill reads it through Stream into the same sink.
		if (reader is not DbDataReader db)
		{
			// The sink is a mutable struct, so it is disposed by hand (a using variable would hand Fill a copy).
			var sink = new ArraySink<T>(config);
			try
			{
				Fill(source, reader, skip, take, ref sink, abandon, token);
				return sink.ToArray();
			}
			finally
			{
				sink.Dispose();
			}
		}

		if (TakesNone(take, abandon, db)) return [];

		if (!SkipRows(db, skip) || !db.Read()) return [];

		Func<DbDataReader, T> map = source.Mapper(db);

		var buffer = new ArraySink<T>(config);
		try
		{
			int n = 0;
			do
			{
				T item;
				try
				{
					item = map(db);
				}
				catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
				{
					// The buffer's count, not n (see Fill).
					throw RowErrors.Report<T>(ex, skip + buffer.Count);
				}

				buffer.Add(item);
				if (++n == take)
				{
					abandon?.CancelIfMore(db);
					break;
				}
			}
			while (db.Read());
			return buffer.ToArray();
		}
		finally
		{
			buffer.Dispose();
		}
	}

	public static bool TryFirst<T>(IRowSource<T> source, IDataReader reader, int skip, int take, out T? item, ReaderAbandon? abandon = null, CancellationToken token = default)
	{
		// A take of 0 reads nothing, so it does not see the end either.
		if (take == 0) abandon?.CancelAndClose(reader);

		if (reader is DbDataReader db)
		{
			if (take != 0 && SkipRows(db, skip) && db.Read())
			{
				item = MapAt(source, source.Mapper(db), db, skip);
				abandon?.CancelIfMore(db);
				return true;
			}

			item = default;
			return false;
		}

		foreach (T i in Stream(source, reader, skip, take, false, token: token))
		{
			item = i;
			abandon?.CancelIfMore(reader);
			return true;
		}

		item = default;
		return false;
	}

	// A second row throws, and the core cancels for that. A take of 1 asks for no second row: it stops at its limit.
	public static bool TrySingle<T>(IRowSource<T> source, IDataReader reader, int skip, int take, out T? item, ReaderAbandon? abandon = null, CancellationToken token = default)
	{
		if (reader is DbDataReader db)
		{
			if (TakesNone(take, abandon, db) || !SkipRows(db, skip) || !db.Read())
			{
				item = default;
				return false;
			}

			item = MapAt(source, source.Mapper(db), db, skip);
			if (take == 1) abandon?.CancelIfMore(db);
			else if (db.Read()) throw MoreThanOne();
			return true;
		}

		item = default;
		bool found = false;
		foreach (T i in Stream(source, reader, skip, take, false, abandon, token))
		{
			if (found) throw MoreThanOne();
			item = i;
			found = true;
		}

		return found;
	}

	/// <summary>
	/// Returns a lazy stream of the mapped rows.
	/// </summary>
	/// <remarks>
	/// The reader must stay open while the stream is enumerated, and an enumeration holds the connection for each row: for a buffered result use <see cref="ToList{T}"/>.
	/// With <paramref name="readThrough"/>, once the rows end (including no rows, a take limit or a skip past the end) the later result sets are read through,
	/// so a failure in one is thrown. An enumeration the caller abandons, or whose consumer throws, never reaches that point.
	/// </remarks>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="readThrough"><see langword="true"/> to read through the later result sets once the rows end; otherwise, <see langword="false"/>. The default is <see langword="false"/>.</param>
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <param name="token">The token that cancels the read.</param>
	/// <returns>A lazy sequence of the mapped rows.</returns>
	public static IEnumerable<T> Stream<T>(IRowSource<T> source, IDataReader reader, int skip, int take, bool readThrough = false, ReaderAbandon? abandon = null, CancellationToken token = default)
	{
		int first = skip; // The row number of the first row mapped: skip counts down below.
		bool reading = !TakesNone(take, abandon, reader);

		if (reading)
		{
			for (; skip > 0; skip--)
			{
				token.ThrowIfCancellationRequested();
				if (reader.Read()) continue;
				reading = false;
				break;
			}
		}

		if (reading)
		{
			int n = 0;
			if (reader is DbDataReader db)
			{
				// As in Fill, the mapper is made once, after the first row: an empty result makes none.
				if (db.Read())
				{
					// The virtual-call mapper, not the interface-call one (a second compile per layout otherwise).
					Func<DbDataReader, T> dbMap = source.Mapper(db);
					do
					{
						// The try holds the map call only. The handler reads the
						// iterator's fields; the row does nothing for it.
						T item;
						try
						{
							item = dbMap(db);
						}
						catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
						{
							throw RowErrors.Report<T>(ex, first + n);
						}

						yield return item;
						if (++n == take)
						{
							abandon?.CancelIfMore(db);
							break;
						}
					}
					while (db.Read());
				}
			}
			else
			{
				token.ThrowIfCancellationRequested();
				if (reader.Read())
				{
					Func<IDataRecord, T> map = source.Mapper(reader);
					do
					{
						T item;
						try
						{
							item = map(reader);
						}
						catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
						{
							throw RowErrors.Report<T>(ex, first + n);
						}

						yield return item;
						if (++n == take) break;
						token.ThrowIfCancellationRequested();
					}
					while (reader.Read());
				}

				if (n == take) abandon?.CancelIfMore(reader);
			}
		}

		// The rows are over; a canceled command has nothing to read through.
		bool live = abandon?.EndRead() != false;
		if (readThrough && live) ReadThrough(reader, token);
	}

	/// <summary>
	/// Moves past every later result set without reading its rows.
	/// </summary>
	/// <remarks>
	/// The provider raises a failure in one of them here.
	/// A canceled token throws before each <c>NextResult</c>;
	/// once one returns <see langword="false"/> the read is done.
	/// </remarks>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="token">The token that cancels the read.</param>
	/// <exception cref="OperationCanceledException"><paramref name="token"/> is canceled.</exception>
	public static void ReadThrough(
		IDataReader reader,
		CancellationToken token = default)
	{
		do
		{
			token.ThrowIfCancellationRequested();
		}
		while (reader.NextResult());
	}

	// A take of 0 reads no rows: true for one, after the abandon (if any) cancels.
	static bool TakesNone(int take, ReaderAbandon? abandon, IDataReader reader)
	{
		if (take != 0) return false;
		abandon?.CancelAndClose(reader);
		return true;
	}

	static bool SkipRows(DbDataReader reader, int skip)
	{
		for (; skip > 0; skip--)
			if (!reader.Read()) return false;
		return true;
	}

	// Every loop, and the one-row terminals (First, Single) here, catches around the map call alone: what is caught there is the row reader's
	// failure. A Read, an Add or a cancel is outside it and passes through as it is.
	/// <summary>
	/// Maps the current row, and reports a failure of a row reader of the library for the row.
	/// </summary>
	/// <typeparam name="TReader">The type of the reader.</typeparam>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <param name="source">The mapping the mapper came from.</param>
	/// <param name="map">The mapper.</param>
	/// <param name="reader">The reader positioned on the row.</param>
	/// <param name="row">The 0-based row in the result set.</param>
	/// <returns>The mapped row.</returns>
	static T MapAt<TReader, T>(IRowSource<T> source, Func<TReader, T> map, TReader reader, int row)
	{
		try
		{
			return map(reader);
		}
		catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
		{
			throw RowErrors.Report<T>(ex, row);
		}
	}

	static InvalidOperationException MoreThanOne() => new(
		"Sequence contains more than one element: the query returned more than one row. "
		+ "Make the query return one row, or take the first one with First or FirstOrDefault (or their async forms).");

	/// <summary>
	/// Creates the exception the throwing terminals (<c>First</c>, <c>Single</c>) raise when the query returned no row.
	/// </summary>
	/// <remarks>
	/// It is thrown after the reader is cleaned up.
	/// </remarks>
	/// <param name="terminal">The name of the terminal that needs a row.</param>
	/// <returns>The exception to throw.</returns>
	public static InvalidOperationException NoRows(string terminal)
		=> new($"Sequence contains no elements: the query returned no rows, and {terminal} needs one.");

	#endregion

	#region Asynchronous

	/// <summary>
	/// Reads the rows into a sink.
	/// </summary>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <typeparam name="TSink">The struct that receives the rows.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="useReadAsync">See <see cref="ReadRowAsync"/>.</param>
	/// <param name="sink">The sink that receives the rows.</param>
	/// <include file="../Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <returns>A task whose result is the sink, holding the rows.</returns>
	// ref parameters cannot cross an await, so the sink is passed and returned
	// by value.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<TSink> FillAsync<T, TSink>(
		IRowSource<T> source, DbDataReader reader, int skip, int take, bool useReadAsync, TSink sink, CancellationToken cancellationToken, ReaderAbandon? abandon = null)
		where TSink : struct, IRowSink<T>
	{
		if (TakesNone(take, abandon, reader)
			|| !await SkipRowsAsync(reader, skip, useReadAsync, cancellationToken).ConfigureAwait(false)
			|| !await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
		{
			return sink;
		}

		Func<DbDataReader, T> map = source.Mapper(reader);
		int n = 0;
		do
		{
			T item;
			try
			{
				item = map(reader);
			}
			catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
			{
				// The sink's count, as in Fill.
				throw RowErrors.Report<T>(ex, skip + sink.Count);
			}

			sink.Add(item);
			if (++n == take)
			{
				if (abandon is not null) await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);
				break;
			}
		}
		while (await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false));

		return sink;
	}

	/// <summary>
	/// Reads the rows into a chain of pooled arrays and makes the result from it right after the last row, for every collecting terminal.
	/// </summary>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <typeparam name="TBuild">The struct that makes the result from the chain.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="useReadAsync">See <see cref="ReadRowAsync"/>.</param>
	/// <param name="build">Makes the result from the chain.</param>
	/// <param name="config">The pool and the clearing rule of the chain.</param>
	/// <include file="../Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <returns>A task whose result is what <paramref name="build"/> made from the rows.</returns>
	// One async method for every collecting terminal (ToList, ToArray,
	// ToHashSet, ToDictionary): the read loop and the build share a single
	// state machine, so a read that really suspends boxes one machine, not a
	// wrapper around another. build is a struct, so what it carries rides in
	// the machine, not in a delegate and a state object.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<TResult> CollectAsync<T, TBuild, TResult>(
		IRowSource<T> source, DbDataReader reader, int skip, int take, bool useReadAsync,
		TBuild build, ChunkConfig<T> config,
		CancellationToken cancellationToken, ReaderAbandon? abandon = null)
		where TBuild : struct, IChainBuild<T, TResult>
	{
		using var chain = ChunkChain<T>.Rent(config);
		if (!TakesNone(take, abandon, reader)
			&& await SkipRowsAsync(reader, skip, useReadAsync, cancellationToken).ConfigureAwait(false)
			&& await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
		{
			Func<DbDataReader, T> map = source.Mapper(reader);
			int n = 0;
			do
			{
				T item;
				try
				{
					item = map(reader);
				}
				catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
				{
					// The chain's count, as in Fill.
					throw RowErrors.Report<T>(ex, skip + chain.Count);
				}

				chain.Add(item);
				if (++n == take)
				{
					if (abandon is not null) await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);
					break;
				}
			}
			while (await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false));
		}

		// As in Collect.
		abandon?.EndRead();
		return build.Build(chain);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<(bool Found, T? Item)> TryFirstAsync<T>(
		IRowSource<T> source, DbDataReader reader, int skip, int take, bool useReadAsync, CancellationToken cancellationToken, ReaderAbandon? abandon = null)
	{
		if (TakesNone(take, abandon, reader)
			|| !await SkipRowsAsync(reader, skip, useReadAsync, cancellationToken).ConfigureAwait(false)
			|| !await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
		{
			return (false, default);
		}

		T item = MapAt(source, source.Mapper(reader), reader, skip);
		if (abandon is not null) await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);
		return (true, item);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<(bool Found, T? Item)> TrySingleAsync<T>(
		IRowSource<T> source, DbDataReader reader, int skip, int take, bool useReadAsync, CancellationToken cancellationToken, ReaderAbandon? abandon = null)
	{
		if (!TakesNone(take, abandon, reader)
			&& await SkipRowsAsync(reader, skip, useReadAsync, cancellationToken).ConfigureAwait(false)
			&& await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
		{
			T item = MapAt(source, source.Mapper(reader), reader, skip);
			if (take == 1)
			{
				if (abandon is not null) await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);
			}
			else if (await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
			{
				throw MoreThanOne();
			}

			return (true, item);
		}

		return (false, default);
	}

	/// <summary>
	/// Reads as far as the first row after the skipped ones, without mapping it or touching a column.
	/// </summary>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows the query is limited to; 0 reads none.</param>
	/// <param name="useReadAsync">See <see cref="ReadRowAsync"/>.</param>
	/// <include file="../Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <returns>A task whose result is <see langword="true"/> if there is a row; otherwise, <see langword="false"/>.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<bool> AnyAsync(
		IDataReader reader, int skip, int take, bool useReadAsync,
		CancellationToken cancellationToken, ReaderAbandon? abandon = null)
	{
		bool found = !TakesNone(take, abandon, reader);

		// The skipped rows, then the one looked for.
		for (; found && skip >= 0; skip--)
			found = await NextRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);

		if (found && abandon is not null) await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);
		return found;
	}

	/// <summary>
	/// Counts the rows of the current result set, without mapping them or touching a column.
	/// </summary>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The most rows to count; 0 reads none, and -1 is no limit.</param>
	/// <param name="useReadAsync">See <see cref="ReadRowAsync"/>.</param>
	/// <include file="../Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <param name="abandon">Cancels the command at the take limit, or <see langword="null"/>.</param>
	/// <returns>A task whose result is the number of rows.</returns>
	/// <exception cref="OverflowException">There are more than <see cref="int.MaxValue"/> rows.</exception>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<int> CountAsync(
		IDataReader reader, int skip, int take, bool useReadAsync,
		CancellationToken cancellationToken, ReaderAbandon? abandon = null)
	{
		int count = 0;
		bool more = !TakesNone(take, abandon, reader);

		for (; more && skip > 0; skip--)
			more = await NextRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);

		while (more && await NextRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
		{
			count = checked(count + 1);
			more = count != take;
		}

		if (abandon is not null && count != 0 && count == take)
			await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);

		return count;
	}

	// For the loops that map nothing, so one loop serves every reader: a bare IDataReader has only Read.
	public static ValueTask<bool> NextRowAsync(IDataReader reader, bool useReadAsync, CancellationToken cancellationToken)
	{
		if (reader is DbDataReader db) return ReadRowAsync(db, useReadAsync, cancellationToken);
		cancellationToken.ThrowIfCancellationRequested();
		return new ValueTask<bool>(reader.Read());
	}

	/// <summary>
	/// Returns a lazy async stream of the mapped rows.
	/// </summary>
	/// <remarks>
	/// The reader must stay open while the stream is enumerated, and an enumeration holds the connection for each row (with asynchronous reads, for as long as the consumer takes): for a buffered result use <see cref="CollectAsync{T, TBuild, TResult}"/>.
	/// With <paramref name="readThrough"/>, once the rows end the later result sets are read through (see <see cref="Stream{T}"/>).
	/// </remarks>
	/// <typeparam name="T">The type of a mapped row.</typeparam>
	/// <param name="source">The mapping of the rows.</param>
	/// <param name="reader">The reader positioned on a result set.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The number of rows to read; 0 reads none.</param>
	/// <param name="useReadAsync">See <see cref="ReadRowAsync"/>.</param>
	/// <param name="readThrough"><see langword="true"/> to read through the later result sets once the rows end; otherwise, <see langword="false"/>.</param>
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <include file="../Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <returns>A lazy asynchronous sequence of the mapped rows.</returns>
	public static async IAsyncEnumerable<T> StreamAsync<T>(
		IRowSource<T> source, DbDataReader reader, int skip, int take, bool useReadAsync, bool readThrough, ReaderAbandon? abandon = null,
		[EnumeratorCancellation] CancellationToken cancellationToken = default)
	{
		if (!TakesNone(take, abandon, reader)
			&& await SkipRowsAsync(reader, skip, useReadAsync, cancellationToken).ConfigureAwait(false)
			&& await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
		{
			Func<DbDataReader, T> map = source.Mapper(reader);
			int n = 0;
			do
			{
				T item;
				try
				{
					item = map(reader);
				}
				catch (Exception ex) when (RowErrors.IsRowFailure(source, ex))
				{
					// As in Stream: the handler reads the iterator's fields.
					throw RowErrors.Report<T>(ex, skip + n);
				}

				yield return item;
				if (++n == take)
				{
					if (abandon is not null) await abandon.CancelIfMoreAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false);
					break;
				}
			}
			while (await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false));
		}

		// As in Stream.
		bool live = abandon?.EndRead() != false;
		if (readThrough && live) await ReadThroughAsync(reader, cancellationToken).ConfigureAwait(false);
	}

	public static ValueTask ReadThroughAsync(IDataReader reader, CancellationToken token)
	{
		if (reader is not DbDataReader db)
		{
			ReadThrough(reader, token);
			return default;
		}

		return Core(db, token);

#if NET6_0_OR_GREATER
		[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
		static async ValueTask Core(DbDataReader db, CancellationToken token)
		{
			while (await db.NextResultAsync(token).ConfigureAwait(false)) { }
		}
	}

	static ValueTask<bool> SkipRowsAsync(DbDataReader reader, int skip, bool useReadAsync, CancellationToken cancellationToken)
	{
		if (skip <= 0) return new ValueTask<bool>(true);
		return Core(reader, skip, useReadAsync, cancellationToken);

#if NET6_0_OR_GREATER
		[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
		static async ValueTask<bool> Core(DbDataReader reader, int skip, bool useReadAsync, CancellationToken cancellationToken)
		{
			for (; skip > 0; skip--)
			{
				if (!await ReadRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
					return false;
			}

			return true;
		}
	}

/// <summary>
/// Reads the next row.
/// </summary>
/// <remarks>
/// Without <paramref name="useReadAsync"/> only the execution is async: rows are pulled with <c>Read</c> (still cancelable between rows).
/// </remarks>
/// <param name="reader">The reader.</param>
/// <param name="useReadAsync"><see langword="true"/> to read with <c>ReadAsync</c>; otherwise, <see langword="false"/> to read with <c>Read</c>.</param>
/// <include file="../Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
/// <returns>A task whose result is <see langword="true"/> if there is a row; otherwise, <see langword="false"/>.</returns>
	static ValueTask<bool> ReadRowAsync(DbDataReader reader, bool useReadAsync, CancellationToken cancellationToken)
	{
		if (useReadAsync) return new ValueTask<bool>(reader.ReadAsync(cancellationToken));
		cancellationToken.ThrowIfCancellationRequested();
		return new ValueTask<bool>(reader.Read());
	}

	#endregion
}

/// <summary>
/// Makes the result of a collecting terminal from the rows in a chain.
/// </summary>
/// <typeparam name="T">The type of a mapped row.</typeparam>
/// <typeparam name="TResult">The type of the result.</typeparam>
// Implemented by structs, so each collecting method is specialized per result
// and carries no delegate or state object.
internal interface IChainBuild<T, out TResult>
{
	TResult Build(ChunkChain<T> chain);
}

internal readonly struct ListBuild<T> : IChainBuild<T, List<T>>
{
	public List<T> Build(ChunkChain<T> chain) => chain.ToList();
}

internal readonly struct ArrayBuild<T> : IChainBuild<T, T[]>
{
	public T[] Build(ChunkChain<T> chain) => chain.ToArray();
}

/// <summary>The array of ToArray, as an immutable array.</summary>
// Wrapped, not copied, where ImmutableCollectionsMarshal is available.
internal readonly struct ImmutableArrayBuild<T> : IChainBuild<T, ImmutableArray<T>>
{
	public ImmutableArray<T> Build(ChunkChain<T> chain)
	{
		T[] array = chain.ToArray();
#if NET8_0_OR_GREATER
		return System.Runtime.InteropServices.ImmutableCollectionsMarshal.AsImmutableArray(array);
#else
		return ImmutableArray.Create(array);
#endif
	}
}

internal readonly struct HashSetBuild<T>(IEqualityComparer<T>? comparer)
	: IChainBuild<T, HashSet<T>>
{
	public HashSet<T> Build(ChunkChain<T> chain)
		=> chain.ToHashSet(comparer);
}

/// <summary>A ToDictionary that keeps the row.</summary>
internal readonly struct DictionaryBuild<T, TKey>(
	Func<T, TKey> keySelector,
	IEqualityComparer<TKey>? comparer)
	: IChainBuild<T, Dictionary<TKey, T>>
	where TKey : notnull
{
	public Dictionary<TKey, T> Build(ChunkChain<T> chain)
		=> chain.ToDictionary(keySelector, comparer);
}

/// <summary>A ToDictionary with a value selector.</summary>
internal readonly struct DictionaryValueBuild<T, TKey, TValue>(
	Func<T, TKey> keySelector,
	Func<T, TValue> valueSelector,
	IEqualityComparer<TKey>? comparer)
	: IChainBuild<T, Dictionary<TKey, TValue>>
	where TKey : notnull
{
	public Dictionary<TKey, TValue> Build(ChunkChain<T> chain)
		=> chain.ToDictionary(keySelector, valueSelector, comparer);
}

/// <summary>
/// A pooled, growable buffer that makes an exact-size array.
/// </summary>
/// <typeparam name="T">The type of a row.</typeparam>
/// <param name="config">The pool and the clearing rule of the buffer.</param>
// The arrays come from the pool of the ChunkConfig (the shared array pool by default)
// and are as long as the pool makes them: the sink uses all of the array it holds and
// grows by renting one twice as long. A row is one array store.
// ChunkConfig.CopyOutClearOnReturn is what PoolClearing decided for a collector: the rows that were written
// are cleared before an array goes back, and nothing else (an array it outgrew is
// released the same way, since the rows were copied out of it).
internal struct ArraySink<T>(ChunkConfig<T> config) : IRowSink<T>
{
	T[]? _items;
	/// <summary>Gets the number of rows added.</summary>
	public int Count { readonly get; private set; }

	public void Add(T item)
	{
		T[]? items = _items;
		int count = Count;
		if (items is not null && (uint)count < (uint)items.Length)
		{
			items[count] = item;
			Count = count + 1;
			return;
		}

		AddSlow(item);
	}

	/// <summary>
	/// Adds a row to a bigger array: rents it, copies the rows and releases the old array.
	/// </summary>
	/// <param name="item">The row to add.</param>
	// A rent that fails (or is refused) leaves the sink as it was: the array is
	// kept only once the rent has succeeded.
	void AddSlow(T item)
	{
		T[]? old = _items;
		int rows = Count;
		T[] bigger = config.Rent(old is null ? 16 : old.Length * 2);
		if (old is not null) Array.Copy(old, bigger, rows);

		// The sink holds the new array before the old one is released, so
		// that a release that throws (a pool whose Return throws) leaves
		// one array held once: Dispose releases the new one, and the old
		// one is never released a second time.
		_items = bigger;
		bigger[rows] = item;
		Count = rows + 1;

		// The rows were copied: the old array goes back, its rows cleared
		// first when the rule says so (they are alive in the new one, so the
		// old must not keep them).
		if (old is not null) config.SealCopyOut(old, rows).Release();
	}

	public readonly T[] ToArray()
	{
		if (Count == 0) return [];

		var result = new T[Count];
		Array.Copy(_items!, result, Count);
		return result;
	}

	public void Dispose()
	{
		T[]? items = _items;
		if (items is null) return;

		_items = null;
		config.SealCopyOut(items, Count).Release();
	}
}
