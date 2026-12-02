namespace Open.Database.Extensions;

/// <summary>
/// Holds every row of a query in pooled arrays until the buffer is
/// disposed.
/// </summary>
/// <remarks>
/// <para>
/// Made by <c>ToPooledBuffer()</c> on a typed view.
/// The read starts when that method is called,
/// on a background producer, once,
/// even if nobody reads the buffer yet; it may finish before anyone
/// asks for the rows.
/// The connection ODX opened is closed by the query when the read ends,
/// which is before the result is complete: slow readers never hold it.
/// </para>
/// <para>
/// Loop over <see cref="AsAsyncEnumerable"/> to get rows while the read
/// runs, or await <see cref="Items"/> for all of them as one list.
/// Each loop starts at the first row. The rows can be looped over any
/// number of times, by several readers at once, during the read and after it.
/// Rows arrive an array at a time: an array is handed over when the next row
/// no longer fits in it, or when the read ends. By default the first holds 16
/// rows and each next one twice as many.
/// If the read fails, a loop gets the rows read before the failure, then
/// the exception.
/// Leaving a loop early, or canceling the token of a loop, does not stop the
/// read: disposing the buffer does.
/// </para>
/// <para>
/// While the buffer is not disposed its rows stay reachable, and every
/// <see cref="PooledArray{T}"/> it hands out is valid.
/// The arrays go back to the pool when the buffer is disposed, and not
/// before.
/// Dispose the buffer (<see langword="await"/> <see langword="using"/>) when you are done,
/// after your loops: a loop that is still running when the buffer is disposed
/// throws <see cref="ObjectDisposedException"/> at its next step.
/// It is not safe to dispose while another thread is taking a row.
/// There is no finalizer: a buffer that is never disposed is not a leak, but
/// it holds its arrays (and the finished read) until the garbage collector
/// takes it, and the pool does not get them back.
/// </para>
/// <para>
/// Returning an array to a custom pool must not throw.
/// If it does, every other array is still returned, and the first exception
/// propagates from <see cref="DisposeAsync"/>, and from
/// <see cref="Dispose"/> when the read had already finished;
/// from <see cref="Dispose"/> while the read is still running it
/// ends in the producer's task, which nobody observes.
/// With clearing on, a large array is cleared and returned on an internal background queue,
/// off the path of the caller that releases it; when that queue is full, the caller that
/// releases it clears and returns it instead.
/// A return that throws on the background queue is swallowed.
/// </para>
/// <para>
/// When the rows are to be cleared (see <c>UsePool</c>), they are cleared as
/// the arrays go back to the pool, and that happens when the buffer, or the
/// <see cref="PooledArray{T}"/> view of it, is disposed (not when the read
/// completes).
/// </para>
/// <para>
/// Disposing the buffer while it is still reading cancels the query,
/// and waits (<see cref="DisposeAsync"/>) for the provider call in
/// progress to return: a provider that ignores cancellation delays
/// the dispose by that call.
/// After the read finished, disposing only releases the arrays.
/// </para>
/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
/// </remarks>
/// <include file="Internals.docs.xml" path="docs/members[@name='row']/*" />
// Clearing: an array of 128 KB or more of rows (value rows included) is cleared and returned by an internal
// background queue; when that queue is full the array is cleared and returned by the caller that releases it.
// An array of less than 128 KB of rows is cleared where it is released.
public sealed class PooledBuffer<T>
	: IDisposable,
		IAsyncDisposable,
		IChunkTarget<T>
{
	/// <summary>The rows of the first array.</summary>
	/// <remarks>
	/// A power of two; each next array doubles. So row <c>i</c> is
	/// in array <c>floor(log2(i / FirstRows + 1))</c>.
	/// </remarks>
	// The array of a row is found by arithmetic alone, with no search.
	readonly int _firstRows;

	/// <summary>The one producer of this buffer.</summary>
	/// <remarks>
	/// The constructor starts it on a thread of the ambient task scheduler
	/// (normally the thread pool).
	/// </remarks>
	// It is the only code that rents buffers and writes rows. It calls Publish for each filled buffer
	// and Finish once, last. Everyone else (loops, Items, dispose) runs on callers' threads.
	// The array being filled belongs to the producer: a loop reads only the arrays already handed over.
	// _gate guards the one thing shared while the read runs: the list of those arrays, with the signal that it changed.
	// It is taken once per array, never per row. The other shared fields each have one rule, given above each of them.
	// Null for a buffer made by From(ReadOnlySpan<T>): it is done from the start, and DisposeCore only reads this when it is not.
	readonly ChunkProducer<T>? _producer;
	/// <summary>The producer's task: it completes when the producer has exited.</summary>
	readonly Task _producerTask;

	/// <summary>The filled chunks.</summary>
	// Written only by the producer (in IChunkTarget.Publish, under _gate).
	// A loop reads it under _gate; Items and ReleaseAll read it without, once nothing can add to it (_done).
	// Null once released.
	//
	// Who owns each array.
	// The producer owns the buffer it is filling.
	// Publish appends it here (or refuses once the buffer is disposed, and the
	// producer releases it itself).
	// From then on this list owns it, until ReleaseAll takes the list
	// and releases each one.
	// An array is therefore released exactly once, and only when nothing can
	// write or add to it: ReleaseAll runs in
	// IChunkTarget.Finish (the producer's last act) when the
	// buffer was disposed while the read ran, and in Dispose
	// when the read had already finished.
	List<ArrayLease<T>>? _chunks = [];
	/// <summary>Guards <c>_chunks</c> while the producer adds to it, and <c>_more</c>.</summary>
#if NET9_0_OR_GREATER
	readonly Lock _gate = new();
#else
	readonly object _gate = new();
#endif
	/// <summary>Completes at the next hand-over, end or dispose; made only when a loop has to wait.</summary>
	// Under _gate. A loop looks and takes this task in one step, so no change can slip between the two.
	TaskCompletionSource<bool>? _more;
	/// <summary>The source of the <see cref="Items"/> task, made when <see cref="Items"/> is first asked.</summary>
	// Items is lazy. The view (the PooledArray, with its
	// snapshot of the leases) is built only if someone asks, and then once.
	// The task source is published with a CompareExchange (the winner is
	// taken); the field is read into a local first, so a repeat access is one
	// volatile read.
	//
	// Finish sets _done and then reads this field; Items
	// publishes the source and then reads _done: one of them
	// sees the other, and both complete with idempotent TrySet, so no
	// completion is lost.
	// It is not LazyInitializer or Lazy<T> because those
	// take a delegate.
	// The snapshot is safe because no Publish follows Finish.
	TaskCompletionSource<PooledArray<T>>? _items;
	/// <summary>How the read failed, if it did.</summary>
	/// <remarks>Written once, before <c>_done</c> is set.</remarks>
	Exception? _error;
	/// <summary><c>_error</c> as the loops throw it.</summary>
	/// <remarks>Written once, before <c>_done</c> is set.</remarks>
	System.Runtime.ExceptionServices.ExceptionDispatchInfo? _fault;
	/// <summary>The number of rows in the published chunks.</summary>
	/// <remarks>Written only by the producer, like <c>_chunks</c>.</remarks>
	int _total;
	/// <summary>Whether the read is over (<see cref="IChunkTarget{T}.Finish"/> ran).</summary>
	// Set by Finish with an Interlocked.Exchange (a full fence).
	// Finish and dispose each set their flag, then read the other's.
	// With full fences on both writes, at least one of them sees the other's flag, so the arrays are always released by someone;
	// both may see it, and ReleaseAll takes the list with an Interlocked.Exchange, so the arrays are released exactly once.
	int _done;
	/// <summary>Whether the buffer is disposed: the dispose-once guard.</summary>
	/// <remarks>Set by dispose with an <c>Interlocked.Exchange</c>.</remarks>
	int _disposed;

	/// <summary>Creates the buffer and starts its read.</summary>
	/// <remarks>The read starts now, whether or not anyone reads yet.</remarks>
	/// <include file="Internals.docs.xml" path="docs/members[@name='chunk-read']/*" />
	/// <param name="cancellationToken">The caller's cancellation token.</param>
	internal PooledBuffer(
		MappedQueryCore<T> query,
		ChunkConfig<T> config,
		CancellationToken cancellationToken)
	{
		_firstRows = config.Sizes.FirstRows;

		// The read starts now, whether or not anyone reads yet.
		_producer = new(query, this, config, cancellationToken);
		_producerTask = _producer.Start();
	}

	/// <summary>Creates a buffer whose read is already over: no producer, done from the start.</summary>
	/// <param name="chunks">The leases of its chunks.</param>
	/// <param name="total">The number of rows in them.</param>
	/// <param name="firstRows">The rows of the first chunk (a power of two).</param>
	PooledBuffer(List<ArrayLease<T>> chunks, int total, int firstRows)
	{
		_firstRows = firstRows;
		_producerTask = Task.CompletedTask;
		_chunks = chunks;
		_total = total;
		_done = 1;
	}

	/// <summary>Makes the buffer that owns <see cref="PooledArray{T}.Empty"/>: it holds nothing and is never disposed.</summary>
	/// <returns>A finished buffer with no rows.</returns>
	internal static PooledBuffer<T> CreateEmptyOwner()
		=> new([], 0, 1);

	/// <summary>
	/// Makes a finished buffer from rows you already have, as if a read had produced them.
	/// </summary>
	/// <remarks>
	/// For code that needs a buffer without a database.
	/// One array is rented from <see cref="ArrayPool{T}.Shared"/> and the rows are copied into it.
	/// Nothing runs in the background and <see cref="Items"/> is complete at once.
	/// Disposing the buffer returns the array to the pool.
	/// Rows that are references are cleared when it goes back, as for a read.
	/// No rows give <see cref="PooledArray{T}.Empty"/> and rent nothing.
	/// </remarks>
	/// <param name="rows">The rows. They are copied: the buffer does not keep this span.</param>
	/// <returns>The finished buffer.</returns>
	/// <exception cref="ArgumentOutOfRangeException">There are more than 2^30 rows.</exception>
	public static PooledBuffer<T> From(ReadOnlySpan<T> rows)
		// A test can use this to fake the code that returns a buffer. An array of 128 KB or more of rows that must be cleared goes back through the recycle bin, so it reaches the pool shortly after.
		// This entry picks the pool and the clearing: the shared pool, and the app-wide default.
		=> FromPool(rows, ArrayPool<T>.Shared, null);

	/// <summary>Makes a finished buffer from rows you already have, with an array from a pool you choose.</summary>
	/// <remarks>
	/// The same as <see cref="From(ReadOnlySpan{T})"/>, except that the one array is rented from
	/// <paramref name="pool"/> and goes back to it when the buffer is disposed.
	/// Rows that are references are always cleared when it goes back; other rows are cleared when
	/// <paramref name="clearOnReturn"/> is <see langword="true"/>.
	/// </remarks>
	/// <param name="rows">The rows. They are copied: the buffer does not keep this span.</param>
	/// <param name="pool">The pool the array comes from and goes back to.</param>
	/// <param name="clearOnReturn">Whether the rows are cleared when the array goes back.</param>
	/// <returns>The finished buffer.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="pool"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentOutOfRangeException">There are more than 2^30 rows.</exception>
	public static PooledBuffer<T> From(ReadOnlySpan<T> rows, ArrayPool<T> pool, bool clearOnReturn)
	{
		if (pool is null) throw new ArgumentNullException(nameof(pool));
		Contract.EndContractBlock();

		return FromPool(rows, pool, clearOnReturn);
	}

	// A null clearOnReturn leaves the clearing to the app-wide default (see PoolClearing).
	static PooledBuffer<T> FromPool(
		ReadOnlySpan<T> rows,
		ArrayPool<T> pool,
		bool? clearOnReturn)
	{
		if (rows.Length > MaxFromRows) throw TooManyRows(rows.Length);

		return Create(
			rows,
			new(
				pool, clearOnReturn,
				ChunkSizes.Default, RecycleBin.Default,
				ChunkConfig<T>.DefaultDeferFromClearedBytes));
	}

	/// <summary>The most rows <c>From</c> takes: its one array is a first chunk, which a buffer holds as a power of two.</summary>
	const int MaxFromRows = 1 << 30;

	static ArgumentOutOfRangeException TooManyRows(int rows)
		=> new(nameof(rows), rows, "A buffer holds at most 2^30 rows from a span.");

	/// <summary>Builds the buffer for <c>From</c>; the entry has checked the arguments and chosen the configuration.</summary>
	static PooledBuffer<T> Create(ReadOnlySpan<T> rows, ChunkConfig<T> config)
	{
		System.Diagnostics.Debug.Assert(rows.Length <= MaxFromRows);

		if (rows.IsEmpty) return CreateEmptyOwner();

		// One array that is one first chunk: row i is at i, so the indexer always lands in chunk 0.
		int firstRows = 1;
		while (firstRows < rows.Length) firstRows <<= 1;

		T[] array = config.Rent(firstRows);
		rows.CopyTo(array);
		return new([config.Seal(array, rows.Length)], rows.Length, firstRows);
	}

	/// <summary>
	/// Gets the rows as a stream: from the first one, waiting for those not
	/// yet read.
	/// </summary>
	/// <remarks>
	/// The read started with the buffer; this never starts another, and every
	/// loop gives all the rows again. A loop does not dispose the buffer:
	/// dispose the buffer after your loops. See the remarks of the class.
	/// </remarks>
	/// <param name="cancellationToken">
	/// The token that ends a loop. It is seen while the loop waits and before
	/// each array of rows. It does not cancel the read.
	/// </param>
	/// <returns>The rows. It can be looped over while the buffer is not disposed.</returns>
	/// <exception cref="ObjectDisposedException">
	/// The buffer is disposed: thrown by this method, or by a loop that starts
	/// or steps after the dispose.
	/// </exception>
	public IAsyncEnumerable<T> AsAsyncEnumerable(
		CancellationToken cancellationToken = default)
	{
		ThrowIfDisposed();
		return Enumerate(cancellationToken);
	}

	async IAsyncEnumerable<T> Enumerate(
		[EnumeratorCancellation] CancellationToken cancellationToken)
	{
		for (int index = 0; ; ++index)
		{
			cancellationToken.ThrowIfCancellationRequested();

			ArrayLease<T> chunk;
			while (true)
			{
				Look(index, out chunk, out Task<bool>? more);
				if (more is null) break;
				await WaitFor(more, cancellationToken).ConfigureAwait(false);
			}

			if (chunk.Array is null) break;

			for (int i = 0; i < chunk.Used; ++i)
			{
				// Read, then check: a dispose made between two steps, or on this thread in the body of the loop, is seen before a row of a returned array is handed out.
				// A dispose on another thread at the same moment is not covered (see the remarks of the class).
				T row = chunk.Array[i];
				ThrowIfDisposed();
				yield return row;
			}
		}

		// A dispose can make the producer refuse the last array and end without an error,
		// so a loop that got here may be short of rows: it throws instead of ending.
		ThrowIfDisposed();

		// The read is over (Look saw _done): its failure follows its rows.
		_fault?.Throw();
	}

	/// <summary>Looks for array number <paramref name="index"/>.</summary>
	/// <param name="index">The number of the array.</param>
	/// <param name="chunk">The array, or <see langword="default"/> if it is not there.</param>
	/// <param name="more">
	/// A task to wait on before looking again; <see langword="null"/> when
	/// <paramref name="chunk"/> is the array, or is <see langword="default"/>
	/// because the read ended without it.
	/// </param>
	void Look(int index, out ArrayLease<T> chunk, out Task<bool>? more)
	{
		lock (_gate)
		{
			ThrowIfDisposed();
			List<ArrayLease<T>> chunks = Volatile.Read(ref _chunks)
				?? throw new ObjectDisposedException(nameof(PooledBuffer<>));

			more = null;
			if (index < chunks.Count)
			{
				chunk = chunks[index];
				return;
			}

			chunk = default;
			if (Volatile.Read(ref _done) == 0)
				more = (_more ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
		}
	}

#if NET
	static Task WaitFor(Task task, CancellationToken cancellationToken)
		=> task.WaitAsync(cancellationToken);
#else
#pragma warning disable IDE0079 // Remove unnecessary suppression
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = "A registration has no DisposeAsync on netstandard2.0.")]
#pragma warning restore IDE0079 // Remove unnecessary suppression
	static async Task WaitFor(Task task, CancellationToken cancellationToken)
	{
		if (cancellationToken.CanBeCanceled)
		{
			TaskCompletionSource<bool> canceled = new(
				TaskCreationOptions.RunContinuationsAsynchronously);
			using CancellationTokenRegistration registration
				= cancellationToken.Register(
					static state => ((TaskCompletionSource<bool>)state!).TrySetResult(true),
					canceled);
			await Task.WhenAny(task, canceled.Task).ConfigureAwait(false);
			cancellationToken.ThrowIfCancellationRequested();
		}

		await task.ConfigureAwait(false);
	}
#endif

	/// <summary>Wakes the loops that wait for a change.</summary>
	void Wake()
	{
		TaskCompletionSource<bool>? more;
		lock (_gate)
		{
			more = _more;
			_more = null;
		}

		more?.TrySetResult(true);
	}

	/// <summary>
	/// Gets a task that completes with the rows, once the read is done.
	/// </summary>
	/// <value>
	/// A task whose result is the <see cref="PooledArray{T}"/> over the rows.
	/// </value>
	/// <remarks>
	/// The read started with the buffer; this never starts another.
	/// The task is the same on every access, and the view is built
	/// only if it is asked for.
	/// It faults with the read's exception, except that it is
	/// cancelled when the read ended with an
	/// <see cref="OperationCanceledException"/> of any origin (the
	/// caller's token, which it then carries, or a provider's own),
	/// or when the buffer was disposed first.
	/// Disposing the <see cref="PooledArray{T}"/> it returns
	/// disposes this buffer.
	/// In a narrow race, when a dispose lands just as the read
	/// completes, the task can still complete successfully; every
	/// member of the view then throws
	/// <see cref="ObjectDisposedException"/>.
	/// A read that found no rows completes with <see cref="PooledArray{T}.Empty"/>, which holds nothing and
	/// keeps working after the buffer is disposed.
	/// </remarks>
	/// <exception cref="ObjectDisposedException">
	/// The buffer is disposed.
	/// </exception>
	public Task<PooledArray<T>> Items
	{
		get
		{
			ThrowIfDisposed();

			// A repeat access is one read of the field.
			TaskCompletionSource<PooledArray<T>>? items
				= Volatile.Read(ref _items);
			if (items is not null) return items.Task;

			// Racing first accesses all make a source, one is
			// published, and the losers are dropped, never completed.
			TaskCompletionSource<PooledArray<T>> created = new(
				TaskCreationOptions.RunContinuationsAsynchronously);
			items = Interlocked.CompareExchange(
				ref _items, created, null) ?? created;

			// Finish may have run before the source was published
			// (it read the field first): complete it here.
			if (Volatile.Read(ref _done) != 0) Complete(items);

			return items.Task;
		}
	}

	/// <summary>
	/// Cancels the read if it is still running, and releases
	/// the buffer.
	/// </summary>
	/// <remarks>
	/// Does not wait: while the read is running the producer returns the
	/// arrays to the pool when it exits, and nothing is thrown.
	/// For a pool whose <c>Return</c> throws, see the remarks of the class.
	/// Use <see cref="DisposeAsync"/> to wait for that.
	/// Calling it again does nothing.
	/// After it, <see cref="Items"/> throws
	/// <see cref="ObjectDisposedException"/>.
	/// </remarks>
	public void Dispose()
		=> _ = DisposeCore();

	/// <summary>
	/// Cancels the read if it is still running, waits for the
	/// producer to exit, and returns the arrays to the pool.
	/// </summary>
	/// <remarks>
	/// The wait has no timeout: it ends when the provider call in
	/// progress returns, so a provider that ignores cancellation
	/// delays it by that call.
	/// Does not throw for a well-behaved pool; for a pool whose
	/// <c>Return</c> throws, see the remarks of the class.
	/// Calling it again does nothing: it only observes the producer's task,
	/// so it throws again only if that task faulted.
	/// After it, <see cref="Items"/> throws
	/// <see cref="ObjectDisposedException"/>.
	/// </remarks>
	/// <returns>
	/// A task that completes when the producer has stopped and the arrays
	/// are returned.
	/// </returns>
	public async ValueTask DisposeAsync()
		=> await DisposeCore().ConfigureAwait(false);

	/// <summary>Throws if the buffer is disposed.</summary>
	/// <exception cref="ObjectDisposedException">
	/// The buffer is disposed.
	/// </exception>
	internal void ThrowIfDisposed()
	{
		// The throw is out of line.
		if (Volatile.Read(ref _disposed) != 0) ThrowDisposed();
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	static void ThrowDisposed()
		=> throw new ObjectDisposedException(nameof(PooledBuffer<>));

	/// <summary>Disposes the buffer, once.</summary>
	/// <returns>The producer's task, which completes when it has exited.</returns>
	Task DisposeCore()
	{
		// Why dispose is ordered the way it is.
		// 1. Set _disposed. From then on Publish refuses, and Items and loops throw.
		// 2. Cancel Items if it is still pending, and wake the waiting loops (they then throw).
		// 3. If the read is still going, cancel the producer: its linked token
		// cancels the query itself. The producer then ends, swallows that cancel
		// (the owner asked for it: IChunkTarget.IsDisposed), and
		// Finish releases the arrays. If the read already finished, dispose
		// releases them.
		//
		// DisposeAsync additionally awaits the producer, so its
		// arrays are back when it returns; Dispose does not wait.
		// The await has no timeout, on purpose: correctness (no array goes back
		// while the producer might still write) comes before promptness.
		// So a dispose waits for the provider call in progress (the execute, or a
		// read) to return; a provider that ignores the cancel token delays it by
		// that call.
		// After that the producer stops at the next chunk boundary at the latest:
		// the read loop checks the token per row in the default read mode, the
		// provider does in the async read mode, and the producer itself checks
		// once per chunk.
		// So with AsyncReads() and a provider that ignores the token, a
		// dispose or a cancel is seen at the next chunk (a buffer's chunks double:
		// up to the rows of the current chunk).
		// A caller's own cancel is the opposite: it is not swallowed.
		// Finish stores it, and Items is cancelled with the
		// caller's token.

		// The dispose-once guard (a full fence: see the comment above this method).
		if (Interlocked.Exchange(ref _disposed, 1) != 0)
			return _producerTask;

		Volatile.Read(ref _items)?.TrySetCanceled();
		Wake();

		// A running producer releases the arrays itself, in Finish.
		// A finished one has nothing left to cancel or to write.
		if (Volatile.Read(ref _done) == 0) _producer!.Cancel();
		else ReleaseAll();

		return _producerTask;
	}

	/// <summary>Releases every chunk, once.</summary>
	/// <remarks>
	/// The list is taken with an exchange, so a second call does nothing.
	/// <include file="Internals.docs.xml" path="docs/members[@name='release-all']/*" />
	/// </remarks>
	void ReleaseAll()
	{
		List<ArrayLease<T>>? chunks
			= Interlocked.Exchange(ref _chunks, null);
		if (chunks is null) return;

		Exception? first = null;
		foreach (ArrayLease<T> chunk in chunks)
		{
			try { chunk.Release(); }
			catch (Exception ex) { first ??= ex; }
		}

		if (first is not null)
			System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(first).Throw();
	}

	/// <summary>Completes the <see cref="Items"/> source from the finished read.</summary>
	/// <remarks>
	/// Idempotent (<c>TrySet</c>), so Finish and the first accessor may both
	/// call it.
	/// </remarks>
	/// <param name="items">The source to complete.</param>
	void Complete(TaskCompletionSource<PooledArray<T>> items)
	{
		if (items.Task.IsCompleted) return;

		List<ArrayLease<T>>? chunks = Volatile.Read(ref _chunks);
		if (Volatile.Read(ref _disposed) != 0 || chunks is null)
		{
			items.TrySetCanceled();
		}
		else if (_error is OperationCanceledException cancelled)
		{
			items.TrySetCanceled(cancelled.CancellationToken);
		}
		else if (_error is { } error)
		{
			// Observed here: an Items nobody awaits must not raise
			// UnobservedTaskException.
			if (items.TrySetException(error)) _ = items.Task.Exception;
		}
		else if (_total == 0)
		{
			// No rows: the shared empty view, so no view is built. The buffer still
			// owns whatever it holds, and releases it when it is disposed.
			items.TrySetResult(PooledArray<T>.Empty);
		}
		else
		{
			// The view takes a snapshot of the leases: nothing is asked of
			// the arrays, so building it cannot fail.
			items.TrySetResult(new(this, [.. chunks], _total, _firstRows));
		}
	}

	/// <inheritdoc/>
	bool IChunkTarget<T>.IsDisposed
		=> Volatile.Read(ref _disposed) != 0;

	/// <inheritdoc/>
	int IChunkTarget<T>.CapacityOf(int index)
		=> index < 31 - ChunkSizing.Log2(_firstRows)
			? _firstRows << index
			: throw new InvalidOperationException(
				"A buffer cannot hold more rows than an int counts.");

	/// <inheritdoc/>
	/// <remarks>Called on the producer thread only, before Finish.</remarks>
	bool IChunkTarget<T>.Publish(ArrayLease<T> chunk)
	{
		if (Volatile.Read(ref _disposed) != 0) return false;

		TaskCompletionSource<bool>? more;
		lock (_gate)
		{
			_chunks!.Add(chunk);
			more = _more;
			_more = null;
		}

		_total += chunk.Used;
		more?.TrySetResult(true);
		return true;
	}

	/// <inheritdoc/>
	void IChunkTarget<T>.Finish(Exception? error)
	{
		_error = error;
		// Captured once, before anyone can throw it: each loop then throws the read's stack, without the earlier loops' frames.
		_fault = error is null ? null : System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error);
		Interlocked.Exchange(ref _done, 1);

		// After _done: a loop that wakes sees that the read ended. At once, so no loop waits on what follows.
		Wake();

		// Done is set, then the field is read (see the comments of the fields).
		TaskCompletionSource<PooledArray<T>>? items
			= Volatile.Read(ref _items);
		if (items is not null) Complete(items);

		// Disposed while the producer ran: it is the last that can
		// write, so the arrays go back now.
		if (Volatile.Read(ref _disposed) != 0) ReleaseAll();
	}
}
