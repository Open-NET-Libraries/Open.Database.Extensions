namespace Open.Database.Extensions.Core;

/// <summary>
/// Everything a call needs to rent, seal and release pooled chunks: the
/// pool, whether the rows are cleared on return, the chunk sizes and the
/// recycle bin.
/// </summary>
/// <remarks>
/// Made once for each query, not for each call.
/// Only the rows that were written are cleared.
/// </remarks>
/// <typeparam name="T">The type of each row.</typeparam>
/// <param name="pool">The pool the arrays come from and go back to.</param>
/// <param name="clearOnReturn">
/// What was asked: <see langword="null"/> when no pool was offered,
/// <see langword="true"/> or <see langword="false"/> for the caller's choice.
/// A buffer or a stream resolves it by <see cref="ClearOnReturn"/> (<see langword="null"/>
/// is the app-wide default); a collecting terminal by <see cref="CopyOutClearOnReturn"/>
/// (<see langword="null"/> always clears).
/// </param>
/// <param name="sizes">The chunk sizes of the collectors, buffers and streams.</param>
/// <param name="bin">The recycle bin that clears deferred chunks.</param>
/// <param name="deferFromClearedBytes">
/// The bytes of rows (rows written times the size of a row) from which a chunk is
/// cleared in the recycle bin (see <see cref="DeferFromClearedBytes"/>).
/// </param>
// One immutable object per query shape, not per call: a query is given one
// when it is made (the default of the entry point) or by UsePool, so no call
// allocates it.
// Every part is provided by whoever builds it: nothing here defaults to a
// shared pool, and no terminal chooses one.
// A lease holds a reference to it, which is how a release knows its pool.
// Clearing is ours, and only of the rows that were written: when the whole
// array was used the pool does it (Return(clearArray: true) clears the same
// slots), otherwise the used part is cleared with a span and the array is
// returned without the flag.
// Whether that happens where the release happens or in the recycle bin is
// decided per chunk, by the bytes it holds (DeferFromClearedBytes).
internal sealed class ChunkConfig<T>(
	ArrayPool<T> pool,
	bool? clearOnReturn,
	ChunkSizes sizes,
	RecycleBin bin,
	int deferFromClearedBytes)
	: RecycleBin.IRunner
{
	/// <summary>
	/// The bytes of rows (rows written times the size of a row) from which the
	/// rows of a chunk are cleared in the recycle bin instead of where the chunk
	/// is released.
	/// </summary>
	// Measured on .NET 10 with the bin paced so it never fills (a one-off probe;
	// its record is not kept in this repository).
	// Clearing where the chunk is released costs the releasing thread about 8 to
	// 20 ns per KB (int rows: 154 ns at 16 KB, 526 ns at 64 KB, 1.8 microseconds
	// at 256 KB; rows of 80 bytes without references: 21 microseconds at 1.3 MB,
	// 123 at 5.2 MB; references: 508 ns at 32 KB, 2.0 microseconds at 128 KB,
	// 9.9 at 512 KB; a pointer is 8 bytes on 64-bit).
	// Handing a chunk to the bin costs the releasing thread a flat 0.8 to 3
	// microseconds whatever the size, and the bin's thread then pays the clear.
	// The two release costs meet at about 128 KB.
	// The rule is to hand off unless clearing in place is certainly cheaper, and
	// at 128 KB of references it is a tie.
	// Rows that hold no references are included: a large chunk of value rows is
	// cleared in the bin too.
	[SuppressMessage("Roslynator", "RCS1158:Static member in generic type should use a type parameter", Justification = "The threshold is one number for every T: it is a member of the config so that each call site names the same constant (ChunkConfig<T>.DefaultDeferFromClearedBytes).")]
	public const int DefaultDeferFromClearedBytes = 131_072;

	/// <summary>Gets the pool the arrays come from and go back to.</summary>
	public ArrayPool<T> Pool { get; } = pool;

	/// <summary>Gets whether the rows of a buffer or a stream are cleared before an array goes back.</summary>
	/// <remarks>
	/// A row type that holds references is always cleared, whatever was asked
	/// (see <see cref="PoolClearing"/>).
	/// The collecting terminals use <see cref="CopyOutClearOnReturn"/> instead.
	/// </remarks>
	// Resolved once, here, from what was asked (the constructor takes the raw
	// intent: null is the app-wide default, true and false are what the caller
	// chose), and the floor is enforced here too, not trusted to the caller:
	// such rows are never given ClearMode.None.
	public bool ClearOnReturn { get; } = PoolClearing.Resolve<T>(clearOnReturn);

	/// <summary>
	/// Gets whether the rows of a chunk that a collecting terminal rented are
	/// cleared before it goes back.
	/// </summary>
	/// <remarks>
	/// A collector copies its rows out, so its chunks are never seen by the
	/// caller: with no pool offered it always clears, and with
	/// <c>UsePool</c> it follows <c>clearOnReturn</c>
	/// (see <see cref="PoolClearing.ResolveCopyOut{T}(bool?)"/>).
	/// </remarks>
	public bool CopyOutClearOnReturn { get; } = PoolClearing.ResolveCopyOut<T>(clearOnReturn);

	/// <summary>Gets the chunk sizes of the collectors, buffers and streams.</summary>
	public ChunkSizes Sizes { get; } = sizes;

	/// <summary>Gets the recycle bin that clears deferred chunks.</summary>
	public RecycleBin Bin { get; } = bin;

	/// <summary>
	/// Gets the bytes of rows (rows written times the size of a row) from which a chunk is
	/// cleared in the recycle bin; a smaller one is cleared where it is released.
	/// </summary>
	public int DeferFromClearedBytes { get; } = deferFromClearedBytes;

	/// <summary>
	/// Rents an array of at least <paramref name="size"/> slots.
	/// </summary>
	/// <param name="size">The least number of slots.</param>
	/// <returns>An array of at least <paramref name="size"/> slots.</returns>
	/// <exception cref="InvalidOperationException">
	/// The pool returned a shorter array than asked for (it is given back
	/// first).
	/// </exception>
	public T[] Rent(int size)
	{
		T[] array = Pool.Rent(size);
		if (array.Length < size)
		{
			Pool.Return(array, clearArray: false);
			throw new InvalidOperationException(
				"The pool returned less memory than asked for.");
		}

		return array;
	}

	/// <summary>
	/// Makes the lease of an array that holds <paramref name="used"/> rows,
	/// with the clear mode that suits that many rows.
	/// </summary>
	/// <param name="array">The array, rented from <see cref="Pool"/>.</param>
	/// <include file="Internals.docs.xml" path="docs/members[@name='used']/*" />
	/// <returns>The lease, to be released once.</returns>
	public ArrayLease<T> Seal(T[] array, int used)
		=> new(array, used, this, ModeFor(used, ClearOnReturn));

	/// <summary>
	/// Makes the lease of a chunk of a collecting terminal that holds
	/// <paramref name="used"/> rows: the same as <see cref="Seal"/>, but it
	/// clears by <see cref="CopyOutClearOnReturn"/>.
	/// </summary>
	/// <param name="array">The array, rented from <see cref="Pool"/>.</param>
	/// <include file="Internals.docs.xml" path="docs/members[@name='used']/*" />
	/// <returns>The lease, to be released once.</returns>
	public ArrayLease<T> SealCopyOut(T[] array, int used)
		=> new(array, used, this, ModeFor(used, CopyOutClearOnReturn));

	/// <summary>The size of a row in the array (a reference is a pointer).</summary>
	static readonly int RowBytes = Unsafe.SizeOf<T>();

	/// <summary>Chooses what happens to the rows of a chunk on release.</summary>
	/// <remarks>
	/// <see cref="ClearMode.None"/>: only when <paramref name="clear"/> is
	/// <see langword="false"/> (the caller, <see cref="Seal"/> or <see cref="SealCopyOut"/>,
	/// resolved no clearing and no references to keep alive), or no rows were written.
	/// <see cref="ClearMode.Deferred"/>: a chunk of at least
	/// <see cref="DeferFromClearedBytes"/> bytes of rows, of any kind of row;
	/// everything else that clears does it right away.
	/// </remarks>
	/// <param name="clear">Whether the rows are to be cleared (what the caller of the seal resolved).</param>
	/// <include file="Internals.docs.xml" path="docs/members[@name='used']/*" />
	ClearMode ModeFor(int used, bool clear)
		=> !clear || used == 0
			? ClearMode.None
			: (long)used * RowBytes >= DeferFromClearedBytes
				? ClearMode.Deferred
				: ClearMode.Immediate;

	/// <summary>
	/// Clears the first <paramref name="used"/> slots and gives the array
	/// back: with the pool's own clear when the whole array was used,
	/// otherwise with a span clear and a plain return.
	/// </summary>
	/// <param name="array">The array to clear and return.</param>
	/// <include file="Internals.docs.xml" path="docs/members[@name='used']/*" />
	public void ClearAndReturn(T[] array, int used)
	{
		if (used == array.Length)
		{
			Pool.Return(array, clearArray: true);
			return;
		}

		array.AsSpan(0, used).Clear();
		Pool.Return(array, clearArray: false);
	}

	// What the recycle bin's loop calls: the same clear and return.
	void RecycleBin.IRunner.Run(Array array, int used)
		=> ClearAndReturn((T[])array, used);
}
