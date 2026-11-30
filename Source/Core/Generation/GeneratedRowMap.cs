using System.ComponentModel;

namespace Open.Database.Extensions.Generation;

// The one entry the Open.Database.Extensions source generator calls. Public because generated code lives in the consumer's assembly (no
// InternalsVisibleTo can name it, and an accessor into internals breaks when the app runs on a newer Core); hidden because nobody else calls it.
// The map it returns is an ordinary RowMap<T>, passed to the existing Map(RowMap<T>?) overloads, so the read loops, the row count, Skip and the
// error report are Core's: the generated row reader is the reads and nothing else.
/// <summary>
/// For the Open.Database.Extensions source generator; not for direct use.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class GeneratedRowMap
{
	/// <summary>
	/// For the Open.Database.Extensions source generator; not for direct use.
	/// Creates the default map of <typeparamref name="T"/> whose result sets <paramref name="binder"/> serves first.
	/// </summary>
	/// <remarks>
	/// <para>
	/// A read loop of the library calls <paramref name="binder"/> once per result set, after the first row is read and before it is mapped; a result set with no row to map calls nothing.
	/// It returns the row reader for that layout, or <see langword="null"/> when the generated code does not serve it: the runtime map then serves
	/// that result set as it serves the default map's.
	/// </para>
	/// <para>
	/// The row reader is called once per row by the library's loop, which reports a failure: a <see cref="ValueMappingException"/> naming
	/// <typeparamref name="T"/> and the 0-based row (skipped rows counted), the exception inside; a <see cref="DbException"/> or a cancellation passes through.
	/// A reader that is not a <see cref="DbDataReader"/>, <c>object[]</c> rows and a map made from this one (<c>Convert</c>) use the runtime map.
	/// </para>
	/// <para>
	/// A failure is reported that way when the row reader's own method is on the exception's stack trace: make the row reader a compiled method
	/// marked <see cref="MethodImplOptions.NoInlining"/>. One that is inlined, or emitted at run time, can let the exception through unchanged.
	/// Where a stack trace carries no method data (trimmed NativeAOT), a failure of the loop itself is reported for the row too.
	/// </para>
	/// </remarks>
	/// <typeparam name="T">The model type.</typeparam>
	/// <param name="binder">
	/// Called once per result set with the positioned reader. Returns the row reader for that layout, or <see langword="null"/> when the generated
	/// code does not serve it: the runtime map then serves that layout. It may be called concurrently.
	/// </param>
	/// <returns>The map to pass to <c>Map(RowMap&lt;T&gt;?)</c>.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="binder"/> is <see langword="null"/>.</exception>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> cannot be mapped (see <see cref="RowMap{T}"/>).</exception>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public static RowMap<T> Create<T>(Func<DbDataReader, Func<DbDataReader, T>?> binder)
		=> RowMap<T>.Generated(binder ?? throw new ArgumentNullException(nameof(binder)));
}
