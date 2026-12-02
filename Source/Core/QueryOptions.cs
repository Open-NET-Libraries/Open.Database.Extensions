namespace Open.Database.Extensions.Core;

/// <summary>
/// The four switches a mapped query carries, as one value, so that a copy
/// with one of them changed is one <c>|</c>.
/// </summary>
/// <remarks>
/// The pool and its clear rule are not here: they belong to the configuration
/// of the query (<see cref="ChunkConfig{T}"/>), and a definition holds them
/// beside these.
/// A switch is read with <c>(options &amp; QueryOptions.X) != 0</c>, never with
/// <see cref="Enum.HasFlag(Enum)"/>, which boxes on the older targets.
/// </remarks>
// One byte: the layout is smaller than the four bool fields it replaces.
// The values are the bits the query's hash code has always mixed in
// (8, 4, 2 and 1).
[Flags]
internal enum QueryOptions : byte
{
	/// <summary>No switch is set.</summary>
	None = 0,

	/// <summary>
	/// <c>AsyncReads()</c> was called: the rows of an async terminal are read
	/// with <c>ReadAsync</c> (the default is <c>Read</c>).
	/// </summary>
	AsyncReads = 1,

	/// <summary>
	/// <c>SingleResult()</c> was called: stop after the first result set and do
	/// not read through the rest.
	/// </summary>
	SingleResult = 2,

	/// <summary>
	/// <c>CancelOnEarlyStop()</c> was called: see <see cref="ReaderAbandon"/>.
	/// </summary>
	CancelOnEarlyStop = 4,

	/// <summary>
	/// <c>SequentialAccess()</c> was called on the query.
	/// </summary>
	SequentialAccess = 8,
}
