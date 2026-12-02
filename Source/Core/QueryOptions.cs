namespace Open.Database.Extensions;

/// <summary>
/// How a mapped query executes its command and reads its rows: the switches of
/// <c>SingleResult()</c>, <c>AsyncReads()</c>, <c>CancelOnEarlyStop()</c> and
/// <c>SequentialAccess()</c> as one value for
/// <see cref="MappedQuery{T}.WithOptions(QueryOptions)"/>.
/// </summary>
/// <remarks>
/// Each value is what the method of the same name sets:
/// <see cref="MappedQuery{T}.SingleResult"/>,
/// <see cref="MappedQuery{T}.AsyncReads"/>,
/// <see cref="MappedQuery{T}.CancelOnEarlyStop"/> and
/// <see cref="MappedQuery{T}.SequentialAccess"/>, which are the usual way to
/// set one and keep the others.
/// <c>WithOptions</c> sets all four at once: a switch that is not in the value
/// is off, whatever was set before.
/// The pool is not one of them (see <c>UsePool</c>).
/// They apply to the terminals that read rows from a command: a terminal that
/// reads no rows does not use them, and a <c>Map</c> over a reader or a table
/// you already have has no command to execute, so it has no switches to set.
/// </remarks>
// One byte: the layout is smaller than the four bool fields it replaces.
// The values are the bits the query's hash code has always mixed in
// (8, 4, 2 and 1).
// A switch is read with a mask, never with HasFlag, which boxes on the older
// targets.
[Flags]
public enum QueryOptions : byte
{
	/// <summary>No switch is set.</summary>
	None = 0,

	/// <inheritdoc cref="MappedQuery{T}.AsyncReads" path="/summary"/>
	AsyncReads = 1,

	/// <inheritdoc cref="MappedQuery{T}.SingleResult" path="/summary"/>
	SingleResult = 2,

	/// <inheritdoc cref="MappedQuery{T}.CancelOnEarlyStop" path="/summary"/>
	CancelOnEarlyStop = 4,

	/// <inheritdoc cref="MappedQuery{T}.SequentialAccess" path="/summary"/>
	SequentialAccess = 8,
}
