namespace Open.Database.Extensions.Core;

/// <summary>
/// The four switches a mapped query carries, as one value, so that a copy with one of them changed is one call.
/// </summary>
/// <remarks>
/// What the pool and its clear rule are is not here: they belong to the configuration of the query
/// (<see cref="ChunkConfig{T}"/>), and a definition holds them beside these.
/// </remarks>
// Four bools: the layout of the struct is that of the four fields it replaces.
// A plain struct, not a record with init members: the netstandard targets have no init accessors.
internal readonly struct QueryOptions(
	bool singleResult = false,
	bool asyncReads = false,
	bool cancelOnEarlyStop = false,
	bool sequentialAccess = false)
	: IEquatable<QueryOptions>
{
	/// <summary>
	/// Gets whether <c>SingleResult()</c> was called: stop after the first result set and do not read through the rest.
	/// </summary>
	public bool SingleResult { get; } = singleResult;

	/// <summary>
	/// Gets whether <c>AsyncReads()</c> was called: the rows of an async terminal are read with <c>ReadAsync</c> (the default is <c>Read</c>).
	/// </summary>
	public bool AsyncReads { get; } = asyncReads;

	/// <summary>
	/// Gets whether <c>CancelOnEarlyStop()</c> was called: see <see cref="ReaderAbandon"/>.
	/// </summary>
	public bool CancelOnEarlyStop { get; } = cancelOnEarlyStop;

	/// <summary>
	/// Gets whether <c>SequentialAccess()</c> was called on the query.
	/// </summary>
	public bool SequentialAccess { get; } = sequentialAccess;

	/// <summary>Returns the options with <c>SingleResult()</c> set.</summary>
	/// <returns>A copy with the switch on.</returns>
	public QueryOptions WithSingleResult()
		=> new(true, AsyncReads, CancelOnEarlyStop, SequentialAccess);

	/// <summary>Returns the options with <c>AsyncReads()</c> set.</summary>
	/// <returns>A copy with the switch on.</returns>
	public QueryOptions WithAsyncReads()
		=> new(SingleResult, true, CancelOnEarlyStop, SequentialAccess);

	/// <summary>Returns the options with <c>CancelOnEarlyStop()</c> set.</summary>
	/// <returns>A copy with the switch on.</returns>
	public QueryOptions WithCancelOnEarlyStop()
		=> new(SingleResult, AsyncReads, true, SequentialAccess);

	/// <summary>Returns the options with <c>SequentialAccess()</c> set.</summary>
	/// <returns>A copy with the switch on.</returns>
	public QueryOptions WithSequentialAccess()
		=> new(SingleResult, AsyncReads, CancelOnEarlyStop, true);

	/// <inheritdoc />
	public bool Equals(QueryOptions other)
		=> SingleResult == other.SingleResult
		&& AsyncReads == other.AsyncReads
		&& CancelOnEarlyStop == other.CancelOnEarlyStop
		&& SequentialAccess == other.SequentialAccess;

	/// <inheritdoc />
	public override bool Equals(object? obj)
		=> obj is QueryOptions other && Equals(other);

	/// <inheritdoc />
	public override int GetHashCode()
		=> (SequentialAccess ? 8 : 0)
		+ (CancelOnEarlyStop ? 4 : 0)
		+ (SingleResult ? 2 : 0)
		+ (AsyncReads ? 1 : 0);

	/// <summary>Determines whether two sets of options are the same.</summary>
	/// <param name="left">The first.</param>
	/// <param name="right">The second.</param>
	/// <returns><see langword="true"/> if they are the same; otherwise, <see langword="false"/>.</returns>
	public static bool operator ==(QueryOptions left, QueryOptions right)
		=> left.Equals(right);

	/// <summary>Determines whether two sets of options differ.</summary>
	/// <param name="left">The first.</param>
	/// <param name="right">The second.</param>
	/// <returns><see langword="true"/> if they differ; otherwise, <see langword="false"/>.</returns>
	public static bool operator !=(QueryOptions left, QueryOptions right)
		=> !left.Equals(right);
}
