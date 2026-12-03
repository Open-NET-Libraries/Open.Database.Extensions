using System.Collections.Concurrent;

namespace Open.Database.Extensions;

/// <summary>
/// The server, the database and the procedure a set of names belongs to.
/// </summary>
/// <remarks>
/// The server and the database are compared ignoring case, the procedure exactly: a case-sensitive database can hold two procedures that differ only
/// in case, and an extra entry for one procedure written two ways costs only a second read. A part that is <see langword="null"/> is the empty string.
/// </remarks>
/// <param name="server">The server, or <see langword="null"/> when it is not known.</param>
/// <param name="database">The database, or <see langword="null"/> when it is not known.</param>
/// <param name="procedure">The procedure name.</param>
// A small struct compared part by part, so looking a procedure up builds no string.
// StringComparer.GetHashCode(null) throws, and a missing server or database is the same key as an empty one.
readonly struct ProcedureKey(string? server, string? database, string? procedure) : IEquatable<ProcedureKey>
{
	/// <summary>Gets the server; empty when it is not known.</summary>
	public string Server { get; } = server ?? string.Empty;
	/// <summary>Gets the database; empty when it is not known.</summary>
	public string Database { get; } = database ?? string.Empty;
	/// <summary>Gets the procedure name.</summary>
	public string Procedure { get; } = procedure ?? string.Empty;

	/// <inheritdoc />
	public bool Equals(ProcedureKey other)
		=> string.Equals(Procedure, other.Procedure, StringComparison.Ordinal)
		&& string.Equals(Database, other.Database, StringComparison.OrdinalIgnoreCase)
		&& string.Equals(Server, other.Server, StringComparison.OrdinalIgnoreCase);

	/// <inheritdoc />
	public override bool Equals(object? obj) => obj is ProcedureKey other && Equals(other);

	/// <inheritdoc />
	public override int GetHashCode()
	{
		// System.HashCode is not in netstandard2.0, so the hash is combined by hand.
		StringComparer comparer = StringComparer.OrdinalIgnoreCase;
		unchecked
		{
			int hash = comparer.GetHashCode(Server);
			hash = (hash * 397) ^ comparer.GetHashCode(Database);
			hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(Procedure);
			return hash;
		}
	}
}

/// <summary>
/// The parameter names of stored procedures, read once and kept, so a command with derived parameter names does not ask the database on every execution.
/// </summary>
/// <remarks>
/// <para>
/// The names belong to the object commands take their connections from (the connection factory, the pool, or the bare connection), held weakly:
/// they go when that object goes, and nothing here keeps a source alive. A query definition may hold its last few sets (to reuse what it matched).
/// An entry is a <see cref="NameSet"/>: the names the database reported (none, when it reports none) and the real name each argument has matched.
/// </para>
/// <para>
/// Which failures forget an entry, the one rule for every path: a call that fails while it is being built forgets, unless it was canceled;
/// once it is built, only a <see cref="DbException"/> does. Reading rows and converting values raise other exceptions and do not.
/// A <see cref="DbException"/> raised while the rows are read, or by the caller's own code inside the call, also forgets: it is not told apart,
/// and costs one more lookup. Nothing is retried.
/// </para>
/// </remarks>
static class ProcedureParameterNames
{
	/// <summary>
	/// How many procedures one source keeps; past it they are all dropped and read again as they are called.
	/// </summary>
	// A memory cap, for procedure names built at run time and for many databases behind one factory. A procedure with five parameters takes about
	// 1.2 KB with its matches (measured on .NET 11, x64), so a full source holds about 1.2 MB.
	const int MaxProcedures = 1024;

	/// <summary>The entries of one source.</summary>
	public sealed class Entries
	{
		public Entries() => Weak = new(this);

		/// <summary>Gets the entries by procedure.</summary>
		public ConcurrentDictionary<ProcedureKey, NameSet> ByProcedure { get; } = new(concurrencyLevel: 1, capacity: 4);

		/// <summary>Gets the reference an entry holds back to here: weak, so a set kept elsewhere keeps no source's entries.</summary>
		public WeakReference<Entries> Weak { get; }
	}

	/// <summary>The entries of each source, held weakly.</summary>
	static readonly ConditionalWeakTable<object, Entries> Sources = new();

	/// <summary>Gets the kept names of a procedure.</summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure.</param>
	/// <returns>The set, or <see langword="null"/> when none is kept.</returns>
	public static NameSet? Find(object source, ProcedureKey key)
		=> Sources.TryGetValue(OwnerOf(source), out Entries? entries) && entries.ByProcedure.TryGetValue(key, out NameSet? names)
			? names
			: null;

	/// <summary>
	/// Gets what the names of a source belong to: the factory a pool made from
	/// it stands for, else the source itself.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <returns>The owner of the remembered names.</returns>
	// A pool made around a factory or a function (AsPool, AsGeneric) is made
	// again for each command; its identity is what it stands for, so every
	// command of one factory shares one set. One type check on each lookup.
	static object OwnerOf(object source)
		=> source is IConnectionIdentity identity ? identity.Identity : source;

	/// <summary>Keeps what the lookup answered.</summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure the names belong to.</param>
	/// <param name="names">The names as the database reported them; empty or the default array when it reported none.</param>
	/// <returns>The set kept for the procedure: this one, or the one another call kept first.</returns>
	public static NameSet Remember(object source, ProcedureKey key, ImmutableArray<string> names)
	{
		Entries entries = Sources.GetValue(OwnerOf(source), static _ => new Entries());
		// Only here, where a lookup was just paid for, is the bound checked.
		if (entries.ByProcedure.Count >= MaxProcedures && !entries.ByProcedure.ContainsKey(key)) entries.ByProcedure.Clear();
		return entries.ByProcedure.GetOrAdd(key, new NameSet(names.IsDefault ? [] : names, entries.Weak, key));
	}

	/// <summary>
	/// Forgets the set a failed call used, so the next call reads the names again.
	/// </summary>
	/// <remarks>
	/// For an exception filter: it answers <see langword="false"/>, so the exception is never caught and passes untouched, and a call that succeeds
	/// does nothing for it. Only that very set is removed: one kept in its place since stays. A text's set is kept nowhere and is ignored.
	/// </remarks>
	/// <param name="names">The set the failed call used, or <see langword="null"/>.</param>
	/// <returns><see langword="false"/>.</returns>
	public static bool Forget(NameSet? names)
	{
		if (names?.Home is { } home && home.TryGetTarget(out Entries? entries))
		{
			// Removes the pair only while this very instance is the value (NameSet compares by reference).
			((ICollection<KeyValuePair<ProcedureKey, NameSet>>)entries.ByProcedure).Remove(new(names.Key, names));
		}

		return false;
	}

	/// <summary>
	/// <see cref="Forget"/> for a failure while the call is being built: anything but a cancellation.
	/// </summary>
	/// <param name="names">The set the call used, or <see langword="null"/>.</param>
	/// <param name="exception">The failure.</param>
	/// <returns><see langword="false"/>.</returns>
	public static bool ForgetUnlessCanceled(NameSet? names, Exception exception)
		=> exception is not OperationCanceledException && Forget(names);
}
