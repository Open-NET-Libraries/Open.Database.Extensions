namespace Open.Database.Extensions;

/// <summary>
/// The server, the database and the procedure a set of names belongs to.
/// </summary>
/// <remarks>
/// Each part is compared ignoring case. A part that is <see langword="null"/> is the empty string.
/// </remarks>
// A small struct compared part by part, so looking a procedure up builds no string.
readonly struct ProcedureKey : IEquatable<ProcedureKey>
{
	/// <summary>Initializes a new instance.</summary>
	/// <param name="server">The server, or <see langword="null"/> when it is not known.</param>
	/// <param name="database">The database, or <see langword="null"/> when it is not known.</param>
	/// <param name="procedure">The procedure name.</param>
	internal ProcedureKey(string? server, string? database, string? procedure)
	{
		// StringComparer.GetHashCode(null) throws, and a missing server or database is the same key as an empty one.
		Server = server ?? string.Empty;
		Database = database ?? string.Empty;
		Procedure = procedure ?? string.Empty;
	}

	/// <summary>Gets the server; empty when it is not known.</summary>
	internal string Server { get; }
	/// <summary>Gets the database; empty when it is not known.</summary>
	internal string Database { get; }
	/// <summary>Gets the procedure name.</summary>
	internal string Procedure { get; }

	/// <inheritdoc />
	public bool Equals(ProcedureKey other)
		=> string.Equals(Procedure, other.Procedure, StringComparison.OrdinalIgnoreCase)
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
			hash = (hash * 397) ^ comparer.GetHashCode(Procedure);
			return hash;
		}
	}
}

/// <summary>
/// Remembers the parameter names of stored procedures, and what is worked out from them, so a command with derived parameter names does not ask the database on every execution.
/// </summary>
/// <remarks>
/// An entry belongs to the object commands take their connections from (the connection factory, the pool, or the bare connection), held weakly,
/// so the application's own objects decide how long names are remembered and nothing here keeps anything alive.
/// An entry is a <see cref="NameSet"/>: the names, and the real name each argument expression has matched so far, so a repeat execution matches nothing again.
/// Whatever the lookup answered is remembered, no names too (none could be read: each argument is used as written).
/// A call that fails drops its entry (<see cref="Forget"/>), so the next call looks again. One object remembers a limited number of procedures.
/// </remarks>
static class ProcedureNameCache
{
	/// <summary>
	/// How many procedures one source remembers.
	/// </summary>
	const int MaxProcedures = 1024;

	/// <summary>
	/// The entries of each source, held weakly, by procedure.
	/// </summary>
	static readonly ConditionalWeakTable<object, Dictionary<ProcedureKey, NameSet>> Sources = new();

	/// <summary>
	/// Gets the remembered names of a procedure.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure.</param>
	/// <param name="names">The remembered set; <see langword="null"/> when none is remembered.</param>
	/// <returns><see langword="true"/> if a set is remembered; otherwise, <see langword="false"/>.</returns>
	internal static bool TryGet(object source, ProcedureKey key, out NameSet? names)
	{
		if (Sources.TryGetValue(source, out Dictionary<ProcedureKey, NameSet>? byProcedure))
		{
			lock (byProcedure) return byProcedure.TryGetValue(key, out names);
		}

		names = null;
		return false;
	}

	/// <summary>Remembers what the lookup answered and returns the set made from it.</summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure the names belong to.</param>
	/// <param name="names">The names as the provider reported them; empty or the default array when none could be read.</param>
	/// <param name="rechecked"><see langword="true"/> if the names were read again because the set they replace did not fit; otherwise, <see langword="false"/>.</param>
	/// <returns>The set made from the names.</returns>
	internal static NameSet Set(
		object source,
		ProcedureKey key,
		ImmutableArray<string> names,
		bool rechecked = false)
	{
		Dictionary<ProcedureKey, NameSet> byProcedure = Sources.GetValue(source, static _ => new Dictionary<ProcedureKey, NameSet>());
		var set = new NameSet(names.IsDefault ? [] : names, rechecked, byProcedure, key);
		lock (byProcedure)
		{
			// At the limit they all go and are read again when needed (as the row-map layouts do).
			if (byProcedure.Count >= MaxProcedures && !byProcedure.ContainsKey(key)) byProcedure.Clear();
			byProcedure[key] = set;
		}

		return set;
	}

	/// <summary>
	/// Drops a set after a call that used it failed, so the next call reads the names again.
	/// </summary>
	/// <remarks>
	/// For an exception filter: it answers <see langword="false"/>, so the exception is never caught and passes untouched,
	/// and a call that succeeds does nothing for it.
	/// A set that has since been replaced leaves its successor alone; a set that is not a procedure's is ignored.
	/// </remarks>
	/// <param name="names">The set the failed call used, or <see langword="null"/>.</param>
	/// <returns><see langword="false"/>.</returns>
	internal static bool Forget(NameSet? names)
	{
		if (names?.Home is { } byProcedure)
		{
			lock (byProcedure)
			{
				if (byProcedure.TryGetValue(names.Key, out NameSet? current) && ReferenceEquals(current, names))
					byProcedure.Remove(names.Key);
			}
		}

		return false;
	}
}
