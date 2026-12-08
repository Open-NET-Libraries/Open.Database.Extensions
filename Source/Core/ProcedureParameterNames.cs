using System.Collections.Concurrent;

namespace Open.Database.Extensions;

/// <summary>
/// The server, the database, the kind of provider and the procedure a set of names belongs
/// to.
/// </summary>
/// <remarks>
/// The server and the database are compared ignoring case, the procedure exactly: a case-sensitive database can hold two procedures that differ only
/// in case, and an extra entry for one procedure written two ways costs only a second read. A part that is <see langword="null"/> is the empty string.
/// The kind of provider is the runtime type of the connection, compared by reference:
/// connections of different kinds of provider never share a set, even when they report
/// the same server and database.
/// </remarks>
/// <param name="server">The server, or <see langword="null"/> when it is not known.</param>
/// <param name="database">The database, or <see langword="null"/> when it is not known.</param>
/// <param name="procedure">The procedure name.</param>
/// <param name="provider">
/// The runtime type of the connection, or <see langword="null"/> if none.
/// </param>
// A small struct compared part by part, so looking a procedure up builds no string.
// StringComparer.GetHashCode(null) throws, and a missing server or database is the same key as an empty one.
// The type is the one reference a key holds besides its strings. The shared table is static
// and never cleared, so it keeps that type alive for the life of the process. One shape for
// both tiers: a source's own entries cost one more reference comparison, and a lookup
// allocates nothing.
readonly struct ProcedureKey(
	string? server,
	string? database,
	string? procedure,
	Type? provider) : IEquatable<ProcedureKey>
{
	/// <summary>Gets the server; empty when it is not known.</summary>
	public string Server { get; } = server ?? string.Empty;
	/// <summary>Gets the database; empty when it is not known.</summary>
	public string Database { get; } = database ?? string.Empty;
	/// <summary>Gets the procedure name.</summary>
	public string Procedure { get; } = procedure ?? string.Empty;
	/// <summary>
	/// Gets the runtime type of the connection; <see langword="null"/> if none.
	/// </summary>
	public Type? Provider { get; } = provider;

	/// <inheritdoc />
	public bool Equals(ProcedureKey other)
		=> string.Equals(Procedure, other.Procedure, StringComparison.Ordinal)
		&& ReferenceEquals(Provider, other.Provider)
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
			hash = (hash * 397)
				^ System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(Provider);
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
/// One kind of entry is kept apart from its source, in <see cref="Shared"/>: the names of
/// a schema-qualified procedure, as answered for a server, a database and a kind of
/// provider (the runtime type of the connection), found by every command and query of the
/// library's own types that runs on a <see cref="DbConnection"/> that names both server and
/// database. A schema-qualified name is the same procedure for every login of the
/// database, so the answer does not depend on who asked. An unqualified name (the login's
/// default schema picks the procedure), an answer of no names, and a connection that names
/// no server or database stay with their source. The shared entries are never cleared or
/// evicted and nothing expires them: at <see cref="MaxProcedures"/> of them, new sets go to
/// their source, as before. A failure that forgets an entry removes the shared one for
/// everyone, and the next call reads it again.
/// </para>
/// <para>
/// A command type of the user's own may answer names that are its own (it overrides how
/// they are read), so what it remembers is kept in a table of its own for each source,
/// apart from what the library's own types keep there: neither is ever given to the other,
/// and none of it is shared.
/// </para>
/// <para>
/// Which failures forget an entry (<c>ForgetAfter</c>): never a cancellation, a <see cref="ParamException"/> or a database failure known to pass.
/// Otherwise a call that fails while it is being built forgets, and so does a definition whose provider execute call throws, whatever it throws.
/// While the results are read, and when a command object executes, only a <see cref="DbException"/> does, so a row that cannot be mapped keeps the entry.
/// A <see cref="DbException"/> from the caller's own code inside the call is not told apart and costs one more lookup. Nothing is retried.
/// </para>
/// </remarks>
static class ProcedureParameterNames
{
	/// <summary>
	/// How many procedures one source keeps; past it they are all dropped and read again
	/// as they are called. The shared entries hold at most as many, and past it new sets go
	/// to their source.
	/// </summary>
	// A memory cap, for procedure names built at run time and for many databases behind one factory. A procedure with five parameters takes about
	// 1.2 KB with its matches (measured on .NET 11, x64), so a full source holds about 1.2 MB.
	public const int MaxProcedures = 1024;

	/// <summary>The entries of one source.</summary>
	public sealed class Entries
	{
		public Entries() => Weak = new(this);

		/// <summary>Gets the entries by procedure.</summary>
		public ConcurrentDictionary<ProcedureKey, NameSet> ByProcedure { get; } = new(concurrencyLevel: 1, capacity: 4);

		/// <summary>Gets the reference an entry holds back to here: weak, so a set kept elsewhere keeps no source's entries.</summary>
		public WeakReference<Entries> Weak { get; }
	}

	/// <summary>
	/// The entries of each source for the library's own command types, held weakly.
	/// </summary>
	static readonly ConditionalWeakTable<object, Entries> Sources = new();

	/// <summary>
	/// The entries of each source for command types of the user's own, held weakly.
	/// </summary>
	static readonly ConditionalWeakTable<object, Entries> UserSources = new();

	/// <summary>
	/// The entries shared by every source: schema-qualified procedures of a server and a
	/// database.
	/// </summary>
	// Held for the life of the process and never cleared, so the weak reference every entry
	// holds back to it never goes: Forget works as for a source's entries. The keys'
	// provider types are kept alive with it.
	public static readonly Entries Shared = new();

	/// <summary>
	/// Gets the kept names of a procedure for a command of the library's own type, or for
	/// a query: the shared entry first, then the source's.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure.</param>
	/// <returns>The set, or <see langword="null"/> when none is kept.</returns>
	// Per call, beyond Find: two length checks on the key and a scan of the procedure text
	// for a dot, and, only when it holds one, a lookup in the shared entries. When the
	// shared entries were full, the set of a qualified name may also sit in the source's
	// entries, and when a slot is free again another source may share one beside it. If
	// that shared set is forgotten, this falls through to the source's older one: one more
	// call may use it and fail, and Forget then removes it too, so the call after reads the
	// names again. Rare, loud and self-healing, so it is documented rather than guarded.
	public static NameSet? FindShared(object source, ProcedureKey key)
		=> MayBeShared(key) && Shared.ByProcedure.TryGetValue(key, out NameSet? shared)
			? shared
			: Find(source, key);

	/// <summary>
	/// Gets whether a key can hold a shared set, so a lookup can skip the shared entries
	/// when it cannot.
	/// </summary>
	/// <param name="key">The server, database and procedure.</param>
	/// <returns>
	/// <see langword="true"/> if the key names a server and a database and its procedure
	/// text holds a dot; otherwise, <see langword="false"/>.
	/// </returns>
	// Only a schema-qualified name is shared, and a qualified name holds a dot (a bracketed
	// "[dbo].[p]" does too), so a text without one is never in the shared entries. A dot
	// that does not qualify just misses there, as before.
	static bool MayBeShared(ProcedureKey key)
		=> CanShare(key) && key.Procedure.Contains('.');

	/// <summary>
	/// Gets whether a key names a server and a database: only then is its answer shared.
	/// </summary>
	/// <param name="key">The server, database and procedure.</param>
	/// <returns>
	/// <see langword="true"/> if the key names both; otherwise, <see langword="false"/>.
	/// </returns>
	// A connection that is not a DbConnection has no server name, and one that does not know
	// its database reports none: neither is told apart from another.
	static bool CanShare(ProcedureKey key)
		=> key.Server.Length != 0 && key.Database.Length != 0;

	/// <summary>
	/// Gets the kept names of a procedure for a command of the library's own type.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure.</param>
	/// <returns>The set, or <see langword="null"/> when none is kept.</returns>
	public static NameSet? Find(object source, ProcedureKey key)
		=> FindIn(Sources, source, key);

	/// <summary>
	/// Gets the kept names of a procedure for a command type of the user's own.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure.</param>
	/// <returns>The set, or <see langword="null"/> when none is kept.</returns>
	public static NameSet? FindUser(object source, ProcedureKey key)
		=> FindIn(UserSources, source, key);

	static NameSet? FindIn(
		ConditionalWeakTable<object, Entries> table,
		object source,
		ProcedureKey key)
		=> table.TryGetValue(OwnerOf(source), out Entries? entries)
			&& entries.ByProcedure.TryGetValue(key, out NameSet? names)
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

	/// <summary>
	/// Keeps what the lookup answered, for a command of the library's own type.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure the names belong to.</param>
	/// <param name="names">The names as the database reported them; empty or the default array when it reported none.</param>
	/// <returns>The set kept for the procedure: this one, or the one another call kept first.</returns>
	public static NameSet Remember(object source, ProcedureKey key, ImmutableArray<string> names)
		=> RememberIn(Sources, source, key, new(names));

	/// <summary>
	/// Keeps what the lookup answered, for a command type of the user's own.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure the names belong to.</param>
	/// <param name="names">
	/// The names the database reported; none when it reported none.
	/// </param>
	/// <returns>The set kept for the procedure: this one, or the one kept first.</returns>
	public static NameSet RememberUser(
		object source,
		ProcedureKey key,
		ImmutableArray<string> names)
		=> RememberIn(UserSources, source, key, new(names));

	static NameSet RememberIn(
		ConditionalWeakTable<object, Entries> table,
		object source,
		ProcedureKey key,
		in ProcedureRead read)
	{
		Entries entries = table.GetValue(OwnerOf(source), static _ => new Entries());
		// Only here, where a lookup was just paid for, is the bound checked.
		if (entries.ByProcedure.Count >= MaxProcedures && !entries.ByProcedure.ContainsKey(key)) entries.ByProcedure.Clear();
		return entries.ByProcedure.GetOrAdd(key, SetOf(read, entries.Weak, key));
	}

	// Complete before it is published: the metadata that came with the names is on it when another call first sees it.
	static NameSet SetOf(in ProcedureRead read, WeakReference<Entries> home, ProcedureKey key)
	{
		var set = new NameSet(
			read.Names.IsDefault ? [] : read.Names,
			home,
			key,
			read.Declared,
			read.TypesTried);
		if (read.Metadata is { } metadata) set.KeepMetadata(metadata);
		return set;
	}

	/// <summary>
	/// Keeps what the lookup answered, for a command of the library's own type or for a
	/// query: shared when it can be, else with its source.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure the names belong to.</param>
	/// <param name="names">
	/// The names the database reported; none when it reported none.
	/// </param>
	/// <returns>The set kept for the procedure: this one, or the one kept first.</returns>
	// Shared only when the answer holds names, the key names a server and a database, the
	// procedure name has a schema, and the shared entries have room. The name is parsed
	// here, after the round trip, and never on a lookup. The room is checked without a lock,
	// so calls that race may overshoot the bound by a few sets: the bound is a memory cap,
	// not an exact count.
	public static NameSet RememberShared(
		object source,
		ProcedureKey key,
		ImmutableArray<string> names)
		=> RememberShared(source, key, new ProcedureRead(names));

	/// <summary>
	/// Keeps what a read told, as <see cref="RememberShared(object, ProcedureKey, ImmutableArray{string})"/> does.
	/// </summary>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="key">The server, database and procedure the names belong to.</param>
	/// <param name="read">What was read.</param>
	/// <returns>The set kept for the procedure: this one, or the one kept first.</returns>
	public static NameSet RememberShared(
		object source,
		ProcedureKey key,
		in ProcedureRead read)
	{
		if (read.Names.IsDefaultOrEmpty
			|| !CanShare(key)
			|| ProcedureSchemaNames.Restrictions(key.Procedure) is not { } restrictions
			|| restrictions[1] is null
			|| Shared.ByProcedure.Count >= MaxProcedures)
		{
			return RememberIn(Sources, source, key, read);
		}

		return Shared.ByProcedure.GetOrAdd(key, SetOf(read, Shared.Weak, key));
	}

	/// <summary>
	/// Puts a set made from a newer read in the place of an older one.
	/// </summary>
	/// <param name="old">The set the call used.</param>
	/// <param name="source">The object commands take their connections from.</param>
	/// <param name="read">What was just read; it has names.</param>
	/// <returns>The set made from <paramref name="read"/>, or, when the old one was already gone, the one now kept.</returns>
	public static NameSet Replace(NameSet old, object source, in ProcedureRead read)
	{
		if (old.Home is { } home && home.TryGetTarget(out Entries? entries) && entries.ByProcedure.ContainsKey(old.Key))
		{
			// This read takes the place, whatever took the old set's meanwhile, so the set a call uses is the one kept: its
			// failure forgets it. Of two reads that race, the one that finishes last stays; a stale one is read again when it fails.
			NameSet next = SetOf(read, entries.Weak, old.Key);
			entries.ByProcedure[old.Key] = next;
			return next;
		}

		return RememberShared(source, old.Key, read);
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
			// A set of a source's own entries is removed from there only: see FindShared for
			// the older set a forgotten shared one can fall through to.
			((ICollection<KeyValuePair<ProcedureKey, NameSet>>)entries.ByProcedure).Remove(new(names.Key, names));
		}

		return false;
	}

	/// <summary>
	/// <see cref="Forget"/> for a call that failed, unless the failure says nothing about the procedure's parameters:
	/// a cancellation, a <see cref="ParamException"/> (a value was refused), or a database failure that is known to pass,
	/// such as a timeout or a deadlock.
	/// </summary>
	/// <param name="names">The set the call used, or <see langword="null"/>.</param>
	/// <param name="exception">The failure.</param>
	/// <returns><see langword="false"/>.</returns>
	// Every place a call can fail asks this one method: while the command is built and while the provider executes it for
	// any exception, since the provider can refuse a value against a type the procedure no longer declares; while the
	// results are read only for a DbException, so a row that cannot be mapped keeps the set.
	public static bool ForgetAfter(NameSet? names, Exception exception)
		=> exception is not (OperationCanceledException or ParamException)
		&& !(exception is DbException failure && Passes(failure))
		&& Forget(names);

	// What the provider package knows to pass, and what the provider itself marks so.
	static bool Passes(DbException failure)
		=> ProviderParamTypes.Current?.SaysNothingAboutParameters(failure) == true
#if NET6_0_OR_GREATER
		|| failure.IsTransient
#endif
		;
}
