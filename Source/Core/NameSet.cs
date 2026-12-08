using System.Collections.Concurrent;
using System.Diagnostics;

namespace Open.Database.Extensions;

/// <summary>
/// One set of real parameter names (a procedure's, or the <c>@name</c> markers of a SQL text) and what is worked out from it:
/// the names without their <c>@</c>, once, and the real name each argument expression matched, so a repeat execution does no matching.
/// </summary>
sealed class NameSet
{
	// Past this many, a match is worked out on every call.
	const int MaxMatches = 256;

	/// <summary>
	/// The real name each expression matched (<see langword="null"/>: it
	/// matches nothing), by the expression as the caller wrote it.
	/// </summary>
	/// <remarks>
	/// A procedure's set is dropped when a call that used it fails, and a new one made.
	/// A set with no names (none could be read) is never asked to match: callers
	/// check that a set has names first.
	/// </remarks>
	// Compiler-supplied argument texts and member names are few; the limit is for texts a caller passes by hand, which could be any number.
	// One write lock: a match is written once, then only read, and a lock per processor would be most of what a set takes.
	readonly ConcurrentDictionary<string, string?> _matches = new(concurrencyLevel: 1, capacity: 4, StringComparer.Ordinal);

	/// <summary>The real name each given name matched, by the name as the caller gave it (see <see cref="MatchName"/>).</summary>
	readonly ConcurrentDictionary<string, string?> _nameMatches = new(concurrencyLevel: 1, capacity: 4, StringComparer.Ordinal);

	/// <summary>Initializes a new instance from the names as the provider reported them (a leading <c>@</c> is fine); never the default array, but may be empty.</summary>
	/// <param name="names">The names.</param>
	/// <param name="home">Where a procedure's set is kept (see <see cref="Home"/>).</param>
	/// <param name="key">What it is kept under.</param>
	/// <param name="declared">How the procedure declares each name, in the order of <paramref name="names"/>, or <see langword="null"/>.</param>
	/// <param name="typesTried">Whether a provider package was there to ask for the declarations.</param>
	// The names and declarations are set here, before the set is published, and never change;
	// what is written afterwards is the metadata (once) and two one-way memos.
	public NameSet(
		ImmutableArray<string> names,
		WeakReference<ProcedureParameterNames.Entries>? home = null,
		ProcedureKey key = default,
		DeclaredParam?[]? declared = null,
		bool typesTried = false)
	{
		Debug.Assert(!names.IsDefault, "A set is made from names, not from 'not known'.");
		_declared = declared;
		_typesTried = typesTried;
		Home = home;
		Key = key;
		Names = names;
		BareNames = ParameterNames.BareNames(names);
	}

	/// <summary>Where a procedure's set is kept; <see langword="null"/> for a text's, which is never forgotten.</summary>
	// Weak: sets are also held by caches that live as long as the process.
	public WeakReference<ProcedureParameterNames.Entries>? Home { get; }

	/// <summary>What it is kept under in <see cref="Home"/>.</summary>
	public ProcedureKey Key { get; }

	/// <summary>The names as the provider reported them.</summary>
	public ImmutableArray<string> Names { get; }

	/// <summary>The same names without a leading <c>@</c>.</summary>
	public ImmutableArray<string> BareNames { get; }

	/// <summary>One name of the set, with its place in it.</summary>
	/// <param name="real">The name as the set holds it, with its <c>@</c> when it has one.</param>
	/// <param name="index">The place of the name in <see cref="Names"/>.</param>
	// Held once per set: a call that stores it allocates nothing, and a call that binds it knows its place without looking the name up.
	public sealed class Entry(string real, int index)
	{
		/// <summary>Gets the name as the set holds it.</summary>
		public string Real { get; } = real;

		/// <summary>Gets the place of the name in the set.</summary>
		public int Index { get; } = index;
	}

	/// <summary>
	/// Compares names the way a command compares its parameters: without a leading <c>@</c>, ignoring case.
	/// </summary>
	sealed class BareComparer : IEqualityComparer<string>
	{
		public static readonly BareComparer Instance = new();

		public bool Equals(string? x, string? y)
			=> DbQueryBinding.Bare(x!).Equals(DbQueryBinding.Bare(y!), StringComparison.OrdinalIgnoreCase);

		public int GetHashCode(string obj)
		{
			unchecked
			{
				int h = 17;
				foreach (char c in DbQueryBinding.Bare(obj)) h = h * 31 + char.ToUpperInvariant(c);
				return h;
			}
		}
	}

	/// <summary>Whether a provider package has been asked for the declarations; it only ever turns on.</summary>
	bool _typesTried;

	/// <summary>
	/// Gets whether a provider package was there when the set was read, or a later read for it was tried. A set without that is read once more when a provider has registered.
	/// </summary>
	public bool TypesTried => Volatile.Read(ref _typesTried);

	/// <summary>Records that the read for the declarations was answered with nothing to keep, so it is not repeated.</summary>
	public void MarkTypesTried()
		=> Volatile.Write(ref _typesTried, true);

	/// <summary>The declarations of the definition whose names were last found in this set (see <see cref="DbQuery.MissingName"/>).</summary>
	// One slot, so a check costs one comparison however many definitions there are, and holds on to one definition's declarations at most.
	ParamDeclaration[]? _checked;

	/// <summary>Determines whether these declarations were the last found to name parameters of this set.</summary>
	public bool Passed(ParamDeclaration[] declarations)
		=> ReferenceEquals(Volatile.Read(ref _checked), declarations);

	/// <summary>Records that every one of these declarations names a parameter of this set.</summary>
	public void MarkPassed(ParamDeclaration[] declarations)
		=> Volatile.Write(ref _checked, declarations);

	/// <summary>The declared name this set last refused: the set was read for it, and it is not there.</summary>
	// A name, not a definition's declarations: a definition made for each call refuses the same name each time.
	string? _refused;

	/// <summary>Determines whether this is the name the set last refused.</summary>
	public bool Refused(string name)
		=> Volatile.Read(ref _refused) is { } refused && DbQueryBinding.SameName(refused, name);

	/// <summary>Records that a declared name is no parameter of this set, so that it is not read again to say so.</summary>
	public void MarkRefused(string name)
		=> Volatile.Write(ref _refused, name);

	/// <summary>How the procedure declares each input parameter, aligned with <see cref="Names"/>; <see langword="null"/> when no provider told.</summary>
	readonly DeclaredParam?[]? _declared;

	/// <summary>Gets whether the procedure's declared types are known.</summary>
	public bool HasDeclared => _declared is not null;

	/// <summary>Gets how the procedure declares a parameter, or <see langword="null"/> when it is not known.</summary>
	public DeclaredParam? DeclaredAt(Entry? entry)
		=> entry is not null && _declared is { } declared && entry.Index < declared.Length
			? declared[entry.Index]
			: null;

	/// <summary>What the database says about each parameter; <see langword="null"/> when it was not asked.</summary>
	// Written at most once, and only by a call with output parameters (see
	// ProcedureParameterMetadata): a set that was never asked for them holds nothing
	// more. It lives and dies with the set, so the cap on the sets
	// (ProcedureParameterNames) bounds it too, and there is no timer.
	ParameterMetadata? _metadata;

	/// <summary>
	/// Gets what the database says about each parameter: <see langword="null"/> when it was not asked, <see cref="ParameterMetadata.Unknown"/> when it was asked and nothing is known.
	/// </summary>
	public ParameterMetadata? Metadata
		=> Volatile.Read(ref _metadata);

	/// <summary>
	/// Gets whether the set is a procedure's own (a text's markers never have metadata), with names, and has not been asked for its metadata yet.
	/// </summary>
	public bool NeedsMetadata
		=> this is { Home: not null, Names.Length: > 0, Metadata: null };

	/// <summary>
	/// Keeps what the database said about each parameter, unless another call has kept its answer first.
	/// </summary>
	/// <param name="metadata">The metadata, aligned with <see cref="Names"/>.</param>
	// Two threads may both ask; the first answer stays, and the answers are
	// the same.
	public void KeepMetadata(ParameterMetadata metadata)
		=> Interlocked.CompareExchange(ref _metadata, metadata, null);

	/// <summary>The entries by name, without the <c>@</c> and ignoring case; built when first asked, never changed.</summary>
	Dictionary<string, Entry>? _entries;

	/// <summary>
	/// Finds a name of the set, written with or without its <c>@</c> and in any case.
	/// </summary>
	/// <remarks>
	/// When two names differ only in case or in the <c>@</c> the first is the one found.
	/// </remarks>
	/// <param name="name">The name to look for.</param>
	/// <returns>The entry, or <see langword="null"/> when the set has no such name.</returns>
	public Entry? Find(string name)
	{
		// Allocates nothing once the set has been asked.
		Dictionary<string, Entry> entries = Volatile.Read(ref _entries) ?? BuildEntries();
		return entries.TryGetValue(name, out Entry? found) ? found : null;
	}

	/// <summary>
	/// The real name that a name given as it is stands for, or <see langword="null"/> when it matches none: the way an argument of <c>AddParam</c> matches, from one candidate that is the name itself.
	/// </summary>
	/// <remarks>
	/// The four tiers, exact first, a lower tier only when no higher one matches.
	/// The answer is remembered apart from <see cref="Match"/>, which is keyed by argument text.
	/// An ambiguity throws and is not remembered.
	/// </remarks>
	/// <param name="name">The name as the caller gave it, with or without its <c>@</c>.</param>
	/// <param name="procedure">The procedure's name or the command text, for the message of an ambiguity.</param>
	/// <param name="subject">What matches, for the message of an ambiguity.</param>
	/// <param name="fix">What to do about an ambiguity.</param>
	/// <param name="declares">The words before the declared names in the message of an ambiguity.</param>
	/// <returns>The real name, or <see langword="null"/> when the name matches none.</returns>
	/// <exception cref="InvalidOperationException">The name fits more than one parameter equally well.</exception>
	public string? MatchName(
		string name,
		string procedure,
		string subject,
		string fix,
		string declares)
	{
		if (_nameMatches.TryGetValue(name, out string? remembered)) return remembered;

		string bare = name.Length > 0 && name[0] == '@' ? name[1..] : name;

		// Two threads may both match and store: the answer is the same.
		string? found = ParameterNames.MatchBareAs(
			[bare], Names, BareNames, name, procedure, subject, fix, declares);
		if (_nameMatches.Count < MaxMatches) _nameMatches[name] = found;

		return found;
	}

	Dictionary<string, Entry> BuildEntries()
	{
		var entries = new Dictionary<string, Entry>(Names.Length, BareComparer.Instance);
		for (int i = 0; i < Names.Length; i++)
		{
			if (!entries.ContainsKey(Names[i])) entries.Add(Names[i], new Entry(Names[i], i));
		}

		// Two threads may both build: one wins for both, because an entry is also told apart by reference (TypedName).
		return Interlocked.CompareExchange(ref _entries, entries, null) ?? entries;
	}

	/// <summary>
	/// The real name that the argument expression stands for, or <see langword="null"/> when it matches none.
	/// </summary>
	/// <remarks>
	/// The answer is remembered. An ambiguity throws (see <see cref="ParameterNames.MatchBareAs"/>) and is not remembered, so it throws on every call.
	/// </remarks>
	/// <param name="expression">The text of the argument, or the name of a member of an <c>AddParams</c> object.</param>
	/// <param name="procedure">The procedure's name or the command text, for the message of an ambiguity.</param>
	/// <param name="subject">What matches, for the message of an ambiguity; <see langword="null"/> names the argument.</param>
	/// <param name="declares">The words before the declared names in the message of an ambiguity.</param>
	/// <returns>The real name, or <see langword="null"/> when the expression matches none.</returns>
	/// <exception cref="ArgumentException">The expression is not derivable.</exception>
	/// <exception cref="InvalidOperationException">The expression fits more than one name equally well.</exception>
	public string? Match(
		string expression,
		string procedure,
		string? subject = null,
		string declares = ParameterNameMessages.ProcedureDeclares)
	{
		if (_matches.TryGetValue(expression, out string? remembered)) return remembered;

		// An argument of AddParam(value) was described when it was added; the member of an AddParams object is not derivable if it is a verbatim keyword, which Candidates reports.
		ImmutableArray<string> candidates = ParameterNames.Describe(expression)?.Candidates ?? ParameterNames.Candidates(expression);

		// Two threads may both match and store: the answer is the same.
		string? found = ParameterNames.MatchBareAs(
			candidates, Names, BareNames, expression, procedure, subject,
			declares: declares);
		if (_matches.Count < MaxMatches) _matches[expression] = found;

		return found;
	}
}
