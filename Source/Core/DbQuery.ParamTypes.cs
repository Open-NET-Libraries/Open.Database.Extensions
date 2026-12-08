namespace Open.Database.Extensions;

public sealed partial class DbQuery
{
	/// <summary>How many (name, type) pairs given on calls a definition remembers.</summary>
	internal static readonly int MaxPairs = 32;

	/// <summary>The pairs, never more than <see cref="MaxPairs"/>: copied on write and published with one compare-and-swap.</summary>
	// A memo, not part of the definition: left out of equality and hash.
	TypedName[]? _pairs;

	/// <summary>What the definition declares for its parameters, in the order of the names, or <see langword="null"/>.</summary>
	readonly ParamDeclaration[]? _declared;

	/// <summary>Whether the names of the declarations were asked for on a call that wrote every name (see <see cref="NamesAsked"/>).</summary>
	// A memo, as the pairs are.
	bool _namesAsked;

	/// <summary>Whether the command text is a name with a schema: 0 until asked, then 1 or -1.</summary>
	// A memo too. Asking splits the name, which allocates, and a call that may not read the procedure asks every time.
	int _schemaNamed;

	/// <summary>Gets whether the command text is a procedure name with a schema.</summary>
	internal bool NamesASchema
	{
		get
		{
			int known = Volatile.Read(ref _schemaNamed);
			if (known == 0)
			{
				known = ProcedureSchemaNames.Restrictions(CommandText) is [_, not null, ..] ? 1 : -1;
				Volatile.Write(ref _schemaNamed, known);
			}

			return known > 0;
		}
	}

	/// <summary>Gets whether the declared names are to be checked against a procedure's parameters.</summary>
	internal bool ChecksNames
		=> _declared is not null && Kind == CommandType.StoredProcedure;

	/// <summary>
	/// Gets whether a call that wrote every name has checked the declarations, or found that it could not: later ones do not ask.
	/// </summary>
	internal bool NamesAsked => Volatile.Read(ref _namesAsked);

	internal void MarkNamesAsked()
		=> Volatile.Write(ref _namesAsked, true);

	/// <summary>
	/// Checks that every declared name is a parameter of the procedure, as a set just read gives them. A set that refuses keeps that it did.
	/// </summary>
	/// <param name="set">The procedure's parameters; a set with no names cannot tell.</param>
	/// <exception cref="ParamException">A declared name is not one of them.</exception>
	internal void CheckNames(NameSet set)
	{
		if (MissingName(set) is not { } missing) return;

		set.MarkRefused(missing);
		throw new ParamException(ParamTypeMessages.NotInProcedure(missing, CommandText, set.Names), missing);
	}

	/// <summary>
	/// Gets the first declared name that is not a parameter in the set, or <see langword="null"/> when there is none or the set cannot tell.
	/// </summary>
	internal string? MissingName(NameSet set)
	{
		ParamDeclaration[]? declared = _declared;
		if (declared is null || set.Names.Length == 0 || set.Passed(declared)) return null;

		foreach (ParamDeclaration declaration in declared)
		{
			if (set.Find(declaration.Name) is null) return declaration.Name;
		}

		set.MarkPassed(declared);
		return null;
	}

	/// <summary>Gets the remembered pairs.</summary>
	internal ReadOnlySpan<TypedName> Pairs => Volatile.Read(ref _pairs);

	/// <summary>Gets the declarations, empty when there is none.</summary>
	internal ReadOnlySpan<ParamDeclaration> Declarations => _declared;

	/// <summary>
	/// Returns a new definition that declares the type of a parameter; this one is not changed.
	/// </summary>
	/// <remarks>
	/// Every call of the definition then sends the parameter with this type, however its value is added.
	/// What is left out (0 or <see langword="null"/>) is not stated, and a stored procedure may answer it.
	/// A string or binary value longer than a stated size throws <see cref="ParamException"/> before anything is sent.
	/// </remarks>
	/// <param name="name">The name of the parameter, with or without its <c>@</c>.</param>
	/// <param name="type">The database type.</param>
	/// <param name="size">The size in characters for text and in bytes for binary; -1 for max, 0 to leave it out.</param>
	/// <param name="precision">The precision of a decimal, or <see langword="null"/> to leave it out. Give it with <paramref name="scale"/>.</param>
	/// <param name="scale">The scale, or <see langword="null"/> to leave it out.</param>
	/// <returns>The new definition.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException">
	/// <paramref name="name"/> is empty or white space, is not a parameter of the command text, or already has a type.
	/// </exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="size"/> is below -1.</exception>
	public DbQuery ParamType(
		string name,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> ParamType(name, ParamSpec.Of(type, size, precision, scale));

	/// <summary>
	/// Returns a new definition that configures the provider's parameter of a name; this one is not changed.
	/// </summary>
	/// <remarks>
	/// The delegate runs last, after the type, size and checks, and may change anything on the parameter.
	/// Keep the definition in a <see langword="static"/> field: a delegate is compared by reference.
	/// </remarks>
	/// <param name="name">The name of the parameter, with or without its <c>@</c>.</param>
	/// <param name="configure">Configures the parameter. It runs on every call, so it must be safe for concurrent use.</param>
	/// <returns>The new definition.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> or <paramref name="configure"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space, or is not a parameter of the command text.</exception>
	public DbQuery ParamType(string name, Action<DbParameter> configure)
		=> configure is null
			? throw new ArgumentNullException(nameof(configure))
			: Declare(name, null, configure);

	/// <summary>Declares a type as a provider package makes it.</summary>
	internal DbQuery ParamType(string name, in ParamSpec spec)
		=> Declare(name, spec, null);

	DbQuery Declare(string name, ParamSpec? spec, Action<DbParameter>? configure)
	{
		_ = DbQueryCall.CheckedName(name);

		// A text knows its names; one with no names (positional, or none) cannot tell.
		if (TextNames is { Names.Length: > 0 } text && text.Find(name) is null)
			throw new ArgumentException(ParamTypeMessages.NotInText(name, text.Names), nameof(name));

		ParamDeclaration[] kept = _declared ?? [];
		int at = 0;
		int order = 1;
		for (; at < kept.Length; at++)
		{
			order = DbQueryBinding.Bare(kept[at].Name).CompareTo(DbQueryBinding.Bare(name), StringComparison.OrdinalIgnoreCase);
			if (order >= 0) break;
		}

		bool known = at < kept.Length && order == 0;
		ParamDeclaration? existing = known ? kept[at] : null;
		if (spec is not null && existing?.Spec is not null)
			throw new ArgumentException(ParamTypeMessages.DeclaredTwice(name), nameof(name));

		ImmutableArray<Action<DbParameter>> delegates = existing?.Configure ?? [];
		var declaration = new ParamDeclaration(
			existing?.Name ?? name,
			spec ?? existing?.Spec,
			configure is null ? delegates : delegates.Add(configure));

		var next = new ParamDeclaration[known ? kept.Length : kept.Length + 1];
		Array.Copy(kept, next, at);
		next[at] = declaration;
		int rest = known ? at + 1 : at;
		Array.Copy(kept, rest, next, at + 1, kept.Length - rest);
		return new(CommandText, Kind, Timeout, TextNames, Output, next);
	}

	/// <summary>Gets what is declared for a name, or <see langword="null"/>.</summary>
	internal ParamDeclaration? DeclaredFor(string name)
	{
		if (_declared is null) return null;

		foreach (ParamDeclaration declared in _declared)
		{
			if (DbQueryBinding.SameName(declared.Name, name)) return declared;
		}

		return null;
	}

	/// <summary>Runs the declared delegates on the first <paramref name="count"/> parameters of a command: the ones that hold the call's values.</summary>
	internal void Configure(DbCommand command, int count)
	{
		if (_declared is null) return;

		for (int i = 0; i < count; i++)
		{
			DbParameter parameter = command.Parameters[i];
			DeclaredFor(parameter.ParameterName)?.Apply(parameter);
		}
	}

	bool SameDeclarations(DbQuery other)
	{
		ReadOnlySpan<ParamDeclaration> mine = _declared;
		ReadOnlySpan<ParamDeclaration> theirs = other._declared;
		if (mine.Length != theirs.Length) return false;

		for (int i = 0; i < mine.Length; i++)
		{
			if (!mine[i].Same(theirs[i])) return false;
		}

		return true;
	}

	/// <summary>Gets the pair of a name and a type: the remembered one, or a new one, remembered while there is room.</summary>
	internal TypedName PairFor(object name, in ParamSpec spec)
	{
		TypedName[]? pairs = Volatile.Read(ref _pairs);
		TypedName? made = null;
		while (true)
		{
			int kept = pairs?.Length ?? 0;
			for (int i = 0; i < kept; i++)
			{
				if (pairs![i].Is(name, spec)) return pairs[i];
			}

			made ??= new(name, spec);
			if (kept >= MaxPairs) return made;

			var next = new TypedName[kept + 1];
			if (kept > 0) Array.Copy(pairs!, next, kept);
			next[kept] = made;

			// A failed swap means another call added one: look through the new array before trying again.
			TypedName[]? current = Interlocked.CompareExchange(ref _pairs, next, pairs);
			if (ReferenceEquals(current, pairs)) return made;

			pairs = current;
		}
	}
}
