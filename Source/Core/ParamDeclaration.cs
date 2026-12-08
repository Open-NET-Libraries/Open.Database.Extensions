namespace Open.Database.Extensions;

/// <summary>What a definition declares for one parameter: a type, delegates that configure it, or both.</summary>
// Immutable. A second type for a name is refused when it is declared; several delegates all run, in the order declared.
sealed class ParamDeclaration(string name, ParamSpec? spec, ImmutableArray<Action<DbParameter>> configure)
{
	/// <summary>Gets the name as first declared.</summary>
	public string Name { get; } = name;

	public ParamSpec? Spec { get; } = spec;

	public ImmutableArray<Action<DbParameter>> Configure { get; } = configure;

	/// <summary>Runs the delegates on the parameter, after everything else was set on it.</summary>
	public void Apply(DbParameter parameter)
	{
		foreach (Action<DbParameter> configure in Configure) configure(parameter);
	}

	/// <summary>Determines whether two declare the same: names as a command compares them, delegates by reference.</summary>
	public bool Same(ParamDeclaration other)
	{
		if (!DbQueryBinding.SameName(Name, other.Name) || !Nullable.Equals(Spec, other.Spec)) return false;

		if (Configure.Length != other.Configure.Length) return false;

		for (int i = 0; i < Configure.Length; i++)
		{
			if (!ReferenceEquals(Configure[i], other.Configure[i])) return false;
		}

		return true;
	}

	public int Hash()
	{
		unchecked
		{
			int hash = 17;
			foreach (char c in DbQueryBinding.Bare(Name)) hash = (hash * 31) + char.ToUpperInvariant(c);
			hash = (hash * 31) + (Spec is { } spec ? spec.GetHashCode() : 0);
			foreach (Action<DbParameter> configure in Configure) hash = (hash * 31) + RuntimeHelpers.GetHashCode(configure);
			return hash;
		}
	}
}

/// <summary>How a stored procedure declares one of its input parameters.</summary>
/// <param name="spec">The type, with the size or precision and scale the declaration gives.</param>
/// <param name="declaredAs">The declaration as the provider writes it, for a message.</param>
sealed class DeclaredParam(ParamSpec spec, string declaredAs)
{
	readonly ParamSpec _spec = spec;

	public ParamSpec Spec => _spec;

	public string DeclaredAs { get; } = declaredAs;
}
