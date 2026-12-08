namespace Open.Database.Extensions;

/// <summary>One parameter name with the type given for it.</summary>
// Held once per definition (DbQuery.PairFor), so a call that stores it in its name slot allocates nothing.
sealed class TypedName(object name, in ParamSpec spec)
{
	readonly ParamSpec _spec = spec;

	/// <summary>Gets how the parameter is named: a string, or a <see cref="NameSet.Entry"/>.</summary>
	public object Name { get; } = name;

	public ParamSpec Spec => _spec;

	/// <summary>Gets the name as text.</summary>
	public string Text
		=> Name is NameSet.Entry entry ? entry.Real : (string)Name;

	/// <summary>Determines whether this is the name, spelled the same way, with the same type.</summary>
	public bool Is(object name, in ParamSpec spec)
		=> (ReferenceEquals(Name, name) || (Name is string mine && name is string other && string.Equals(mine, other, StringComparison.Ordinal)))
		&& _spec.Equals(spec);
}
