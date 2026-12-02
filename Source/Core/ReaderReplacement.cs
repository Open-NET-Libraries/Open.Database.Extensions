namespace Open.Database.Extensions;

// Whether a command type re-implements IExecuteReader, which a capture cannot
// allow: a captured run reads through the library's own reader, so a type that
// replaces that reader would be skipped silently. The answer is a property of
// the type, found once with reflection and kept in a table that does not hold
// the type alive. Only a captured run asks; an uncaptured call never does.
static class ReaderReplacement
{
	// The two answers, as reference values, which the table needs.
	static readonly object Replaced = new();
	static readonly object Kept = new();

	static readonly ConditionalWeakTable<Type, object> Answers = new();
	static readonly ConditionalWeakTable<Type, StrongBox<int>> Lookups = new();

	/// <summary>Gets how many times the type was looked up with
	/// reflection.</summary>
	/// <param name="type">The command type.</param>
	/// <returns>The count: one per successful lookup, so one after the first
	/// captured run of a type that is not a library command; a failed
	/// lookup is retried and counted again.</returns>
	public static int LookupCount(Type type)
		=> Lookups.TryGetValue(type, out StrongBox<int>? count)
			? Volatile.Read(ref count.Value)
			: 0;

	/// <summary>Gets whether the type re-implements
	/// <see cref="IExecuteReader"/>.</summary>
	/// <param name="type">The command type.</param>
	/// <returns><see langword="true"/> if any method that implements the
	/// interface, or an interface that extends it, is declared by a type other
	/// than the library's command bases.</returns>
	/// <exception cref="InvalidOperationException">The lookup failed; the
	/// failure is not cached, so the next call looks again.</exception>
	public static bool Of(Type type)
		=> ReferenceEquals(Answers.GetValue(type, Detect), Replaced);

	static object Detect(Type type)
	{
		StrongBox<int> count = Lookups.GetOrCreateValue(type);
		Interlocked.Increment(ref count.Value);

		try
		{
			foreach (Type face in type.GetInterfaces())
			{
				if (!typeof(IExecuteReader).IsAssignableFrom(face))
				{
					continue;
				}

				InterfaceMapping map = type.GetInterfaceMap(face);
				foreach (MethodInfo target in map.TargetMethods)
				{
					if (!IsLibraryBase(target.DeclaringType))
					{
						return Replaced;
					}
				}
			}

			return Kept;
		}
		catch (Exception ex)
		{
			throw new InvalidOperationException(
				CaptureMessages.ReplacementUnknown(type, ex.Message),
				ex);
		}
	}

	// A plain command maps to the constructed base, never the open
	// definition; a database command re-lists IExecuteReaderAsync, so it may
	// map to either base.
	static bool IsLibraryBase(Type? declaring)
		=> declaring is { IsGenericType: true }
		&& declaring.GetGenericTypeDefinition() is { } definition
		&& (definition == typeof(ExpressiveCommandBase<,,,,>)
			|| definition == typeof(ExpressiveDbCommandBase<,,,,>));
}
