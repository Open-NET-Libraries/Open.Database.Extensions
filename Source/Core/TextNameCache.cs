namespace Open.Database.Extensions;

/// <summary>
/// Finds the real names of the derived arguments of a text command in the <c>@name</c> markers of its SQL text.
/// </summary>
/// <remarks>
/// A text that is an interned string (a literal or a <see langword="const"/>) is read once into a
/// <see cref="NameSet"/> remembered by the text object (weakly: the entry goes when the string is released).
/// Any other text, such as one put together at run time, is scanned for each argument on every run and nothing about it is remembered.
/// There are as many interned texts as the code has literals, while a run-time text is a new string on every call; so no table gains an entry per call or holds a text.
/// Scanning such a text takes time on every run, but the scan allocates nothing.
/// The list of parameters is sized from the markers (see <see cref="CountMarkers"/>): up to four, each written once, it is the size a literal's is.
/// Past that, or with a marker written twice, the two lists can differ in size.
/// </remarks>
static class TextNameCache
{
	/// <summary>
	/// The remembered sets, only for interned texts, by the text object itself.
	/// </summary>
	/// <remarks>An entry goes when its string is released.</remarks>
	static readonly ConditionalWeakTable<string, NameSet> ByReference = new();

	// Looking it up allocates nothing.
	/// <summary>
	/// Gets the remembered set of an interned text, made on first use; <see langword="null"/> for a text that is not interned, which is scanned.
	/// </summary>
	/// <remarks>
	/// The text itself must be the interned object: a string built at run time with the characters of a literal is another object, and is scanned.
	/// </remarks>
	/// <param name="text">The SQL text.</param>
	/// <returns>The set of its markers, or <see langword="null"/> when the text is not interned.</returns>
	public static NameSet? Get(string text)
		=> ByReference.TryGetValue(text, out NameSet? known)
			? known
			: ReferenceEquals(string.IsInterned(text), text)
				? ByReference.GetValue(text, static t => new NameSet(SqlTextParameters.Parse(t)))
				: null;

	// What a List<T> takes on its first growth: a count that stops here never makes a list larger than one that was not sized.
	const int MostCounted = 4;

	/// <summary>
	/// Counts the markers of a text that has no remembered set, to size its list of parameters; stops at four.
	/// </summary>
	/// <remarks>
	/// A marker written twice counts twice: telling them apart would compare each with all before it.
	/// </remarks>
	/// <param name="text">The SQL text.</param>
	/// <returns>The count, from 0 to 4.</returns>
	public static int CountMarkers(string text)
	{
		// Allocates nothing.
		int position = 0, count = 0;
		while (count < MostCounted && SqlTextParameters.NextMarker(text, ref position, out _, out _))
			count++;

		return count;
	}

	/// <summary>Determines whether the text has at least one marker (otherwise its parameter names are not known).</summary>
	/// <param name="text">The SQL text.</param>
	/// <returns><see langword="true"/> if the text has a marker; otherwise, <see langword="false"/>.</returns>
	public static bool HasMarkers(string text)
	{
		int position = 0;
		return SqlTextParameters.NextMarker(text, ref position, out _, out _);
	}

	/// <summary>
	/// Gets the marker (with its <c>@</c>) that the argument expression stands for, as the text spells it, or <see langword="null"/> when none fits.
	/// </summary>
	/// <param name="text">The SQL text.</param>
	/// <param name="expression">The text of the argument.</param>
	/// <returns>The marker, or <see langword="null"/> when none fits.</returns>
	/// <exception cref="InvalidOperationException">The expression fits more than one marker equally well.</exception>
	public static string? Scan(string text, string expression)
	{
		// The answer is the one NameSet.Match gives over the parsed tokens, found without parsing.
		// It allocates nothing once the expression has been seen and its marker was found before.
		// An expression that is not derivable (or none the cache described) takes the slow way, which gives its own errors.
		if (ParameterNames.Describe(expression) is not { } described)
			return Slow(text, expression);

		// An ambiguity throws with the names the text declares in its message: the parsed way makes it.
		return ParameterNames.Scan(text, described.Candidates, out ReadOnlySpan<char> real) switch
		{
			ParameterNames.ScanResult.Found => described.Real(real),
			ParameterNames.ScanResult.None => null,
			_ => Slow(text, expression),
		};
	}

	static string? Slow(string text, string expression)
		=> new NameSet(SqlTextParameters.Parse(text))
			.Match(expression, text, declares: ParameterNameMessages.ItDeclares);
}
