using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

/// <summary>
/// The name a capture reads, and the names it is matched by.
/// </summary>
/// <param name="name">The name.</param>
sealed class CaptureName(string name)
{
	/// <summary>Gets the derived name.</summary>
	public string Name { get; } = name;

	/// <summary>
	/// Gets the names the capture is matched by, most specific first: the name
	/// as written, then without an <c>m_</c> or <c>s_</c> prefix
	/// (<c>m_total</c> gives <c>total</c>). A leading underscore is left to the
	/// matcher's underscore tier. The default value means only
	/// <see cref="Name"/>.
	/// </summary>
	public ImmutableArray<string> Candidates { get; } = Prefixed(name);

	static ImmutableArray<string> Prefixed(string name)
	{
		int prefix = ParameterNames.FieldPrefixLength(name, 0, name.Length);
		return prefix < 2
			? default
			: [name, name[prefix..]];
	}
}

/// <summary>
/// Reads the name of an output parameter from the text of the capture's
/// <c>name</c> argument: what the compiler supplies from the variable
/// (<c>DbCapture&lt;int&gt; total</c>, <c>this.total</c>), or what the caller
/// typed (<c>"total"</c>). One rule for both.
/// </summary>
static class CaptureNames
{
	// Texts that are not one plain name are worked out once each. The table
	// holds one entry per distinct such text, weakly: an entry is released with
	// its text, so a typed text built at runtime adds entries until it is
	// collected. A plain name has no entry.
	static readonly ConditionalWeakTable<string, Parsed> Cache = new();

	sealed class Parsed(CaptureName? name)
	{
		public CaptureName? Name { get; } = name;
	}

	/// <summary>
	/// Gets the name the text gives.
	/// </summary>
	/// <param name="text">The text of the argument, or what was passed.</param>
	/// <returns>The name.</returns>
	/// <exception cref="ArgumentException">No name can be taken from the
	/// text.</exception>
	public static CaptureName From(string? text)
		=> TryFrom(text) ?? throw NoName(text);

	/// <summary>
	/// Gets the name the text gives, or <see langword="null"/> when it gives
	/// none.
	/// </summary>
	/// <param name="text">The text of the argument, or what was passed.</param>
	/// <returns>The name, or <see langword="null"/>.</returns>
	public static CaptureName? TryFrom(string? text)
	{
		if (string.IsNullOrWhiteSpace(text)) return null;

		if (IsPlain(text!))
		{
			// A typed value: "$", "#" and the like are part of the name; one
			// leading @ or : is dropped.
			string plain = text![0] is '@' or ':' ? text[1..] : text;
			return plain.Length == 0 || plain == "_"
				? null
				: new CaptureName(plain);
		}

		return Cache
			.GetValue(text!, static t => new Parsed(Derive(t)))
			.Name;
	}

	// A plain name has none of the characters of a declaration or a chain.
	static bool IsPlain(string text)
	{
		foreach (char c in text)
		{
			if (c is '.' or '[' or ']' or '(' or ')' or '<' or '>' or ','
				|| char.IsWhiteSpace(c))
			{
				return false;
			}
		}

		return true;
	}

	// The last identifier: the declared variable (after its type), a local,
	// or the last member of a chain. A discard, an element access that ends the
	// text, and anything that does not end in an identifier have none.
	static CaptureName? Derive(string text)
	{
		int end = text.Length;
		while (end > 0 && char.IsWhiteSpace(text[end - 1])) end--;

		int start = end;
		while (start > 0
			&& (char.IsLetterOrDigit(text[start - 1]) || text[start - 1] == '_'))
		{
			start--;
		}

		if (start == end || char.IsDigit(text[start])) return null;

		string name = text[start..end];
		return name == "_" ? null : new CaptureName(name);
	}

	// The argument is the capture's name, which the caller sees as the optional
	// last argument of every capture call.
	[SuppressMessage(
		"Usage",
		"CA2208:Instantiate argument exceptions correctly")]
	static ArgumentException NoName(string? text)
		=> new(
			(text is null
				? "The output parameter's name was not given: the compiler did "
				+ "not supply the variable's name (that needs a C# 10 compiler "
				+ "or newer, and a dynamic call gives none), or null was "
				+ "passed. "
				: string.IsNullOrWhiteSpace(text)
				? "The output parameter's name is empty: the name passed last "
				+ "is empty or only white space. "
				: $"Cannot take the output parameter's name from '{text}': a "
				+ "discard (_) and an element access (arr[0]) have no name. ")
			+ "Declare a variable named after the parameter, or pass the name "
			+ "last: CaptureOutput(out DbCapture<int> x, \"total\").",
			"name");
}
