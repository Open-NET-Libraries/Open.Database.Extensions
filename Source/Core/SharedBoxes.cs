namespace Open.Database.Extensions;

/// <summary>
/// One box for each <see cref="bool"/> and for each small <see cref="int"/>, shared by every call that adds the value
/// to a definition as a <see cref="bool"/> or an <see cref="int"/>.
/// </summary>
/// <remarks>
/// A call is built before there is a connection, so a box is shared when the value is added, and at bind time the
/// command's type decides who gets it: a provider package that registered <see cref="CommandSwitches.SharesBoxes"/>
/// is handed the shared box as <c>parameter.Value</c>; any other provider gets a copy of its own, which is what it
/// is given by ADO.NET. Nothing may write into a shared box in place (<c>Unsafe.Unbox</c>, reflection): that would change
/// the value every other call in the process sends. A provider that returns a value, as for an output parameter,
/// replaces <c>Value</c> with another object. A shared box comes only from <c>DbQueryParams.Box&lt;T&gt;</c>, for a call of a definition:
/// the helpers that add a parameter to a command take the caller's own object.
/// </remarks>
static class SharedBoxes
{
	// -1 is a common "none", and 0 to 255 covers counts, page sizes and codes. About 8 KB, made once and kept for the life of the process.
	const int Lowest = -1;
	const int Highest = 255;

	static readonly object True = true;
	static readonly object False = false;

	/// <summary>Gets the box of a <see cref="bool"/>.</summary>
	/// <param name="value">The value.</param>
	public static object Of(bool value)
		=> value ? True : False;

	/// <summary>Gets the box of a small <see cref="int"/>.</summary>
	/// <param name="value">The value.</param>
	/// <returns>The box; <see langword="null"/> when the value has no shared box.</returns>
	public static object? Of(int value)
		=> value is >= Lowest and <= Highest ? Integers.Boxes[value - Lowest] : null;

	/// <summary>Determines whether a boxed value is one of the shared boxes.</summary>
	/// <param name="value">The boxed value.</param>
	/// <returns><see langword="true"/> if it is the shared box of its value; otherwise, <see langword="false"/>.</returns>
	public static bool IsShared(object value)
		=> value switch
		{
			bool b => ReferenceEquals(value, Of(b)),
			int i => ReferenceEquals(value, Of(i)),
			_ => false,
		};

	/// <summary>Boxes the value of a shared box again, so the copy is the caller's own.</summary>
	/// <param name="shared">A shared box: a <see cref="bool"/> or an <see cref="int"/>.</param>
	/// <returns>A new box with the same value.</returns>
	// Not RuntimeHelpers.GetObjectValue: it hands a boxed primitive back as it is.
	public static object CopyOf(object shared)
	{
		if (shared is bool b) return b;
		return (int)shared;
	}

	// Made on the first int, not on the first bool.
	static class Integers
	{
		public static readonly object[] Boxes = Make();

		static object[] Make()
		{
			var boxes = new object[Highest - Lowest + 1];
			for (int i = 0; i < boxes.Length; i++) boxes[i] = i + Lowest;
			return boxes;
		}
	}
}
