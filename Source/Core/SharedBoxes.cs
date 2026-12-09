namespace Open.Database.Extensions;

/// <summary>
/// One box for each <see cref="bool"/> and for each small <see cref="int"/>, shared by every call that adds the value
/// to a definition as a <see cref="bool"/> or an <see cref="int"/>.
/// </summary>
/// <remarks>
/// A box is handed to the provider as <c>parameter.Value</c>. Nothing may write into it in place (<c>Unsafe.Unbox</c>,
/// reflection): that would change the value every other call in the process sends. A provider that returns a value,
/// as for an output parameter, replaces <c>Value</c> with another object.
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
