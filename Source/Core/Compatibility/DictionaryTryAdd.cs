#if NETSTANDARD2_0
namespace System.Collections.Generic;

// Polyfill for Dictionary<TKey, TValue>.TryAdd, which is in-box from
// netstandard2.1. On every other target framework this file is not compiled,
// so the in-box instance method is the one that is called.
internal static class DictionaryTryAddExtensions
{
	/// <summary>
	/// Adds the key and value if the key is not in the dictionary yet.
	/// </summary>
	/// <returns><see langword="true"/> if the pair was added; <see langword="false"/> if the key was already there, in which case the dictionary is unchanged.</returns>
	public static bool TryAdd<TKey, TValue>(
		this Dictionary<TKey, TValue> dictionary,
		TKey key,
		TValue value)
		where TKey : notnull
	{
		if (dictionary.ContainsKey(key))
		{
			return false;
		}

		dictionary.Add(key, value);
		return true;
	}
}
#endif
