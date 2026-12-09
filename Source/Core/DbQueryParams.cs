using System.Diagnostics;

namespace Open.Database.Extensions;

/// <summary>
/// The parameters of a call: one shared array of entries and how many of
/// them this value sees.
/// </summary>
// An entry is two slots. The first holds how the parameter is named: the name the
// caller wrote (a string), or that name found among the names the definition's text
// declares (a NameSet.Entry, held once per definition, so the spelling with or
// without the @ is stored as the same thing), the argument's text resolved when the
// query runs (a ParameterNames.DerivedExpression), or a marker for the members of an
// object. The second holds the value, boxed once, a stand-in for a null that
// remembers its type, or the object whose members are the parameters.
//
// Adding a parameter writes the next entry in place and returns a new value that
// sees one more, so a chain of AddParam allocates the array once. An entry is
// claimed with one compare-and-swap on its first slot, so a value that is kept and
// added to twice cannot lose either: the second writer finds the slot taken and
// copies the entries it sees into an array of its own. Nothing a value sees is ever
// written again, so branches never see each other's entries: a kept call that
// several threads add to gives each of them its own values.
//
// The array is sized from the definition's parameter count, so a call of that many
// parameters allocates exactly one array. A call that is nothing but one AddParams
// holds that object itself and no array.
//
// A call that keeps pairs, and no more entries than the definition's array of pairs has
// slots, can lend its keys. When a second such call is bound, the definition keeps its
// keys (DbQuery.ParamKeys, set once, never changed). A new call whose keys are those, one
// by one, keeps only its values, one slot each, and reads entry i's key from there:
// half the array. Slot i of such an array only ever holds a value for key i, so the
// compare-and-swap that claims an entry is the one above, on the value's slot (a value
// is never null, so null means free). A call that adds another key copies what it
// sees into an array of (name, value) pairs and goes on there, and the definition
// remembers that its calls differ (DbQuery.ParamKeysDiffer): from then on every new
// call keeps pairs from its first value, as before. Which array a call holds is the
// sign bit of its count.
readonly struct ParamList
{
	/// <summary>
	/// The first slot of an entry that holds the members of an object.
	/// </summary>
	static readonly object MembersMarker = new();

	/// <summary>The bit of <see cref="_count"/> set when the array holds values only.</summary>
	const int ValuesOnly = int.MinValue;

	/// <summary>The bit of <see cref="_count"/> set when an entry needs the real names of the command.</summary>
	const int NamesNeeded = 0x4000_0000;

	/// <summary>The bits of <see cref="_count"/> that count the entries.</summary>
	const int CountBits = 0x3FFF_FFFF;

	/// <summary>
	/// The entries: <see langword="null"/> for none, an array of
	/// (name, value) slot pairs, an array of values whose keys are the
	/// definition's <see cref="DbQuery.ParamKeys"/>, or the
	/// <see cref="MemberValues"/> of a call that is one <c>AddParams</c>.
	/// </summary>
	readonly object? _items;

	/// <summary>
	/// How many entries are seen, with <see cref="ValuesOnly"/> and
	/// <see cref="NamesNeeded"/>.
	/// </summary>
	readonly int _count;

	/// <summary>
	/// Initializes a new instance that sees the first entries.
	/// </summary>
	/// <param name="items">The entries.</param>
	/// <param name="count">How many entries are seen, with the layout and names bits.</param>
	ParamList(object? items, int count)
	{
		_items = items;
		_count = count;
	}

	/// <summary>Gets how many entries are seen.</summary>
	public int Count
		=> _count & CountBits;

	/// <summary>Gets whether the array holds values only, keyed by the definition's <see cref="DbQuery.ParamKeys"/>.</summary>
	public bool HoldsValuesOnly
		=> _count < 0;

	/// <summary>Determines whether another value keeps its entries in the same array.</summary>
	/// <param name="other">The other value.</param>
	/// <returns><see langword="true"/> if both write to one array; otherwise, <see langword="false"/>.</returns>
	public bool SharesEntriesWith(ParamList other)
		=> _items is not null && ReferenceEquals(_items, other._items);

	/// <summary>
	/// Adds a parameter whose name the caller wrote.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="definition">The query definition, which sizes the array.</param>
	/// <param name="name">The name of the parameter.</param>
	/// <param name="value">The value.</param>
	/// <returns>A value that sees one more entry.</returns>
	public ParamList AddNamed<T>(DbQuery definition, string name, T value)
		=> Append(definition, (object?)definition.TextNames?.Find(name) ?? name, Box(value));

	/// <summary>
	/// Adds a parameter whose name the caller wrote, with the type given on the call.
	/// </summary>
	/// <exception cref="ParamException">The value is longer than the size given with it.</exception>
	public ParamList AddTyped<T>(DbQuery definition, string name, T value, in ParamSpec spec)
	{
		object boxed = Box(value);

		// The call knows its value and its size together, so it fails on this line, not when the query runs.
		if (ParamTypeRules.TooLong(boxed, spec.Size, out int length, out bool binary))
			throw new ParamException(ParamTypeMessages.LongerThanCallSize(name, length, spec.Size, binary), name, spec.Size, length);

		return Append(definition, definition.PairFor((object?)definition.TextNames?.Find(name) ?? name, spec), boxed);
	}

	/// <summary>Determines whether the call gave a type for a name.</summary>
	/// <param name="definition">The query definition the call was made on.</param>
	/// <param name="name">The name.</param>
	public bool Types(DbQuery definition, string name)
	{
		for (int i = 0; i < Count; i++)
		{
			Get(definition, i, out object key, out _);
			if (key is TypedName typed && DbQueryBinding.SameName(typed.Text, name)) return true;
		}

		return false;
	}

	/// <summary>
	/// Adds a parameter whose name is derived from the argument's text.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="definition">The query definition, which sizes the array.</param>
	/// <param name="expression">The facts of the argument's text.</param>
	/// <param name="value">The value.</param>
	/// <returns>A value that sees one more entry.</returns>
	public ParamList AddDerived<T>(
		DbQuery definition,
		ParameterNames.DerivedExpression expression,
		T value)
		=> Append(definition, expression, Box(value));

	/// <summary>
	/// Adds the members of an object as parameters.
	/// </summary>
	/// <typeparam name="T">The type of the object.</typeparam>
	/// <param name="definition">The query definition, which sizes the array.</param>
	/// <param name="values">The object.</param>
	/// <returns>A value that sees one more entry.</returns>
	public ParamList AddMembers<T>(DbQuery definition, T values)
		where T : notnull
	{
		var holder = new MemberValues<T>(values);
		return Count == 0
			? new(holder, 1 | NamesNeeded)
			: Append(definition, MembersMarker, holder);
	}

	static object Box<T>(T value)
		=> value is null ? NullOf<T>.Instance : value;

	ParamList Append(DbQuery definition, object key, object value)
	{
		int count = Count;
		int next = count + 1
			| (_count & NamesNeeded)
			| (key is string or NameSet.Entry or TypedName ? 0 : NamesNeeded);

		object?[] items;
		object?[] values;
		object[]? keys;
		int slot = count * 2;
		switch (_items)
		{
			case null:
				keys = KeysStartingWith(definition, key, null);
				if (keys is not null)
				{
					values = new object?[keys.Length];
					values[0] = value;
					return new(values, next | ValuesOnly);
				}

				items = new object?[2 * definition.ParamCapacity];
				break;

			case MemberValues single:
				keys = KeysStartingWith(definition, MembersMarker, key);
				if (keys is not null)
				{
					values = new object?[keys.Length];
					values[0] = single;
					values[1] = value;
					return new(values, next | ValuesOnly);
				}

				// A call that holds only an AddParams object gets its array here.
				items = new object?[2 * Math.Max(definition.ParamCapacity, 2)];
				items[0] = MembersMarker;
				items[1] = single;
				break;

			case object?[] own when HoldsValuesOnly:
				keys = definition.ParamKeys;
				Debug.Assert(keys is not null && keys.Length == own.Length);
				if (count < keys!.Length && SameKey(keys[count], key))
				{
					// The slot only ever holds a value for this key, so the value itself claims it.
					if (Interlocked.CompareExchange(ref own[count], value, null) is null)
						return new(own, next | ValuesOnly);

					// Taken by another call that is kept and added to: this one carries on in an array of its own.
					values = new object?[own.Length];
					Array.Copy(own, values, count);
					values[count] = value;
					return new(values, next | ValuesOnly);
				}

				// Another key: this call carries on with its keys next to its values, and so do new calls from now on.
				definition.NoteParamKeysDiffer();
				items = new object?[PairsLength(definition, slot)];
				for (int i = 0; i < count; i++)
				{
					items[i * 2] = keys[i];
					items[i * 2 + 1] = own[i];
				}

				break;

			default:
				var shared = (object?[])_items;
				if (slot < shared.Length
					&& Interlocked.CompareExchange(ref shared[slot], key, null) is null)
				{
					// The entry is claimed: nothing else will write it.
					shared[slot + 1] = value;
					return new(shared, next);
				}

				// Full, or the slot is taken by another call that is kept and added to:
				// this one carries on in an array of its own.
				items = new object?[slot < shared.Length ? shared.Length : Math.Max(8, shared.Length * 2)];
				Array.Copy(shared, items, slot);
				break;
		}

		items[slot] = key;
		items[slot + 1] = value;
		return new(items, next);
	}

	/// <summary>
	/// Gets the definition's keys when a new call can keep values only: keys are
	/// remembered, no call has been copied away from them, and they start with the call's.
	/// </summary>
	/// <param name="definition">The query definition.</param>
	/// <param name="first">The key of the call's first entry.</param>
	/// <param name="second">The key of its second entry, or <see langword="null"/> when it has one.</param>
	/// <returns>The keys; <see langword="null"/> when the call keeps its keys next to its values.</returns>
	// A call that starts with other keys copies nothing, so it leaves ParamKeysDiffer as it is:
	// a call that is only built, never run, does not end the saving for the calls after it.
	static object[]? KeysStartingWith(DbQuery definition, object first, object? second)
	{
		object[]? keys = definition.ParamKeys;
		return keys is not null
			&& !definition.ParamKeysDiffer
			&& SameKey(keys[0], first)
			&& (second is null || keys.Length > 1 && SameKey(keys[1], second))
			? keys
			: null;
	}

	/// <summary>
	/// Gets the length of the array a call moves to when it stops keeping values only.
	/// </summary>
	/// <param name="definition">The query definition.</param>
	/// <param name="slot">The first slot of the entry being added.</param>
	/// <returns>The length, as a call that kept its keys from the start would have grown to.</returns>
	static int PairsLength(DbQuery definition, int slot)
	{
		int length = 2 * definition.ParamCapacity;
		return slot < length ? length : Math.Max(8, slot * 2);
	}

	/// <summary>
	/// Determines whether a key added to a call is the remembered key, so the
	/// call is bound, compared and hashed the same with either.
	/// </summary>
	/// <param name="kept">The remembered key.</param>
	/// <param name="key">The key added.</param>
	/// <returns><see langword="true"/> if either can stand for the other; otherwise, <see langword="false"/>.</returns>
	// A NameSet.Entry is one object per name of the set, and the marker is one object.
	// A DerivedExpression is one object per string instance of the argument's text: an
	// equal text in another string instance does not match, and the call only keeps its
	// keys next to its values. A written name is compared as KeyEquals does, and a typed
	// name as DbQuery.PairFor finds one, past its last remembered pair too.
	static bool SameKey(object kept, object key)
		=> ReferenceEquals(kept, key)
		|| (kept, key) switch
		{
			(string x, string y) => string.Equals(x, y, StringComparison.Ordinal),
			(TypedName x, TypedName y) => x.Is(y.Name, y.Spec),
			_ => false,
		};

	/// <summary>
	/// Gets the entry at an index.
	/// </summary>
	/// <param name="definition">The query definition the call was made on.</param>
	/// <param name="index">The index, below <see cref="Count"/>.</param>
	/// <param name="key">What names the entry.</param>
	/// <param name="value">What the entry holds.</param>
	void Get(DbQuery? definition, int index, out object key, out object value)
	{
		if (_items is object?[] items)
		{
			if (HoldsValuesOnly)
			{
				Debug.Assert(definition?.ParamKeys is { } k && k.Length == items.Length);
				key = definition!.ParamKeys![index];
				value = items[index]!;
				return;
			}

			key = items[index * 2]!;
			value = items[index * 2 + 1]!;
			return;
		}

		Debug.Assert(index == 0 && _items is MemberValues);
		key = MembersMarker;
		value = _items!;
	}

	/// <summary>
	/// Determines whether any entry needs the real names of the command (a
	/// derived name or members).
	/// </summary>
	// Worked out as each entry is added, so it needs neither the keys nor the definition.
	public bool NeedsNames
		=> (_count & NamesNeeded) != 0;

	/// <summary>
	/// Determines whether an entry claims a name with a name of its own.
	/// </summary>
	/// <param name="name">The real name.</param>
	/// <param name="names">The remembered names, or <see langword="null"/> when they are not known.</param>
	/// <param name="definition">The query definition.</param>
	/// <returns><see langword="true"/> if an entry claims the name; otherwise, <see langword="false"/>.</returns>
	// A name of its own is one written or derived, not a member of an AddParams
	// object: such a parameter wins over a member that resolves to the same
	// name, whichever was added first, as on a command.
	public bool Claims(string name, NameSet? names, DbQuery definition)
	{
		for (int i = 0; i < Count; i++)
		{
			Get(definition, i, out object key, out _);
			switch (key)
			{
				case string written
					when DbQueryBinding.SameName(written, name):
					return true;

				case NameSet.Entry entry
					when DbQueryBinding.SameName(entry.Real, name):
					return true;

				case TypedName typed
					when DbQueryBinding.SameName(typed.Text, name):
					return true;

				case ParameterNames.DerivedExpression derived
					when DbQueryBinding.SameName(
						DbQueryBinding.ResolveDerived(
							derived, names, definition, out _),
						name):
					return true;
			}
		}

		return false;
	}

	/// <summary>
	/// Adds the parameters to the command, in the order they were added.
	/// </summary>
	/// <param name="command">The command to add the parameters to.</param>
	/// <param name="definition">The query definition.</param>
	/// <param name="names">The remembered names, or <see langword="null"/> when they are not known.</param>
	/// <param name="state">What this bind keeps: new for each bind.</param>
	public void BindAll(DbCommand command, DbQuery definition, NameSet? names, ref BindState state)
	{
		definition.NoteParams(Count);

		// A text definition resolves against its own names; a procedure has none of its own.
		Debug.Assert(names is null || definition.TextNames is null || ReferenceEquals(names, definition.TextNames));

		// The procedure's declared types go only to a call that needed its names: one that wrote every name is sent as written.
		state.UseProcedure = !state.IgnoreProcedure && names is { HasDeclared: true } && NeedsNames;

		// The names the entries are looked up in.
		NameSet? index = names ?? definition.TextNames;
		for (int i = 0; i < Count; i++)
		{
			Get(definition, i, out object key, out object value);
			switch (key)
			{
				case NameSet.Entry entry:
					DbQueryBinding.AddValue(command, entry.Real, entry, value, definition, names, index, ref state);
					break;

				case string written:
					DbQueryBinding.AddValue(command, written, null, value, definition, names, index, ref state);
					break;

				case TypedName typed:
					DbQueryBinding.AddValue(command, typed.Text, typed.Name as NameSet.Entry, value, definition, names, index, ref state, typed);
					break;

				case ParameterNames.DerivedExpression derived:
					string real = DbQueryBinding.ResolveDerived(derived, names, definition, out NameSet.Entry? found);
					DbQueryBinding.AddValue(command, real, found, value, definition, names, index, ref state);
					break;

				default:
					((MemberValues)value).Bind(command, definition, names, index, this, ref state);
					break;
			}
		}

		// Taken from the second bind, not the first: a definition made for one call allocates nothing more.
		// No more keys than the array of pairs has slots, so a call that keeps values only never
		// allocates more than one that keeps pairs (NoteParams above has already raised the capacity).
		if (!HoldsValuesOnly
			&& _items is object?[] pairs
			&& Count > 0
			&& Count <= 2 * definition.ParamCapacity
			&& definition.ParamKeys is null)
		{
			if (!definition.BoundOnce)
			{
				definition.NoteBoundOnce();
				return;
			}

			var keys = new object[Count];
			for (int i = 0; i < keys.Length; i++)
				keys[i] = pairs[i * 2]!;

			definition.NoteParamKeys(keys);
		}
	}

	/// <summary>
	/// Determines whether two values hold the same entries.
	/// </summary>
	/// <param name="definition">The query definition this call was made on, or <see langword="null"/> for none.</param>
	/// <param name="other">The other value.</param>
	/// <param name="otherDefinition">The query definition the other call was made on, or <see langword="null"/> for none.</param>
	/// <returns><see langword="true"/> if the entries are equal; otherwise, <see langword="false"/>.</returns>
	// Each call reads its keys from its own definition, so calls of two equal definitions compare as before.
	public bool SameEntries(DbQuery? definition, ParamList other, DbQuery? otherDefinition)
	{
		if (Count != other.Count) return false;
		for (int i = 0; i < Count; i++)
		{
			Get(definition, i, out object k1, out object v1);
			other.Get(otherDefinition, i, out object k2, out object v2);
			if (!KeyEquals(k1, k2) || !ValueEquals(v1, v2)) return false;
		}

		return true;
	}

	/// <summary>
	/// Gets a hash code of the entries.
	/// </summary>
	/// <param name="definition">The query definition the call was made on, or <see langword="null"/> for none.</param>
	/// <returns>The hash code.</returns>
	public int EntriesHash(DbQuery? definition)
	{
		unchecked
		{
			int h = Count;
			for (int i = 0; i < Count; i++)
			{
				Get(definition, i, out object key, out object value);
				h = h * 31 + key switch
				{
					string s => s.GetHashCode(),
					TypedName t => t.Spec.GetHashCode() ^ t.Text.GetHashCode(),
					ParameterNames.DerivedExpression d => d.Expression.GetHashCode(),
					_ => 0,
				};
				h = h * 31 + (value is MemberValues m ? m.ValueHash() : value.GetHashCode());
			}

			return h;
		}
	}

	// Calls are equal when they send the same parameters under the same spelling:
	// two spellings of one name are two calls, though binding reads them as one name.
	static bool KeyEquals(object a, object b)
		=> (a, b) switch
		{
			(string x, string y) => string.Equals(x, y, StringComparison.Ordinal),
			(NameSet.Entry x, NameSet.Entry y) => string.Equals(x.Real, y.Real, StringComparison.Ordinal),
			(ParameterNames.DerivedExpression x, ParameterNames.DerivedExpression y)
				=> string.Equals(x.Expression, y.Expression, StringComparison.Ordinal),
			(TypedName x, TypedName y)
				=> x.Spec.Equals(y.Spec) && string.Equals(x.Text, y.Text, StringComparison.Ordinal),
			_ => ReferenceEquals(a, b),
		};

	static bool ValueEquals(object a, object b)
		=> a is MemberValues m ? m.ValueEquals(b) : a.Equals(b);
}

/// <summary>
/// Stands in for a <see langword="null"/> value and remembers its type.
/// </summary>
/// <param name="type">The type of the argument.</param>
// Lets a database null be sent with the type of its argument.
sealed class NullValue(Type type)
{
	/// <summary>Gets the type of the argument.</summary>
	public Type ClrType { get; } = type;
}

/// <summary>
/// The one <see cref="NullValue"/> of a type.
/// </summary>
/// <typeparam name="T">The type of the argument.</typeparam>
static class NullOf<T>
{
	internal static readonly NullValue Instance = new(typeof(T));
}

/// <summary>
/// The object whose public members are parameters.
/// </summary>
abstract class MemberValues
{
	/// <summary>
	/// Adds the members as parameters.
	/// </summary>
	/// <param name="command">The command to add the parameters to.</param>
	/// <param name="definition">The query definition.</param>
	/// <param name="names">The remembered names, or <see langword="null"/> when they are not known.</param>
	/// <param name="index">The names the command is looked up in, or <see langword="null"/>.</param>
	/// <param name="whole">The entries of the whole call.</param>
	/// <param name="state">What this bind keeps as it goes.</param>
	public abstract void Bind(
		DbCommand command,
		DbQuery definition,
		NameSet? names,
		NameSet? index,
		ParamList whole,
		ref BindState state);

	public abstract bool ValueEquals(object other);

	public abstract int ValueHash();
}

/// <summary>
/// The object whose public members are parameters, typed.
/// </summary>
/// <typeparam name="T">The type of the object.</typeparam>
/// <param name="value">The object.</param>
sealed class MemberValues<T>(T value) : MemberValues
{
	internal T Value => value;

	public override void Bind(
		DbCommand command,
		DbQuery definition,
		NameSet? names,
		NameSet? index,
		ParamList whole,
		ref BindState state)
		=> DbQueryBinding.BindMembers(command, value, definition, names, index, whole, ref state);

	public override bool ValueEquals(object other)
		=> other is MemberValues<T> o
		&& EqualityComparer<T>.Default.Equals(value, o.Value);

	public override int ValueHash()
		=> EqualityComparer<T>.Default.GetHashCode(value!);
}
