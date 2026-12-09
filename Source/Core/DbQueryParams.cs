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
readonly struct ParamList
{
	/// <summary>
	/// The first slot of an entry that holds the members of an object.
	/// </summary>
	static readonly object MembersMarker = new();

	/// <summary>
	/// The entries: <see langword="null"/> for none, an array of
	/// (name, value) slot pairs, or the <see cref="MemberValues"/> of a call
	/// that is one <c>AddParams</c>.
	/// </summary>
	readonly object? _items;

	/// <summary>
	/// Initializes a new instance that sees the first <paramref name="count"/> entries.
	/// </summary>
	/// <param name="items">The entries.</param>
	/// <param name="count">How many entries are seen.</param>
	ParamList(object? items, int count)
	{
		_items = items;
		Count = count;
	}

	/// <summary>Gets how many entries are seen.</summary>
	public int Count { get; }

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
	public bool Types(string name)
	{
		for (int i = 0; i < Count; i++)
		{
			Get(i, out object key, out _);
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
			? new(holder, 1)
			: Append(definition, MembersMarker, holder);
	}

	// Compiled for a value type, only that type's branch is left and the casts through object are removed, so a value
	// with a shared box costs no allocation. (32-bit .NET Framework still allocates once for a nullable.)
	static object Box<T>(T value)
	{
		if (value is null) return NullOf<T>.Instance;
		if (typeof(T) == typeof(bool)) return SharedBoxes.Of((bool)(object)value);
		if (typeof(T) == typeof(bool?)) return SharedBoxes.Of(((bool?)(object)value).GetValueOrDefault());
		if (typeof(T) == typeof(int)) return SharedBoxes.Of((int)(object)value) ?? value;
		if (typeof(T) == typeof(int?)) return SharedBoxes.Of(((int?)(object)value).GetValueOrDefault()) ?? value;
		return value;
	}

	ParamList Append(DbQuery definition, object key, object value)
	{
		object?[] items;
		int slot = Count * 2;
		switch (_items)
		{
			case null:
				items = new object?[2 * definition.ParamCapacity];
				break;

			case MemberValues single:
				// A call that holds only an AddParams object gets its array here.
				items = new object?[2 * Math.Max(definition.ParamCapacity, 2)];
				items[0] = MembersMarker;
				items[1] = single;
				break;

			default:
				var shared = (object?[])_items;
				if (slot < shared.Length
					&& Interlocked.CompareExchange(ref shared[slot], key, null) is null)
				{
					// The entry is claimed: nothing else will write it.
					shared[slot + 1] = value;
					return new(shared, Count + 1);
				}

				// Full, or the slot is taken by another call that is kept and added to:
				// this one carries on in an array of its own.
				items = new object?[slot < shared.Length ? shared.Length : Math.Max(8, shared.Length * 2)];
				Array.Copy(shared, items, slot);
				break;
		}

		items[slot] = key;
		items[slot + 1] = value;
		return new(items, Count + 1);
	}

	/// <summary>
	/// Gets the entry at an index.
	/// </summary>
	/// <param name="index">The index, below <see cref="Count"/>.</param>
	/// <param name="key">What names the entry.</param>
	/// <param name="value">What the entry holds.</param>
	void Get(int index, out object key, out object value)
	{
		if (_items is object?[] items)
		{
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
	public bool NeedsNames
	{
		get
		{
			for (int i = 0; i < Count; i++)
			{
				Get(i, out object key, out _);
				if (key is not (string or NameSet.Entry or TypedName)) return true;
			}

			return false;
		}
	}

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
			Get(i, out object key, out _);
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
			Get(i, out object key, out object value);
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
	}

	/// <summary>
	/// Determines whether two values hold the same entries.
	/// </summary>
	/// <param name="other">The other value.</param>
	/// <returns><see langword="true"/> if the entries are equal; otherwise, <see langword="false"/>.</returns>
	public bool SameEntries(ParamList other)
	{
		if (Count != other.Count) return false;
		for (int i = 0; i < Count; i++)
		{
			Get(i, out object k1, out object v1);
			other.Get(i, out object k2, out object v2);
			if (!KeyEquals(k1, k2) || !ValueEquals(v1, v2)) return false;
		}

		return true;
	}

	/// <summary>
	/// Gets a hash code of the entries.
	/// </summary>
	/// <returns>The hash code.</returns>
	public int EntriesHash()
	{
		unchecked
		{
			int h = Count;
			for (int i = 0; i < Count; i++)
			{
				Get(i, out object key, out object value);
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
