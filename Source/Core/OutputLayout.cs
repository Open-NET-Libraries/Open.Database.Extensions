using System.Diagnostics;
using System.Globalization;

namespace Open.Database.Extensions;

// The layout is what a model type says about its output parameters, judged once per type: nothing in it depends on a call or a database.
// A call makes its own OutputRun around it; nothing that changes is shared between calls.
/// <summary>
/// One value a call reads back: a member of an output model, or the one value of the named form.
/// </summary>
sealed class OutputMember
{
	/// <summary>Initializes a member that is sent as an output parameter.</summary>
	/// <param name="name">The member's name, its <c>[Column]</c> name, or the name the caller gave.</param>
	/// <param name="exact"><see langword="true"/> when <paramref name="name"/> names the parameter exactly (<c>[Column]</c>); <see langword="false"/> matches it through the tiers (the named form, and a member without <c>[Column]</c>).</param>
	/// <param name="label">What the model's map reads the value as: the member's <c>[Column]</c> name, else its name.</param>
	/// <param name="wire">How the parameter is sent.</param>
	/// <param name="display">The member for the messages: <c>Model.Member</c>, or <c>The output parameter 'name'</c>.</param>
	/// <param name="named"><see langword="true"/> for the one value of a named
	/// form, which the caller named.</param>
	/// <param name="form">The members the call comes from, for the fixes the
	/// messages give.</param>
	/// <param name="candidates">The names a non-exact named output is matched by,
	/// most specific first; the default value means <paramref name="name"/>.</param>
	public OutputMember(
		string name,
		bool exact,
		string label,
		OutputWire wire,
		string display,
		bool named = false,
		OutputForm form = OutputForm.Execute,
		ImmutableArray<string> candidates = default)
	{
		Name = name;
		Candidates = candidates;
		Exact = exact;
		Label = label;
		Wire = wire;
		Display = display;
		Named = named;
		Form = form;
	}

	/// <summary>Initializes the member that reads the return code.</summary>
	/// <param name="label">The member's name.</param>
	/// <param name="display">The member for the messages: <c>Model.Member</c>.</param>
	/// <param name="named"><see langword="true"/> for <c>CaptureReturn</c>,
	/// which asks for the return code itself rather than through a member's
	/// name.</param>
	public OutputMember(string label, string display, bool named = false)
	{
		Name = label;
		Label = label;
		Display = display;
		IsReturnValue = true;
		Named = named;
		Form = named ? OutputForm.Capture : OutputForm.Execute;
	}

	/// <summary>Copies a member under another name for the messages.</summary>
	/// <param name="member">The member.</param>
	/// <param name="display">The name for the messages.</param>
	/// <param name="form">The members the call comes from.</param>
	/// <param name="receivedName">The name a model capture was given, which it
	/// does not use, for the message of a member that matches nothing.</param>
	public OutputMember(
		OutputMember member,
		string display,
		OutputForm form,
		string? receivedName = null)
	{
		ReceivedName = receivedName;
		Name = member.Name;
		Exact = member.Exact;
		Label = member.Label;
		IsReturnValue = member.IsReturnValue;
		Wire = member.Wire;
		Named = member.Named;
		Candidates = member.Candidates;
		Display = display;
		Form = form;
	}

	/// <summary>Whether the caller named this value itself: the one value of a
	/// named form, or the return code of <c>CaptureReturn</c>.</summary>
	public readonly bool Named;

	/// <summary>The members the call comes from: <c>ExecuteOutputAsync</c>, or
	/// a capture.</summary>
	public readonly OutputForm Form;

	/// <summary>The member's name, its <c>[Column]</c> name, or the name the caller gave.</summary>
	public readonly string Name;

	/// <summary>The member for the messages: <c>Model.Member</c>, or <c>The output parameter 'name'</c> in the named form.</summary>
	public readonly string Display;

	/// <summary>The name a model capture received (typed or from its variable),
	/// or <see langword="null"/>: a model maps by its members and ignores
	/// it.</summary>
	public readonly string? ReceivedName;

	/// <summary>The names a non-exact named output is matched by through the
	/// tiers, most specific first; the default value means <see cref="Name"/>.</summary>
	public readonly ImmutableArray<string> Candidates;

	/// <summary>Whether <see cref="Name"/> names the parameter exactly (<c>[Column]</c>), with or without its <c>@</c> and in any case; otherwise the name is matched in the four tiers like the name of <c>AddParam</c>.</summary>
	public readonly bool Exact;

	/// <summary>What the model's map reads the value as.</summary>
	public readonly string Label;

	/// <summary>Whether the member reads the return code.</summary>
	public readonly bool IsReturnValue;

	/// <summary>How the parameter is sent; <see langword="null"/> for the return code, which is the provider's own.</summary>
	public readonly OutputWire? Wire;

	/// <summary>
	/// Gets whether two members read the same output the same way.
	/// </summary>
	/// <param name="a">A member.</param>
	/// <param name="b">A member.</param>
	/// <returns><see langword="true"/> when every part that shapes the read is equal.</returns>
	public static bool Same(OutputMember a, OutputMember b)
		=> ReferenceEquals(a, b)
		|| a.Form == b.Form
			&& a.Named == b.Named
			&& a.Exact == b.Exact
			&& a.IsReturnValue == b.IsReturnValue
			&& string.Equals(a.Name, b.Name, StringComparison.Ordinal)
			&& string.Equals(a.Label, b.Label, StringComparison.Ordinal)
			&& string.Equals(a.Display, b.Display, StringComparison.Ordinal)
			&& a.Candidates.IsDefault == b.Candidates.IsDefault
			&& (a.Candidates.IsDefault
				|| a.Candidates.SequenceEqual(b.Candidates, StringComparer.Ordinal))
			&& OutputWire.Same(a.Wire, b.Wire);
}

/// <summary>
/// The members a call that reads output parameters comes from, so a message
/// names the member the caller wrote.
/// </summary>
enum OutputForm : byte
{
	/// <summary><c>ExecuteOutputAsync</c> and
	/// <c>ExecuteOutputDecimalAsync</c>.</summary>
	Execute,

	/// <summary><c>CaptureOutput</c>, <c>CaptureOutputDecimal</c> and
	/// <c>CaptureReturn</c>.</summary>
	Capture,

	/// <summary><c>Output&lt;T&gt;</c> and <c>OutputDecimal</c>, which declare
	/// the outputs of a definition.</summary>
	Definition,
}

/// <summary>
/// Why a type cannot be sent as an output parameter.
/// </summary>
enum OutputWireError
{
	/// <summary>It can.</summary>
	None,

	/// <summary>The type has no database type.</summary>
	NoDbType,

	/// <summary>A decimal without a declared type name.</summary>
	DecimalUndeclared,

	/// <summary>A decimal whose declared type name is not <c>decimal(p,s)</c> or <c>numeric(p,s)</c>.</summary>
	DecimalBadTypeName,
}

/// <summary>
/// How an output parameter is sent: its database type, and the size, precision and scale it needs.
/// </summary>
/// <param name="type">The database type.</param>
/// <param name="size">The size, or 0 for none.</param>
/// <param name="precision">The precision of a <see cref="decimal"/>, else 0.</param>
/// <param name="scale">The scale of a <see cref="decimal"/>, else 0.</param>
sealed class OutputWire(DbType type, int size, byte precision, byte scale)
{
	/// <summary>The fix for a type that has no database type, for the messages.</summary>
	public const string SupportedTypes = "such as int, long, string, DateTime, Guid or byte[]";

	/// <summary>The database type.</summary>
	public readonly DbType Type = type;

	/// <summary>The size, or 0 for none.</summary>
	public readonly int Size = size;

	/// <summary>The precision of a <see cref="decimal"/>, else 0.</summary>
	public readonly byte Precision = precision;

	/// <summary>The scale of a <see cref="decimal"/>, else 0.</summary>
	public readonly byte Scale = scale;

	/// <summary>Whether precision and scale are set.</summary>
	public bool HasPrecision => Precision != 0;

	/// <summary>
	/// Gets whether two wires send the parameter the same way.
	/// </summary>
	/// <param name="a">A wire, or <see langword="null"/>.</param>
	/// <param name="b">A wire, or <see langword="null"/>.</param>
	/// <returns><see langword="true"/> when both are <see langword="null"/>, or their type, size, precision and scale are equal.</returns>
	public static bool Same(OutputWire? a, OutputWire? b)
		=> ReferenceEquals(a, b)
		|| a is not null
			&& b is not null
			&& a.Type == b.Type
			&& a.Size == b.Size
			&& a.Precision == b.Precision
			&& a.Scale == b.Scale;

	/// <summary>
	/// Sets the size, precision and scale on a parameter (not its type).
	/// </summary>
	/// <param name="parameter">The parameter.</param>
	public void Apply(IDbDataParameter parameter)
	{
		if (Size != 0) parameter.Size = Size;
		if (!HasPrecision) return;

		// DbParameter implements IDbDataParameter.Precision and Scale apart from its virtual ones, so through the interface a
		// provider that only overrides the virtual ones (not re-implementing the interface) would never see them.
		if (parameter is DbParameter db)
		{
			db.Precision = Precision;
			db.Scale = Scale;
			return;
		}

		parameter.Precision = Precision;
		parameter.Scale = Scale;
	}

	// DateTime goes as DateTime2 here only: DbType.DateTime (what ClrDbTypes gives an input) cuts a datetime2 to three decimals and fails
	// before 1753. Strings and binary take size -1: a size left unset throws at execute, and a size inferred from a value cuts silently.
	/// <summary>
	/// Works out how a value of a CLR type is sent as an output parameter.
	/// </summary>
	/// <param name="type">The member's type.</param>
	/// <param name="typeName">The member's <c>[Column(TypeName)]</c>, or <see langword="null"/>.</param>
	/// <param name="error">Why it cannot be sent, or <see cref="OutputWireError.None"/>.</param>
	/// <returns>How it is sent, or <see langword="null"/> with <paramref name="error"/> set.</returns>
	public static OutputWire? Of(Type type, string? typeName, out OutputWireError error)
	{
		error = OutputWireError.None;
		Type underlying = Nullable.GetUnderlyingType(type) ?? type;
		if (underlying == typeof(DateTime)) return DateTime2;
#if NET10_0_OR_GREATER
		// Not in ClrDbTypes (an input's type): read back by RowMap's own conversion, as a row's DateOnly and TimeOnly are.
		if (underlying == typeof(DateOnly)) return new(DbType.Date, 0, 0, 0);
		if (underlying == typeof(TimeOnly)) return new(DbType.Time, 0, 0, 0);
#endif

		if (ClrDbTypes.From(type) is not { } dbType)
		{
			error = OutputWireError.NoDbType;
			return null;
		}

		switch (dbType)
		{
			case DbType.String or DbType.Binary:
				return new(dbType, -1, 0, 0);
			case DbType.StringFixedLength:
				return new(dbType, 1, 0, 0);
			case DbType.Decimal:
				if (DecimalOf(typeName) is { } wire) return wire;
				error = typeName is null ? OutputWireError.DecimalUndeclared : OutputWireError.DecimalBadTypeName;
				return null;
			default:
				return new(dbType, 0, 0, 0);
		}
	}

	/// <summary>
	/// Whether a precision and scale are a decimal's: a precision from 1 to 38 and a scale from 0 to the precision.
	/// One rule for <c>[Column(TypeName = "decimal(p,s)")]</c> and the named form's precision and scale.
	/// </summary>
	/// <param name="precision">The precision.</param>
	/// <param name="scale">The scale.</param>
	/// <returns><see langword="true"/> when they are valid.</returns>
	public static bool IsDecimalShape(byte precision, byte scale)
		=> precision is >= 1 and <= 38 && scale <= precision;

	static readonly OutputWire DateTime2 = new(DbType.DateTime2, 0, 0, 0);

	/// <summary>
	/// Reads <c>decimal(p,s)</c> or <c>numeric(p,s)</c>, in any case and with spaces around the parts.
	/// </summary>
	/// <param name="typeName">The declared type name.</param>
	/// <returns>The wire of the decimal, or <see langword="null"/> when the name is not one.</returns>
	static OutputWire? DecimalOf(string? typeName)
	{
		if (typeName is null) return null;

		string text = typeName.Trim();
		int open = text.IndexOf('(');
		if (open < 0 || text[^1] != ')') return null;

		string kind = text[..open].Trim();
		if (!kind.Equals("decimal", StringComparison.OrdinalIgnoreCase) && !kind.Equals("numeric", StringComparison.OrdinalIgnoreCase)) return null;

		string[] parts = text[(open + 1)..^1].Split(',');
		return parts.Length == 2
			&& byte.TryParse(parts[0].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out byte precision)
			&& byte.TryParse(parts[1].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out byte scale)
			&& IsDecimalShape(precision, scale)
				? new(DbType.Decimal, 0, precision, scale)
				: null;
	}
}

/// <summary>
/// What a call reads back, in order, and where each value goes in the row its model is built from.
/// </summary>
sealed class OutputLayout
{
	/// <summary>The name of the member that reads the return code.</summary>
	public const string ReturnValue = "ReturnValue";

	/// <summary>Initializes a layout.</summary>
	/// <param name="model">The model's type name, for the messages.</param>
	/// <param name="members">The members.</param>
	/// <param name="cells">The cell of each member in the row.</param>
	/// <param name="labels">The label of each cell of the row; <see langword="null"/> for a cell no member fills.</param>
	public OutputLayout(string model, ImmutableArray<OutputMember> members, int[] cells, ImmutableArray<string> labels)
	{
		Model = model;
		Members = members;
		Cells = cells;
		Labels = labels;
		foreach (OutputMember member in members)
		{
			HasReturnValue |= member.IsReturnValue;
			HasOutputParameter |= !member.IsReturnValue;
		}
	}

	/// <summary>Initializes the layout of the named form: one value.</summary>
	/// <param name="member">The value.</param>
	public OutputLayout(OutputMember member)
		: this(member.Name, [member], [0], [member.Label])
	{
	}

	/// <summary>The model's type name, or the parameter's name in the named form, for the messages.</summary>
	public readonly string Model;

	/// <summary>The members.</summary>
	public readonly ImmutableArray<OutputMember> Members;

	/// <summary>The cell of each member in the row.</summary>
	public readonly int[] Cells;

	/// <summary>The label of each cell of the row, as the model's map matches it; <see langword="null"/> for a cell no member fills.</summary>
	public readonly ImmutableArray<string> Labels;

	/// <summary>Whether a member reads the return code.</summary>
	public readonly bool HasReturnValue;

	/// <summary>Whether a member reads a parameter (not only the return code).</summary>
	public readonly bool HasOutputParameter;

	/// <summary>
	/// Gets whether two layouts read the same outputs the same way.
	/// </summary>
	/// <remarks>
	/// By value: a model's layout is built once, but a named output builds
	/// its layout per declaration.
	/// </remarks>
	/// <param name="a">A layout, or <see langword="null"/>.</param>
	/// <param name="b">A layout, or <see langword="null"/>.</param>
	/// <returns><see langword="true"/> when both are <see langword="null"/>, or both read the same members.</returns>
	public static bool Same(OutputLayout? a, OutputLayout? b)
	{
		if (ReferenceEquals(a, b)) return true;
		if (a is null
			|| b is null
			|| a.Members.Length != b.Members.Length
			|| !string.Equals(a.Model, b.Model, StringComparison.Ordinal))
		{
			return false;
		}

		for (int i = 0; i < a.Members.Length; i++)
		{
			if (!OutputMember.Same(a.Members[i], b.Members[i])) return false;
		}

		return true;
	}

	/// <summary>
	/// Gets a hash code that agrees with <see cref="Same"/>.
	/// </summary>
	/// <param name="layout">The layout, or <see langword="null"/>.</param>
	/// <returns>The hash code; 0 for <see langword="null"/>.</returns>
	public static int Hash(OutputLayout? layout)
		=> layout is null
			? 0
			: unchecked(
				StringComparer.Ordinal.GetHashCode(layout.Model) * 31
				+ layout.Members.Length);
}

/// <summary>
/// The output layout of a model type, built once.
/// </summary>
/// <remarks>
/// Its members are the members the type's default map (<c>Map&lt;T&gt;()</c>) reads, so the model is built by the same rules.
/// </remarks>
/// <typeparam name="TOut">The model type.</typeparam>
static class OutputLayout<TOut>
{
	// Never throws: a type that cannot be read holds its error, so the static initializer cannot fail with it.
	static readonly OutputLayout? Layout = Build(out Error);

	// Null for the two refusals whose text names the call (a single value, no
	// members): Get words them for the form.
	static readonly string? Error;

	/// <summary>
	/// Gets the layout.
	/// </summary>
	/// <param name="form">The members the call comes from, for the message of a
	/// refusal.</param>
	/// <returns>The layout.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="TOut"/> cannot be mapped, or cannot be read from output parameters.</exception>
	/// <exception cref="ArgumentException">A <see cref="NullValueAttribute"/> of <typeparamref name="TOut"/> cannot be honoured.</exception>
	public static OutputLayout Get(OutputForm form = OutputForm.Execute)
	{
		// A single value is told to use the named form, not why it cannot be mapped as a row.
		if (!IsScalar) RowMap<TOut>.ThrowIfUnmappable();
		return Layout
			?? throw new InvalidOperationException(Error ?? Refusal(form));
	}

	static readonly bool IsScalar = Shape.IsScalar(typeof(TOut));

	static string Refusal(OutputForm form)
	{
		string model = Shape.TypeName(typeof(TOut));
		string call = OutputArguments.ModelCall(form, model);
		if (IsScalar)
		{
			string named = OutputArguments.NamedCall(form, model, "name");
			return $"{call} reads a model of output parameters, "
				+ $"but {model} is a single value with no members to match to "
				+ "parameters. "
				+ $"Call {named} with the parameter's name, "
				+ "or read into a model with one member per parameter.";
		}

		return $"{model} has no member to read an output parameter into, "
			+ $"so {call} has nothing to match. "
			+ "Give it a public settable property or a constructor parameter "
			+ "for each output parameter (members with [NotMapped] do not "
			+ "count).";
	}

	static OutputLayout? Build(out string? error)
	{
		error = null;
		Type type = typeof(TOut);
		string model = Shape.TypeName(type);
		if (Shape.IsScalar(type)) return null;

		ImmutableArray<Slot> slots = RowMap<TOut>.MappedSlots;
		var members = ImmutableArray.CreateBuilder<OutputMember>(slots.Length);
		var orders = new List<int>(slots.Length);
		OutputMember? returnValue = null;
		foreach (Slot slot in slots)
		{
			if (slot.NotMapped) continue;

			OutputMember? member = Member(slot, model, ref error);
			if (member is null) return null;

			if (member.IsReturnValue)
			{
				if (returnValue is not null)
				{
					error = $"{returnValue.Display} and {member.Display} both read the return code: a member named {OutputLayout.ReturnValue} (in any case) reads it, and a call has only one. "
						+ "Remove one, or give it [Column(\"name\")] to read an output parameter instead.";
					return null;
				}

				returnValue = member;
			}

			members.Add(member);
			orders.Add(slot.Order);
		}

		if (members.Count == 0) return null;

		// A member that declares its ordinal ([Column(Order = n)]) gets that cell, the others the first free ones in order; a gap gets no label.
		int width = members.Count;
		foreach (int order in orders) width = Math.Max(width, order + 1);
		string[] labels = new string[width];
		int[] cells = new int[members.Count];
		for (int i = 0; i < members.Count; i++)
		{
			if (orders[i] < 0) continue;

			cells[i] = orders[i];
			labels[orders[i]] = members[i].Label;
		}

		int free = 0;
		for (int i = 0; i < members.Count; i++)
		{
			if (orders[i] >= 0) continue;

			while (labels[free] is not null) free++;
			cells[i] = free;
			labels[free] = members[i].Label;
		}

		return new OutputLayout(model, members.ToImmutable(), cells, ImmutableArray.Create(labels));
	}

	static OutputMember? Member(Slot slot, string model, ref string? error)
	{
		string label = slot.ColumnName ?? slot.Name;
		string display = $"{model}.{slot.Name}";
		if (slot.ColumnName is null && slot.Name.Equals(OutputLayout.ReturnValue, StringComparison.OrdinalIgnoreCase))
		{
			if (ReturnCode.Holds(slot.Type)) return new OutputMember(label, display);

			error = $"{display} reads the return code, which is one integer, so {Shape.TypeName(slot.Type)} cannot hold it. Change {display} to int (or int?, long, an enum).";
			return null;
		}

		string? typeName = TypeName(slot);
		var wire = OutputWire.Of(slot.Type, typeName, out OutputWireError reason);
		if (wire is not null)
			return new OutputMember(label, exact: slot.ColumnName is not null, label, wire, display);

		error = reason switch
		{
			OutputWireError.DecimalUndeclared
				=> $"{display} is a decimal output without a declared precision and scale, so the provider would round its value to a whole number. "
				+ $"Add [Column(TypeName = \"decimal(p,s)\")] to {display} with the parameter's declared type, such as decimal(18,2) (on a positional record, [property: Column(...)]).",
			OutputWireError.DecimalBadTypeName
				=> $"{display} declares [Column(TypeName = \"{typeName}\")], which is not decimal(p,s) or numeric(p,s) with a precision from 1 to 38 and a scale from 0 to the precision. "
				+ "Change it to the parameter's declared type, such as decimal(18,2).",
			_
				=> $"{display} is {Shape.TypeName(slot.Type)}, which has no database type, so it cannot be sent as an output parameter. "
				+ $"Change {display} to a type that has one, {OutputWire.SupportedTypes}.",
		};

		return null;
	}

	/// <summary>
	/// Returns the <c>TypeName</c> the member's property declares with <c>[Column]</c>, or <see langword="null"/>.
	/// </summary>
	/// <param name="slot">The member.</param>
	/// <returns>The declared type name, or <see langword="null"/>.</returns>
	static string? TypeName(Slot slot)
	{
		if (!slot.IsProperty) return null;

		// The first property of the name, as the slots take it. A positional
		// record declares the attribute with [property: Column(...)].
		foreach (PropertyInfo property in typeof(TOut).GetProperties(BindingFlags.Public | BindingFlags.Instance))
		{
			if (property.Name == slot.Name) return Decoration.Of(property).TypeName;
		}

		return null;
	}
}

/// <summary>
/// Why a type cannot be read by the named form.
/// </summary>
enum OutputValueRefusal
{
	/// <summary>It can.</summary>
	None,

	/// <summary>The type is a model, not a single value.</summary>
	NotScalar,

	/// <summary>A decimal: the named form without a precision and scale refuses it, and the form that takes them accepts only this.</summary>
	DecimalNeedsShape,

	/// <summary>The type has no database type.</summary>
	NoDbType,
}

/// <summary>
/// How the one value of the named form is sent, per type, worked out once.
/// </summary>
/// <typeparam name="T">The type of the value.</typeparam>
static class OutputValue<T>
{
	static readonly OutputWire? Wire = Build(out Reason);

	static readonly OutputValueRefusal Reason;

	/// <summary>
	/// Gets the layout of one call of the named form.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="form">The members the call comes from: the display of the
	/// value and the fixes of the messages.</param>
	/// <param name="candidates">The names a capture is matched by, most specific
	/// first, or the default value for <paramref name="name"/> alone.</param>
	/// <returns>The layout.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> cannot be read as one output parameter.</exception>
	public static OutputLayout Get(
		string name,
		OutputForm form = OutputForm.Execute,
		ImmutableArray<string> candidates = default)
	{
		string display = form switch
		{
			OutputForm.Capture
				=> $"CaptureOutput(out DbCapture<{Shape.TypeName(typeof(T))}> {name})",
			OutputForm.Definition
				=> OutputArguments.NamedCall(
					form,
					Shape.TypeName(typeof(T)),
					$"\"{name}\""),
			_ => OutputArguments.OutputParameter(name),
		};
		OutputWire wire = Wire ?? throw new InvalidOperationException(
			Message(name, display, form));
		return new(
			new OutputMember(
				name,
				exact: false,
				name,
				wire,
				display,
				named: true,
				form,
				candidates));
	}

	/// <summary>
	/// Throws unless <typeparamref name="T"/> is a <see cref="decimal"/> or a <see cref="Nullable{T}"/> of it: only a decimal takes a precision and scale.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="form">The members the call comes from, for the fix.</param>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a <see cref="decimal"/>.</exception>
	public static void ThrowUnlessDecimal(
		string name,
		OutputForm form = OutputForm.Execute)
	{
		if (Reason == OutputValueRefusal.DecimalNeedsShape) return;

		string shown = Shape.TypeName(typeof(T));
		string fix = Reason switch
		{
			// A model has no single value to read: the named form refuses it too.
			OutputValueRefusal.NotScalar
				=> $"{shown} is a model; "
				+ $"call {OutputArguments.ModelCall(form, shown)} "
				+ "without a name to read its members, "
				+ "giving each decimal member [Column(TypeName = "
				+ "\"decimal(p,s)\")].",
			OutputValueRefusal.NoDbType
				=> $"{shown} has no database type for an output; read it as a type that has one, {OutputWire.SupportedTypes}.",
			_ => $"Use {OutputArguments.NamedCall(form, shown, $"\"{name}\"")}.",
		};

		throw new InvalidOperationException(
			$"Only a decimal output takes a precision and scale; {shown} needs none. {fix}");
	}

	/// <summary>
	/// Gets the layout of one call of the named form with a precision and scale: a decimal of that precision and scale.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="precision">The precision, checked by the caller.</param>
	/// <param name="scale">The scale, checked by the caller.</param>
	/// <param name="display">The value for the messages, or
	/// <see langword="null"/> for the one of <c>ExecuteOutputAsync</c>.</param>
	/// <param name="form">The members the call comes from, for the fixes the
	/// messages give.</param>
	/// <param name="candidates">The names a capture is matched by, most specific
	/// first, or the default value for <paramref name="name"/> alone.</param>
	/// <returns>The layout; <typeparamref name="T"/> is checked by the caller, which has called <see cref="ThrowUnlessDecimal"/>.</returns>
	public static OutputLayout Shaped(
		string name,
		byte precision,
		byte scale,
		string? display = null,
		OutputForm form = OutputForm.Execute,
		ImmutableArray<string> candidates = default)
	{
		Debug.Assert(Reason == OutputValueRefusal.DecimalNeedsShape);
		display ??= OutputArguments.OutputParameter(name);
		return new(
			new OutputMember(
				name,
				exact: false,
				name,
				new OutputWire(DbType.Decimal, 0, precision, scale),
				display,
				named: true,
				form,
				candidates));
	}

	static string Message(string name, string display, OutputForm form)
	{
		string shown = Shape.TypeName(typeof(T));
		string quoted = $"\"{name}\"";
		return Reason switch
		{
			OutputValueRefusal.NotScalar
				=> $"{OutputArguments.NamedCall(form, shown, quoted)} "
				+ $"reads one value, but {shown} is a model, "
				+ "not a single value. "
				+ $"Call {OutputArguments.ModelCall(form, shown)} "
				+ "without a name to read its members, "
				+ $"or read '{name}' as a single-value type "
				+ $"{OutputWire.SupportedTypes}.",
			OutputValueRefusal.DecimalNeedsShape
				=> $"{display} is read as {shown}. "
				+ "A decimal output needs its precision and scale, "
				+ "or the server rounds it to a whole number. "
				+ $"Use {OutputArguments.ShapedCall(form, quoted)} "
				+ $"or {OutputArguments.DecimalCall(form, quoted)} "
				+ "with the column's precision and scale.",
			_
				=> $"{display} is read as {shown}, which has no database type, so it cannot be sent as an output parameter. "
				+ $"Read it as a type that has one, {OutputWire.SupportedTypes}.",
		};
	}

	static OutputWire? Build(out OutputValueRefusal reason)
	{
		Type type = typeof(T);
		if (!Shape.IsScalar(type))
		{
			reason = OutputValueRefusal.NotScalar;
			return null;
		}

		if ((Nullable.GetUnderlyingType(type) ?? type) == typeof(decimal))
		{
			reason = OutputValueRefusal.DecimalNeedsShape;
			return null;
		}

		var wire = OutputWire.Of(type, null, out OutputWireError error);
		reason = error == OutputWireError.None ? OutputValueRefusal.None : OutputValueRefusal.NoDbType;
		return wire;
	}
}

/// <summary>
/// One call that reads output parameters: what it reads, the names they resolved to, and the parameters made for them.
/// </summary>
/// <remarks>
/// It belongs to the one call that made it and is passed along as that call's state, never kept on the command:
/// one command may run on several threads at once.
/// </remarks>
/// <param name="layout">What the call reads.</param>
// Not sealed: a run that fills captures is one
// (ExpressiveCommandBase.Capture.cs), so the build step adds its parameters by
// the same path.
class OutputRun(OutputLayout layout)
{

	/// <summary>
	/// What to do when an output was not delivered, as the message says it.
	/// </summary>
	public const string ReadToTheEnd
		= "Read the results to the end without stopping early, "
		+ "check the procedure for an error raised after its result sets, "
		+ "and treat the call as possibly committed.";

	/// <summary>What the call reads.</summary>
	public readonly OutputLayout Layout = layout;

	/// <summary>The token that governs the call.</summary>
	public CancellationToken Token;

	/// <summary>The command, for the messages: a procedure's name, or "the command text"; set while the call is built.</summary>
	public string? Where;

	/// <summary>The parameter each member resolved to (<see langword="null"/> for the return code), set while the call is built.</summary>
	public string?[]? Names;

	/// <summary>The parameter of each member on the provider's command, set while the call is built.</summary>
	public IDbDataParameter?[]? Parameters;

	/// <summary>Whether each member's parameter is pure output (no value sent), so a <see langword="null"/> means it never arrived.</summary>
	public bool[]? Pure;

	// The values copied off the provider's command by Snapshot, so they can
	// be read after the command is disposed.
	object?[]? _values;

	/// <summary>
	/// Copies the values off the provider's parameters, while the command is
	/// still alive; <see cref="Value"/> and <see cref="Delivered"/> then read the
	/// copy.
	/// </summary>
	public void Snapshot()
	{
		IDbDataParameter?[] parameters = Parameters!;
		var values = new object?[parameters.Length];
		for (int i = 0; i < values.Length; i++) values[i] = parameters[i]!.Value;
		_values = values;
	}

	object? Raw(int index)
		=> _values is { } values ? values[index] : Parameters![index]!.Value;

	/// <summary>
	/// Gets the value of a member once the response is complete.
	/// </summary>
	/// <param name="index">The member.</param>
	/// <returns>The value: <see cref="DBNull"/> for NULL.</returns>
	/// <exception cref="InvalidOperationException">The value never arrived.</exception>
	public object? Value(int index)
	{
		object? value = Raw(index);
		if (!Delivered(index))
		{
			OutputMember member = Layout.Members[index];
			string which = member.IsReturnValue ? "the return code was" : $"the output parameter '{Names![index]}' was";
			throw new InvalidOperationException(
				$"{member.Display} has no value after {Where} ran: {which} not delivered, because the response did not complete (as when a statement after the outputs are set fails). Nothing is read as NULL. "
				+ ReadToTheEnd);
		}

		return value;
	}

	/// <summary>
	/// Whether a member's value arrived: a pure output (or the return code)
	/// still <see langword="null"/> after the call never did.
	/// </summary>
	/// <param name="index">The member.</param>
	/// <returns><see langword="false"/> when the value never arrived;
	/// otherwise, <see langword="true"/>.</returns>
	public bool Delivered(int index)
		=> Raw(index) is not null || !Pure![index];

	/// <summary>
	/// Builds the model from the values, once the response is complete.
	/// </summary>
	/// <typeparam name="TOut">The model type.</typeparam>
	/// <returns>The model.</returns>
	/// <exception cref="InvalidOperationException">The values never arrived.</exception>
	/// <exception cref="ValueMappingException">A value does not convert to its member.</exception>
	public TOut Map<TOut>()
	{
		// The values are copied out, so nothing of the provider's command is kept.
		var row = new object?[Layout.Labels.Length];
		for (int i = 0; i < Layout.Members.Length; i++) row[Layout.Cells[i]] = Value(i);
		return RowMap<TOut>.Default.ArrayMapper(Layout.Labels)(row);
	}

	/// <summary>
	/// Converts the one value of the named form, once the response is complete.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <returns>The value.</returns>
	/// <exception cref="InvalidOperationException">The value never arrived.</exception>
	/// <exception cref="ValueMappingException">The value does not convert to <typeparamref name="T"/>, or it is NULL and <typeparamref name="T"/> is a non-nullable value type.</exception>
	public T Single<T>() => RowMap<T>.ConvertScalar(Value(0));
}

/// <summary>
/// Whether a type can hold a return code, and the message when it cannot.
/// </summary>
static class ReturnCode
{
	/// <summary>
	/// Whether a type can hold the return code: a single value, or <see cref="object"/>.
	/// </summary>
	/// <param name="type">The type.</param>
	/// <returns><see langword="true"/> when it can.</returns>
	public static bool Holds(Type type)
		=> type == typeof(object) || Shape.IsScalar(type);

	/// <summary>
	/// Says that a type cannot hold the return code, and what can.
	/// </summary>
	/// <param name="shown">The type, or the member, as the message names it.</param>
	/// <returns>The message.</returns>
	public static string Message(string shown)
		=> $"The return code is one integer, so {shown} cannot hold it. Use int (or int?, long, an enum), or a ReturnValue member on the output model.";
}

/// <summary>
/// Whether a type can hold a return code, worked out once per type.
/// </summary>
/// <typeparam name="T">The type.</typeparam>
static class ReturnCode<T>
{
	/// <summary>Whether <typeparamref name="T"/> can hold the return code: a
	/// single value, or <see cref="object"/>.</summary>
	public static bool IsValue { get; } = ReturnCode.Holds(typeof(T));

	/// <summary>
	/// Throws when <typeparamref name="T"/> is a model, which cannot hold the return code.
	/// </summary>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a single value.</exception>
	public static void ThrowUnlessScalar()
	{
		if (IsValue) return;

		throw new InvalidOperationException(
			ReturnCode.Message(Shape.TypeName(typeof(T))));
	}
}

/// <summary>
/// The checks of the arguments the named forms take, and their messages, for
/// <c>ExecuteOutputAsync</c> and the captures alike.
/// </summary>
static class OutputArguments
{
	/// <summary>
	/// Gets what to do about a name that fits two parameters equally well.
	/// </summary>
	/// <param name="form">The members the call comes from.</param>
	/// <returns>The fix, ending the message.</returns>
	public static string ExactNameFix(OutputForm form)
		=> form switch
		{
			OutputForm.Capture
				=> "Pass the exact name of the parameter last: "
				+ "CaptureOutput(out DbCapture<int> x, \"exact_name\").",
			OutputForm.Definition
				=> "Pass the exact name of the parameter to Output<T>(name).",
			_ => "Pass the exact parameter name, naming one of those two.",
		};

	/// <summary>
	/// Gets the call that reads a model, as a message tells the caller to
	/// write it.
	/// </summary>
	/// <param name="form">The members the call comes from.</param>
	/// <param name="model">The model's type name.</param>
	/// <returns>The call.</returns>
	public static string ModelCall(OutputForm form, string model)
		=> form switch
		{
			OutputForm.Capture => $"CaptureOutput(out DbCapture<{model}>)",
			OutputForm.Definition => $"Output<{model}>()",
			_ => $"ExecuteOutputAsync<{model}>()",
		};

	/// <summary>
	/// Names an output parameter for the messages.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <returns>The name, as the messages write it.</returns>
	public static string OutputParameter(string name)
		=> $"The output parameter '{name}'";

	/// <summary>
	/// Gets the call that reads one value by name, as a message tells the caller
	/// to write it.
	/// </summary>
	/// <param name="form">The members the call comes from.</param>
	/// <param name="type">The value's type name.</param>
	/// <param name="argument">The name as the call writes it: a placeholder, or
	/// a quoted name.</param>
	/// <returns>The call.</returns>
	public static string NamedCall(
		OutputForm form,
		string type,
		string argument)
		=> form switch
		{
			OutputForm.Capture
				=> $"CaptureOutput(out DbCapture<{type}> x, {argument})",
			OutputForm.Definition => $"Output<{type}>({argument})",
			_ => $"ExecuteOutputAsync<{type}>({argument})",
		};

	/// <summary>
	/// Gets the call that reads a <see cref="decimal"/> by name with a
	/// precision and scale, read as <see cref="decimal"/>.
	/// </summary>
	/// <param name="form">The members the call comes from.</param>
	/// <param name="argument">The name as the call writes it.</param>
	/// <param name="shape">The precision and scale as the call writes
	/// them.</param>
	/// <returns>The call, written for decimal(19,4) unless
	/// <paramref name="shape"/> says otherwise.</returns>
	public static string ShapedCall(
		OutputForm form,
		string argument,
		string shape = "19, 4")
		=> form switch
		{
			OutputForm.Capture
				=> $"CaptureOutput(out DbCapture<decimal> x, {shape}, {argument})",
			OutputForm.Definition => $"Output<decimal>({argument}, {shape})",
			_ => $"ExecuteOutputAsync<decimal>({argument}, {shape})",
		};

	/// <summary>
	/// Gets the call that reads a <see cref="decimal"/> by name as a
	/// <see cref="Nullable{T}"/> of it.
	/// </summary>
	/// <param name="form">The members the call comes from.</param>
	/// <param name="argument">The name as the call writes it.</param>
	/// <param name="shape">The precision and scale as the call writes
	/// them.</param>
	/// <returns>The call, written for decimal(19,4) unless
	/// <paramref name="shape"/> says otherwise.</returns>
	public static string DecimalCall(
		OutputForm form,
		string argument,
		string shape = "19, 4")
		=> form switch
		{
			OutputForm.Capture
				=> $"CaptureOutputDecimal(out DbCapture<decimal?> x, {shape}, {argument})",
			OutputForm.Definition => $"OutputDecimal({argument}, {shape})",
			_ => $"ExecuteOutputDecimalAsync({argument}, {shape})",
		};

	/// <summary>
	/// Throws unless a name is given: <see langword="null"/>, empty, white
	/// space and a bare <c>@</c> are not names.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="form">The members the call comes from, for the example in
	/// the message.</param>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is
	/// <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="name"/> is empty,
	/// white space or a bare <c>@</c>.</exception>
	public static void ThrowIfNoName(string name, OutputForm form)
	{
		if (name is null)
		{
			throw new ArgumentNullException(nameof(name), NameRequired(form));
		}

		if (string.IsNullOrWhiteSpace(name) || name.Trim() == "@")
		{
			throw new ArgumentException(NameRequired(form), nameof(name));
		}
	}

	static string NameRequired(OutputForm form)
		=> "A parameter name is required, for example "
		+ $"{NamedCall(form, "int", "\"total\"")}.";

	// One rule with [Column(TypeName = "decimal(p,s)")]:
	// OutputWire.IsDecimalShape.
	/// <summary>
	/// Throws unless a precision and scale are a decimal's.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="precision">The precision.</param>
	/// <param name="scale">The scale.</param>
	/// <param name="form">The members the call comes from, for the example in
	/// the message.</param>
	/// <exception cref="ArgumentOutOfRangeException">The precision is 0 or more
	/// than 38, or the scale is more than the precision.</exception>
	public static void ThrowIfBadShape(
		string name,
		byte precision,
		byte scale,
		OutputForm form)
	{
		if (OutputWire.IsDecimalShape(precision, scale)) return;

		string example = "For decimal(19,4), pass "
			+ $"{ShapedCall(form, $"\"{name}\"")}.";

		if (precision is 0 or > 38)
		{
			throw new ArgumentOutOfRangeException(
				nameof(precision),
				precision,
				$"The precision of the decimal output parameter '{name}' is "
				+ $"{precision}, but it must be from 1 to 38: "
				+ "the number of digits its SQL type declares. "
				+ example);
		}

		throw new ArgumentOutOfRangeException(
			nameof(scale),
			scale,
			$"The scale of the decimal output parameter '{name}' is {scale}, "
			+ $"more than its precision of {precision}: "
			+ "the scale counts the digits after the decimal point, "
			+ "out of the precision. "
			+ example);
	}

	/// <summary>
	/// Makes the exception for a decimal output that is NULL where a
	/// <see cref="decimal"/> reads it.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="form">The members the call comes from, for the fix.</param>
	/// <returns>The exception.</returns>
	public static ValueMappingException DecimalNull(
		string name,
		OutputForm form)
		=> new(
			$"The decimal output parameter '{name}' is NULL, "
			+ "which a decimal cannot hold. "
			+ form switch
			{
				OutputForm.Capture
					=> "Read it with CaptureOutputDecimal(out DbCapture<decimal?> "
					+ $"{name}, precision, scale), which gives null for NULL.",
				OutputForm.Definition
					=> $"Read it as decimal? (Output<decimal?>(\"{name}\", "
					+ "precision, scale)) "
					+ $"or with OutputDecimal(\"{name}\", precision, scale), "
					+ "which give null for NULL.",
				_ => "Read it as decimal? "
					+ $"(ExecuteOutputAsync<decimal?>(\"{name}\", precision, "
					+ $"scale)) or with ExecuteOutputDecimalAsync(\"{name}\", "
					+ "precision, scale), which return null for NULL.",
			},
			name,
			name,
			typeof(decimal));
}
