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
	/// <param name="exact"><see langword="true"/> when <paramref name="name"/> names the parameter exactly (<c>[Column]</c>, the named form).</param>
	/// <param name="label">What the model's map reads the value as: the member's <c>[Column]</c> name, else its name.</param>
	/// <param name="wire">How the parameter is sent.</param>
	/// <param name="display">The member for the messages: <c>Model.Member</c>, or <c>The output parameter 'name'</c>.</param>
	public OutputMember(string name, bool exact, string label, OutputWire wire, string display)
	{
		Name = name;
		Exact = exact;
		Label = label;
		Wire = wire;
		Display = display;
	}

	/// <summary>Initializes the member that reads the return code.</summary>
	/// <param name="label">The member's name.</param>
	/// <param name="display">The member for the messages: <c>Model.Member</c>.</param>
	public OutputMember(string label, string display)
	{
		Name = label;
		Label = label;
		Display = display;
		IsReturnValue = true;
	}

	/// <summary>The member's name, its <c>[Column]</c> name, or the name the caller gave.</summary>
	public readonly string Name;

	/// <summary>The member for the messages: <c>Model.Member</c>, or <c>The output parameter 'name'</c> in the named form.</summary>
	public readonly string Display;

	/// <summary>Whether <see cref="Name"/> names the parameter exactly, with or without its <c>@</c> and in any case, never through the tiers.</summary>
	public readonly bool Exact;

	/// <summary>What the model's map reads the value as.</summary>
	public readonly string Label;

	/// <summary>Whether the member reads the return code.</summary>
	public readonly bool IsReturnValue;

	/// <summary>How the parameter is sent; <see langword="null"/> for the return code, which is the provider's own.</summary>
	public readonly OutputWire? Wire;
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
			HasReturnValue |= member.IsReturnValue;
	}

	/// <summary>Initializes the layout of the named form: one value.</summary>
	/// <param name="member">The value.</param>
	public OutputLayout(OutputMember member)
		: this(member.Name, [member], [0], [member.Label])
		=> IsNamed = true;

	/// <summary>The model's type name, or the parameter's name in the named form, for the messages.</summary>
	public readonly string Model;

	/// <summary>Whether this is the named form: one value under the name the caller gave.</summary>
	public readonly bool IsNamed;

	/// <summary>The members.</summary>
	public readonly ImmutableArray<OutputMember> Members;

	/// <summary>The cell of each member in the row.</summary>
	public readonly int[] Cells;

	/// <summary>The label of each cell of the row, as the model's map matches it; <see langword="null"/> for a cell no member fills.</summary>
	public readonly ImmutableArray<string> Labels;

	/// <summary>Whether a member reads the return code.</summary>
	public readonly bool HasReturnValue;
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

	static readonly string? Error;

	/// <summary>
	/// Gets the layout.
	/// </summary>
	/// <returns>The layout.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="TOut"/> cannot be mapped, or cannot be read from output parameters.</exception>
	/// <exception cref="ArgumentException">A <see cref="NullValueAttribute"/> of <typeparamref name="TOut"/> cannot be honoured.</exception>
	public static OutputLayout Get()
	{
		// A single value is told to use the named form, not why it cannot be mapped as a row.
		if (!IsScalar) RowMap<TOut>.ThrowIfUnmappable();
		return Layout ?? throw new InvalidOperationException(Error);
	}

	static readonly bool IsScalar = Shape.IsScalar(typeof(TOut));

	static OutputLayout? Build(out string? error)
	{
		error = null;
		Type type = typeof(TOut);
		string model = Shape.TypeName(type);
		if (Shape.IsScalar(type))
		{
			error = $"ExecuteOutputAsync<{model}>() reads a model of output parameters, but {model} is a single value with no members to match to parameters. "
				+ $"Call ExecuteOutputAsync<{model}>(name) with the parameter's name, or read into a model with one member per parameter.";
			return null;
		}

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

		if (members.Count == 0)
		{
			error = $"{model} has no member to read an output parameter into, so ExecuteOutputAsync<{model}>() has nothing to match. "
				+ "Give it a public settable property or a constructor parameter for each output parameter (members with [NotMapped] do not count).";
			return null;
		}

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
			if (ReturnCode<object>.Holds(slot.Type)) return new OutputMember(label, display);

			error = $"{display} reads the return code, which is one integer, so {Shape.TypeName(slot.Type)} cannot hold it. Change {display} to int (or int?, long, an enum).";
			return null;
		}

		string? typeName = TypeName(slot);
		OutputWire? wire = OutputWire.Of(slot.Type, typeName, out OutputWireError reason);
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

	// Read by full name, as RowMap reads [Column]: a consumer's own copy of the attribute counts. A positional record declares it with [property: Column(...)].
	/// <summary>
	/// Returns the <c>TypeName</c> the member's property declares with <c>[Column]</c>, or <see langword="null"/>.
	/// </summary>
	/// <param name="slot">The member.</param>
	/// <returns>The declared type name, or <see langword="null"/>.</returns>
	static string? TypeName(Slot slot)
	{
		if (!slot.IsProperty) return null;

		// The first property of the name, as the slots take it.
		foreach (PropertyInfo property in typeof(TOut).GetProperties(BindingFlags.Public | BindingFlags.Instance))
		{
			if (property.Name != slot.Name) continue;

			foreach (CustomAttributeData attribute in CustomAttributeData.GetCustomAttributes(property))
			{
				if (attribute.AttributeType.FullName != "System.ComponentModel.DataAnnotations.Schema.ColumnAttribute") continue;

				foreach (CustomAttributeNamedArgument named in attribute.NamedArguments)
				{
					if (named.MemberName == "TypeName" && named.TypedValue.Value is string typeName) return typeName;
				}
			}

			return null;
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
	/// <returns>The layout.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> cannot be read as one output parameter.</exception>
	public static OutputLayout Get(string name)
	{
		string display = $"The output parameter '{name}'";
		OutputWire wire = Wire ?? throw new InvalidOperationException(Message(name, display));
		return new(new OutputMember(name, exact: true, name, wire, display));
	}

	/// <summary>
	/// Throws unless <typeparamref name="T"/> is a <see cref="decimal"/> or a <see cref="Nullable{T}"/> of it: only a decimal takes a precision and scale.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a <see cref="decimal"/>.</exception>
	public static void ThrowUnlessDecimal(string name)
	{
		if (Reason == OutputValueRefusal.DecimalNeedsShape) return;

		string shown = Shape.TypeName(typeof(T));
		string fix = Reason switch
		{
			// A model has no single value to read: the named form refuses it too.
			OutputValueRefusal.NotScalar
				=> $"{shown} is a model; call ExecuteOutputAsync<{shown}>() without a name to read its members, giving each decimal member [Column(TypeName = \"decimal(p,s)\")].",
			OutputValueRefusal.NoDbType
				=> $"{shown} has no database type for an output; read it as a type that has one, {OutputWire.SupportedTypes}.",
			_ => $"Use ExecuteOutputAsync<{shown}>(\"{name}\").",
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
	/// <returns>The layout; <typeparamref name="T"/> is checked by the caller, which has called <see cref="ThrowUnlessDecimal"/>.</returns>
	public static OutputLayout Shaped(string name, byte precision, byte scale)
	{
		Debug.Assert(Reason == OutputValueRefusal.DecimalNeedsShape);
		string display = $"The output parameter '{name}'";
		return new(new OutputMember(name, exact: true, name, new OutputWire(DbType.Decimal, 0, precision, scale), display));
	}

	static string Message(string name, string display)
	{
		string shown = Shape.TypeName(typeof(T));
		return Reason switch
		{
			OutputValueRefusal.NotScalar
				=> $"ExecuteOutputAsync<{shown}>(\"{name}\") reads one value, but {shown} is a model, not a single value. "
				+ $"Call ExecuteOutputAsync<{shown}>() without a name to read its members, or read '{name}' as a single-value type {OutputWire.SupportedTypes}.",
			OutputValueRefusal.DecimalNeedsShape
				=> $"{display} is read as {shown}. A decimal output needs its precision and scale, or the server rounds it to a whole number. "
				+ $"Use ExecuteOutputAsync<decimal>(\"{name}\", 19, 4) or ExecuteOutputDecimalAsync(\"{name}\", 19, 4) with the column's precision and scale.",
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

		OutputWire? wire = OutputWire.Of(type, null, out OutputWireError error);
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
sealed class OutputRun(OutputLayout layout)
{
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

	/// <summary>
	/// Gets the value of a member once the response is complete.
	/// </summary>
	/// <param name="index">The member.</param>
	/// <returns>The value: <see cref="DBNull"/> for NULL.</returns>
	/// <exception cref="InvalidOperationException">The value never arrived.</exception>
	public object? Value(int index)
	{
		object? value = Parameters![index]!.Value;
		if (value is null && Pure![index])
		{
			OutputMember member = Layout.Members[index];
			string which = member.IsReturnValue ? "the return code was" : $"the output parameter '{Names![index]}' was";
			throw new InvalidOperationException(
				$"{member.Display} has no value after {Where} ran: {which} not delivered, because the response did not complete (as when a statement after the outputs are set fails). Nothing is read as NULL. "
				+ "Read the results to the end without stopping early, check the procedure for an error raised after its result sets, and treat the call as possibly committed.");
		}

		return value;
	}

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
/// Whether a type can hold a return code, worked out once per type.
/// </summary>
/// <typeparam name="T">The type.</typeparam>
static class ReturnCode<T>
{
	static readonly bool IsScalar = Holds(typeof(T));

	/// <summary>
	/// Whether a type can hold the return code: a single value, or <see cref="object"/>.
	/// </summary>
	/// <param name="type">The type.</param>
	/// <returns><see langword="true"/> when it can.</returns>
	public static bool Holds(Type type)
		=> type == typeof(object) || Shape.IsScalar(type);

	/// <summary>
	/// Throws when <typeparamref name="T"/> is a model, which cannot hold the return code.
	/// </summary>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a single value.</exception>
	public static void ThrowUnlessScalar()
	{
		if (IsScalar) return;

		throw new InvalidOperationException(Message(Shape.TypeName(typeof(T))));
	}

	/// <summary>
	/// Says that a type cannot hold the return code, and what can.
	/// </summary>
	/// <param name="shown">The type, or the member, as the message names it.</param>
	/// <returns>The message.</returns>
	public static string Message(string shown)
		=> $"The return code is one integer, so {shown} cannot hold it. Use int (or int?, long, an enum), or a ReturnValue member on the output model.";
}
