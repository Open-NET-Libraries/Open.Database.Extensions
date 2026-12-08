namespace Open.Database.Extensions;

/// <summary>Puts a parameter's type on it: what you state wins, what you leave out the procedure answers.</summary>
static class ParamTypeRules
{
	enum Family
	{
		Other,
		Text,
		Binary,
		Decimal,
	}

	/// <summary>
	/// Sets the type, size, precision and scale: each from the first of the call, the definition and the procedure that states it,
	/// a size or precision and scale only from a source whose type is of the same family.
	/// </summary>
	/// <exception cref="ParamException">A value is longer than a stated size, or a provider's type cannot be put on the parameter.</exception>
	// A value longer than a size the procedure gave does not throw here: it is reported in the state, and the runner reads the procedure again.
	public static void Apply(
		DbParameter parameter,
		string name,
		object? value,
		Type clrType,
		ParamSpec? call,
		ParamSpec? declared,
		DeclaredParam? procedure,
		DbQuery definition,
		ref BindState state)
	{
		ParamSpec spec;
		if (call is { } onCall)
		{
			spec = onCall;
		}
		else if (declared is { } onDefinition)
		{
			spec = onDefinition;
		}
		else
		{
			// Nothing stated: the procedure gives the type and its facts, to a value of that type's family.
			if (procedure is null || !Accepts(procedure.Spec.Equivalent, value?.GetType() ?? clrType)) return;

			spec = procedure.Spec;
			ReportIfLonger(name, value, spec.Size, procedure, ref state);
			Set(parameter, name, spec, definition);
			return;
		}

		bool sizeFromCall = call is { Size: not 0 };
		bool sizeFromDefinition = call is null && spec.Size != 0;
		if (spec.Size == 0 && call is not null && declared is { Size: not 0 } other && SameFamily(other, spec))
		{
			spec = spec.WithSize(other.Size);
			sizeFromDefinition = true;
		}

		bool sizeFromProcedure = false;
		if (spec.Size == 0 && procedure is { Spec.Size: not 0 } && SameFamily(procedure.Spec, spec))
		{
			spec = spec.WithSize(procedure.Spec.Size);
			sizeFromProcedure = true;
		}

		// Precision and scale are one fact: a source that gave either has given both. The procedure never gives them: a
		// provider would check a value against them itself, where the database rounds it to what the procedure declares now.
		if (!spec.HasDecimalFacts && call is not null && declared is { HasDecimalFacts: true } mine && SameFamily(mine, spec))
			spec = spec.WithDecimalFacts(mine);

		if (sizeFromProcedure)
		{
			ReportIfLonger(name, value, spec.Size, procedure!, ref state);
		}
		else if ((sizeFromCall || sizeFromDefinition) && TooLong(value, spec.Size, out int length, out bool binary))
		{
			throw new ParamException(
				sizeFromCall
					? ParamTypeMessages.LongerThanCallSize(name, length, spec.Size, binary)
					: ParamTypeMessages.LongerThanDeclaredSize(name, definition.CommandText, length, spec.Size, binary),
				name,
				spec.Size,
				length);
		}

		Set(parameter, name, spec, definition);
	}

	/// <summary>
	/// Determines whether a value is longer than a size. Only a string, a <see cref="char"/> array and a <see cref="byte"/> array are measured;
	/// 0 (not stated) and -1 (max) are never exceeded.
	/// </summary>
	public static bool TooLong(object? value, int size, out int length, out bool binary)
	{
		binary = false;
		switch (value)
		{
			case string text:
				length = text.Length;
				break;

			case char[] chars:
				length = chars.Length;
				break;

			case byte[] bytes:
				length = bytes.Length;
				binary = true;
				break;

			default:
				length = 0;
				break;
		}

		return size > 0 && length > size;
	}

	static void ReportIfLonger(string name, object? value, int size, DeclaredParam procedure, ref BindState state)
	{
		if (state.OverLong is null && TooLong(value, size, out int length, out bool binary))
			state.OverLong = new(name, length, size, binary, procedure);
	}

	static void Set(DbParameter parameter, string name, in ParamSpec spec, DbQuery definition)
	{
		ProviderParamType? provider = spec.Provider;
		if (provider is null)
		{
			parameter.DbType = (DbType)spec.Type;
		}
		else if (!provider.TryApply(parameter, spec.Type))
		{
			parameter.DbType = provider.Equivalent(spec.Type)
				?? throw new ParamException(
					ParamTypeMessages.NoDbType(
						name, definition.CommandText,
						provider.Describe(spec.Type), provider.Provider,
						parameter.GetType(), provider.ConnectionType),
					name);
		}

		if (spec.Size != 0) parameter.Size = spec.Size;
		if (spec.Precision is { } precision) parameter.Precision = precision;
		if (spec.Scale is { } scale) parameter.Scale = scale;
	}

	// Whether the procedure's type takes a value of this CLR type: the value's own type, or the argument's when the value is null.
	static bool Accepts(DbType? declared, Type clrType)
	{
		if (declared is not { } type) return false;

		Type clr = Nullable.GetUnderlyingType(clrType) ?? clrType;
		if (clr == typeof(string) || clr == typeof(char)) return FamilyOf(type) == Family.Text;
		if (clr == typeof(decimal)) return type is DbType.Decimal or DbType.Currency;
		if (clr == typeof(DateTime)) return type is DbType.DateTime or DbType.DateTime2 or DbType.Date;

		// An object or DBNull says nothing, so it is in no family.
		return ClrDbTypes.From(clr) == type;
	}

	static bool SameFamily(in ParamSpec a, in ParamSpec b)
	{
		if (ReferenceEquals(a.Provider, b.Provider) && a.Type == b.Type) return true;

		// A provider's type and the DbType it stands for are the same type too.
		if ((a.Provider is null) != (b.Provider is null) && a.Equivalent == b.Equivalent) return true;

		Family family = FamilyOf(a.Equivalent);
		return family != Family.Other && family == FamilyOf(b.Equivalent);
	}

	static Family FamilyOf(DbType? type)
		=> type switch
		{
			DbType.AnsiString or DbType.AnsiStringFixedLength or DbType.String or DbType.StringFixedLength => Family.Text,
			DbType.Binary => Family.Binary,
			DbType.Decimal or DbType.VarNumeric => Family.Decimal,
			_ => Family.Other,
		};
}

/// <summary>What a bind keeps as it goes through the parameters of one call. It lives on the stack.</summary>
struct BindState
{
	/// <summary>Which names of the set the command already has.</summary>
	public ulong Seen;

	/// <summary>Whether the procedure's declared types are used: set by the bind, only for a call that resolves its names.</summary>
	public bool UseProcedure;

	/// <summary>Whether to take nothing from the procedure: its sizes proved stale and could not be read again.</summary>
	public bool IgnoreProcedure;

	/// <summary>Whether the declared delegates are left to run after the output parameters are added.</summary>
	public bool DeferConfigure;

	/// <summary>The first value longer than a size the procedure gave; <see langword="null"/> when there is none, the usual case.</summary>
	public OverLong? OverLong;
}

/// <summary>A value longer than a size the procedure gave.</summary>
sealed class OverLong(string name, int length, int size, bool binary, DeclaredParam declared)
{
	public string Name { get; } = name;

	public int Length { get; } = length;

	public int Size { get; } = size;

	public bool Binary { get; } = binary;

	public DeclaredParam Declared { get; } = declared;
}
