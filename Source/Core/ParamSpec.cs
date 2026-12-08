namespace Open.Database.Extensions;

/// <summary>
/// How one parameter is typed: a <see cref="DbType"/>, or a provider's own type, and the size, precision and scale stated with it.
/// </summary>
// A value, never an object: it is passed by reference and kept inside a TypedName or a definition.
// A provider package (Open.Database.Extensions.MSSqlClient) makes the ones of its own type through ProviderParamType<TDbType>.Spec.
readonly struct ParamSpec : IEquatable<ParamSpec>
{
	const byte HasPrecision = 1;
	const byte HasScale = 2;

	readonly byte _precision;
	readonly byte _scale;
	readonly byte _flags;

	ParamSpec(ProviderParamType? provider, int type, int size, byte precision, byte scale, byte flags)
	{
		Provider = provider;
		Type = type;
		Size = size;
		_precision = precision;
		_scale = scale;
		_flags = flags;
	}

	/// <summary>Makes the facts of a type of <paramref name="provider"/>, or of a <see cref="DbType"/> when there is none.</summary>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="size"/> is below -1.</exception>
	// The one check of a size a caller states: every public way of stating one ends here, with an argument named size.
	public ParamSpec(ProviderParamType? provider, int type, int size, byte? precision, byte? scale)
		: this(
			provider, type,
			size >= -1 ? size : throw new ArgumentOutOfRangeException(nameof(size), ParamTypeMessages.SizeBelowMax),
			precision.GetValueOrDefault(), scale.GetValueOrDefault(),
			(byte)((precision.HasValue ? HasPrecision : 0) | (scale.HasValue ? HasScale : 0)))
	{
	}

	/// <summary>Makes the facts of a <see cref="DbType"/>.</summary>
	public static ParamSpec Of(DbType type, int size = 0, byte? precision = null, byte? scale = null)
		=> new(null, (int)type, size, precision, scale);

	/// <summary>Gets the provider whose type <see cref="Type"/> is; <see langword="null"/> when it is a <see cref="DbType"/>.</summary>
	public ProviderParamType? Provider { get; }

	/// <summary>Gets the number of the type.</summary>
	public int Type { get; }

	/// <summary>Gets the size: 0 when not stated, -1 for max.</summary>
	public int Size { get; }

	public byte? Precision
		=> (_flags & HasPrecision) != 0 ? _precision : null;

	public byte? Scale
		=> (_flags & HasScale) != 0 ? _scale : null;

	/// <summary>Gets whether precision, scale or both are stated: they are one fact.</summary>
	public bool HasDecimalFacts => _flags != 0;

	/// <summary>Gets the <see cref="DbType"/> that is, or is nearest to, the type; <see langword="null"/> when there is none.</summary>
	public DbType? Equivalent
		=> Provider is null ? (DbType)Type : Provider.Equivalent(Type);

	/// <summary>Returns the same type with another size.</summary>
	public ParamSpec WithSize(int size)
		=> new(Provider, Type, size, _precision, _scale, _flags);

	/// <summary>Returns the same type with the precision and scale of <paramref name="other"/>.</summary>
	public ParamSpec WithDecimalFacts(in ParamSpec other)
		=> new(Provider, Type, Size, other._precision, other._scale, other._flags);

	public bool Equals(ParamSpec other)
		=> ReferenceEquals(Provider, other.Provider)
		&& Type == other.Type
		&& Size == other.Size
		&& _precision == other._precision
		&& _scale == other._scale
		&& _flags == other._flags;

	public override bool Equals(object? obj)
		=> obj is ParamSpec other && Equals(other);

	public override int GetHashCode()
		=> unchecked((Type * 397) ^ (Size * 31) ^ (_precision << 16) ^ (_scale << 8) ^ _flags);
}
