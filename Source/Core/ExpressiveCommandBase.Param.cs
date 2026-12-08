namespace Open.Database.Extensions;

public abstract partial class ExpressiveCommandBase<TConnection, TCommand, TReader, TDbType, TThis>
		where TConnection : class, IDbConnection
		where TCommand : class, IDbCommand
		where TReader : class, IDataReader
		where TDbType : struct
		where TThis : ExpressiveCommandBase<TConnection, TCommand, TReader, TDbType, TThis>
{
	// TDbType lets provider enums such as SqlDbType stand in for DbType.
	/// <summary>
	/// A parameter to be created on the database command each time the expressive command executes.
	/// </summary>
	/// <remarks>
	/// A parameter is an input: a <see langword="null"/> value is stored as <see cref="DBNull.Value"/> so the parameter is sent as a database null.
	/// </remarks>
	public readonly record struct Param

	{
		/// <summary>
		/// Initializes a new instance of the <see cref="Param"/> struct.
		/// </summary>
		/// <param name="name">The name of the parameter. Cannot be <see langword="null"/>, empty, or white space.</param>
		/// <param name="value">The value of the parameter. A <see langword="null"/> value is converted to <see cref="DBNull.Value"/>.</param>
		/// <param name="type">The optional database type of the parameter. When <see langword="null"/>, the provider infers it from the value.</param>
		/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
		/// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space.</exception>
		public Param(
			string name,
			object? value,
			TDbType? type = null)
		{
			if (name is null) throw new ArgumentNullException(nameof(name));
			if (string.IsNullOrWhiteSpace(name))
				throw new ArgumentException(ParameterNameMessages.Blank, nameof(name));
			Contract.EndContractBlock();

			Name = name;
			Type = type;
			Value = value ?? DBNull.Value;
		}

		/// <summary>
		/// Initializes a new instance of the <see cref="Param"/> struct with a size, precision or scale.
		/// </summary>
		/// <param name="name">The name of the parameter. Cannot be <see langword="null"/>, empty, or white space.</param>
		/// <param name="value">The value of the parameter. A <see langword="null"/> value is converted to <see cref="DBNull.Value"/>.</param>
		/// <param name="type">The database type of the parameter.</param>
		/// <param name="size">The size in characters for text and in bytes for binary; -1 for max, 0 to leave it out.</param>
		/// <param name="precision">The precision of a decimal, or <see langword="null"/> to leave it out. Give it with <paramref name="scale"/>.</param>
		/// <param name="scale">The scale, or <see langword="null"/> to leave it out.</param>
		/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
		/// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space.</exception>
		/// <exception cref="ArgumentOutOfRangeException"><paramref name="size"/> is below -1.</exception>
		/// <exception cref="ParamException">A string or binary value is longer than <paramref name="size"/>.</exception>
		public Param(
			string name,
			object? value,
			TDbType type,
			int size,
			byte? precision = null,
			byte? scale = null)
			: this(name, value, type)
		{
			if (size < -1)
				throw new ArgumentOutOfRangeException(nameof(size), ParamTypeMessages.SizeBelowMax);
			if (ParamTypeRules.TooLong(value, size, out int length, out bool binary))
				throw new ParamException(ParamTypeMessages.LongerThanCallSize(name, length, size, binary), name, size, length);

			Size = size;
			_precision = precision.GetValueOrDefault();
			_scale = scale.GetValueOrDefault();
			_given = (byte)((precision.HasValue ? HasPrecision : 0) | (scale.HasValue ? HasScale : 0));
		}

		// Three bytes, not two byte? fields: with the size they fill the struct's padding, so an untyped parameter costs what it did.
		const byte HasPrecision = 1;
		const byte HasScale = 2;
		private readonly byte _precision;
		private readonly byte _scale;
		private readonly byte _given;

		// The same parameter under another name: the value, the types and the CLR type of the argument stay.
		private Param(in Param source, string name)
		{
			this = source;
			Name = name;
			Expression = null;
			FromObject = false;
		}

		/// <summary>
		/// Initializes a new instance for a parameter that is added without a name, with
		/// <c>AddParam(value)</c>, or from an <c>AddParams</c> object.
		/// </summary>
		/// <remarks>
		/// <paramref name="expression"/> is the text of the argument, whose real
		/// name is resolved when the command executes.
		/// Until then <see cref="Name"/> holds the last member of the
		/// expression as written, which is also the name used when the
		/// procedure's real names are not known.
		/// </remarks>
		/// <param name="name">The name of the parameter, as written until it is resolved.</param>
		/// <param name="value">The value of the parameter.</param>
		/// <param name="expression">The text of the argument, or <see langword="null"/> once the name is final.</param>
		/// <param name="fromObject">Whether the parameter is a member of an <c>AddParams</c> object.</param>
		/// <param name="clrType">The CLR type of the argument.</param>
		/// <param name="type">The database type, or <see langword="null"/> to let the provider infer it.</param>
		private Param(string name, object? value, string? expression, bool fromObject, Type? clrType, TDbType? type = null)
			: this(name, value, type)
		{
			Expression = expression;
			FromObject = fromObject;
			ClrType = clrType;
		}

		/// <summary>
		/// Makes a parameter whose name is derived from the argument
		/// <paramref name="expression"/>.
		/// </summary>
		/// <param name="name">The last member of the expression, as written.</param>
		/// <param name="expression">The text of the argument.</param>
		/// <param name="value">The value of the parameter.</param>
		/// <param name="clrType">The CLR type of the argument.</param>
		/// <returns>The parameter.</returns>
		internal static Param Derived(string name, string expression, object? value, Type clrType)
			=> new(name, value, expression, fromObject: false, clrType);

		/// <summary>
		/// Makes a parameter named by the caller whose argument has a static
		/// type.
		/// </summary>
		/// <remarks>
		/// A <c>NULL</c> value is then sent with that type
		/// (see <see cref="NullDbType"/>) instead of leaving the provider to
		/// guess one. An explicit database type still wins.
		/// </remarks>
		/// <param name="name">The name of the parameter.</param>
		/// <param name="value">The value of the parameter.</param>
		/// <param name="clrType">The CLR type of the argument.</param>
		/// <param name="type">The database type, or <see langword="null"/> to let the provider infer it.</param>
		/// <returns>The parameter.</returns>
		internal static Param Typed(string name, object? value, Type clrType, TDbType? type)
			=> new(name, value, expression: null, fromObject: false, clrType, type);

		/// <summary>
		/// Makes a parameter from a member of an object given to
		/// <c>AddParams(object)</c>.
		/// </summary>
		/// <remarks>
		/// Its expression is the member's name, and when the procedure's real
		/// names are known a member that none of them matches is simply not
		/// sent.
		/// </remarks>
		/// <param name="member">The name of the member.</param>
		/// <param name="value">The value of the member.</param>
		/// <param name="clrType">The type of the member.</param>
		/// <returns>The parameter.</returns>
		internal static Param OfObject(string member, object? value, Type clrType)
			=> new(member, value, member, fromObject: true, clrType);

		/// <summary>
		/// Makes the same parameter under its real name, keeping the CLR type of the argument.
		/// </summary>
		/// <param name="name">The real name.</param>
		/// <returns>The parameter under its real name.</returns>
		internal Param Resolved(string name)
			=> new(this, name);

		/// <summary>Puts the size, precision and scale that were given on the provider's parameter, after its type.</summary>
		internal void ApplyFacets(IDbDataParameter parameter)
		{
			if (Size != 0) parameter.Size = Size;

			// DbParameter's own setters of the interface's Precision and Scale do nothing: a provider that overrides the class's
			// members alone is reached through the class.
			if (parameter is DbParameter typed)
			{
				if (Precision is { } digits) typed.Precision = digits;
				if (Scale is { } places) typed.Scale = places;
				return;
			}

			if (Precision is { } precision) parameter.Precision = precision;
			if (Scale is { } scale) parameter.Scale = scale;
		}

		/// <summary>Gets the CLR type of the argument a derived parameter came from, so a <c>NULL</c> can be sent with a type.</summary>
		internal Type? ClrType { get; }

		/// <summary>Gets the database type to send a <c>NULL</c> derived parameter as when no type was given; <see langword="null"/> to let the provider infer.</summary>
		internal DbType? NullDbType => Value is DBNull && !Type.HasValue && ClrType is { } clr ? ClrDbTypes.From(clr) : null;

		/// <summary>Gets the argument expression a name is still to be resolved from, or <see langword="null"/> once the name is final.</summary>
		internal string? Expression { get; }

		/// <summary>Gets a value indicating whether this is a member of an object given to <c>AddParams</c>, which the procedure may not take.</summary>
		internal bool FromObject { get; }

		/// <summary>
		/// Gets the name of the parameter.
		/// </summary>
		/// <value>The name of the parameter.</value>
		public string Name { get; }

		/// <summary>
		/// Gets the value of the parameter. A <see langword="null"/> value is held as <see cref="DBNull.Value"/>.
		/// </summary>
		/// <value>The value of the parameter, never <see langword="null"/>.</value>
		public object? Value { get; }

		/// <summary>
		/// Gets the database type the caller gave, or <see langword="null"/> if the provider is to infer it from the value.
		/// </summary>
		/// <value>The database type of the parameter, or <see langword="null"/> if the provider is to infer it from the value.</value>
		/// <remarks>
		/// A NULL made by a typed <c>AddParam</c> overload reports <see langword="null"/> here and is still sent with the database type of its argument.
		/// </remarks>
		public TDbType? Type { get; }

		/// <summary>Gets the size the caller gave: -1 for max, 0 when none was given.</summary>
		/// <value>The size, or 0.</value>
		public int Size { get; }

		/// <summary>Gets the precision the caller gave, or <see langword="null"/>.</summary>
		/// <value>The precision, or <see langword="null"/>.</value>
		public byte? Precision
			=> (_given & HasPrecision) != 0 ? _precision : null;

		/// <summary>Gets the scale the caller gave, or <see langword="null"/>.</summary>
		/// <value>The scale, or <see langword="null"/>.</value>
		public byte? Scale
			=> (_given & HasScale) != 0 ? _scale : null;
	}
}
