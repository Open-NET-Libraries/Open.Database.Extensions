using System.ComponentModel;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Open.Database.Extensions;

/// <summary>
/// The case of a <see cref="DbResult{T}"/> that says the call found no row.
/// </summary>
/// <remarks>
/// Make one with <c>new None()</c>; it converts to a <see cref="DbResult{T}"/> of any type.
/// A <see cref="None"/> is never the type of a result's value: <c>DbResult&lt;None&gt;</c> is refused by <c>.Try()</c> and <c>Then</c>; a result made by hand is not checked.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <seealso cref="DbResult{T}"/>
public readonly struct None;

/// <summary>
/// The result of a call made after <c>.Try()</c>: the value, <see cref="None"/> (no row), or the <see cref="Exception"/> that was thrown.
/// </summary>
/// <remarks>
/// <para>
/// A <see cref="DbResult{T}"/> is a C# union of exactly three cases, so a <see langword="switch"/> with an arm for each is complete, and the compiler says when one is missing.
/// After <c>.Try()</c>, a call gives a case instead of throwing what the database or the mapping threw.
/// It still throws, at the call, for a <see langword="null"/> argument, a <see langword="default"/> stage and a type the package refuses; what returns a plain value (<c>OrDefault</c>, <c>OrNull</c>, <c>Or</c>, <c>OrThrow</c> and the two-handler <c>Match</c>) can throw a failure.
/// The cancellation of the terminal's token always throws and is never a case, which is why a <see langword="switch"/> with three arms is complete.
/// </para>
/// <para>
/// A <see langword="default"/> result is a failure ("never assigned"), never <see cref="None"/>.
/// A nullable <typeparamref name="T"/> that was read as NULL is the value case holding <see langword="null"/>: <see cref="IsSuccess"/> is <see langword="true"/> and a <see langword="switch"/> reaches its <see langword="null"/> arm.
/// </para>
/// <para>
/// <typeparamref name="T"/> must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>, since a result could not tell those from its other cases.
/// <c>.Try()</c> and <c>Then</c> throw <see cref="NotSupportedException"/> for them; a result made by hand with <c>new DbResult&lt;object&gt;(...)</c> is not checked.
/// A result is not data: writing or reading one as JSON throws <see cref="NotSupportedException"/>.
/// </para>
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <typeparam name="T">The type of the value.</typeparam>
/// <example>
/// <code language="csharp">
/// IResult answer = await posts.ById(id)
///     .Try().SingleAsync(ct) switch
///     {
///         Post post => Results.Ok(post),
///         None => Results.NotFound(),
///         Exception => Results.Problem(),
///     };
/// </code>
/// </example>
/// <seealso cref="TryExtensions"/>
/// <seealso cref="DbResultExtensions"/>
[Union]
[JsonConverter(typeof(DbResultJsonConverter<>))]
[DebuggerDisplay("{ToString(),nq}")]
public readonly struct DbResult<T> : IUnion, IEquatable<DbResult<T>>, IResultShape<DbResult<T>, T>
{
	// The case a result holds. Unassigned is first, so a default result is one that was never assigned.
	enum State : byte
	{
		Unassigned,
		Success,
		None,
		Failed,
	}

	readonly T? _value;
	readonly Exception? _error;
	readonly State _state;

	/// <summary>
	/// Makes the value case by hand, for a test or a fallback; a call after <c>.Try()</c> makes its own.
	/// </summary>
	/// <param name="value">The value; a <see langword="null"/> is the value case holding <see langword="null"/>, a found NULL, even where <typeparamref name="T"/> is not a nullable type. A bare <see langword="null"/> where <typeparamref name="T"/> is <see cref="object"/> picks the exception constructor, which throws.</param>
	public DbResult(T value)
	{
		_value = value;
		_state = State.Success;
	}

	/// <summary>
	/// Makes the no-row case.
	/// </summary>
	/// <param name="none">Pass <c>new None()</c>; it carries nothing.</param>
	[SuppressMessage("Style", "IDE0060:Remove unused parameter", Justification = "A union has one constructor for each of its case types, and None carries nothing.")]
	[SuppressMessage("Roslynator", "RCS1163:Unused parameter")]
	public DbResult(None none) => _state = State.None;

	/// <summary>
	/// Makes the failure case.
	/// </summary>
	/// <param name="error">The exception that was thrown.</param>
	/// <exception cref="ArgumentNullException"><paramref name="error"/> is <see langword="null"/>: a failed result needs its exception; pass <c>new None()</c> for no row.</exception>
	public DbResult(Exception error)
	{
		_error = error
			?? throw new ArgumentNullException(
				nameof(error), UnionMessages.FailureNeedsException);
		_state = State.Failed;
	}

	/// <summary>
	/// Gets whether this is the value case: a value, or a found NULL of a nullable <typeparamref name="T"/>.
	/// </summary>
	/// <value><see langword="true"/> for the value case; otherwise, <see langword="false"/>.</value>
	public bool IsSuccess => _state == State.Success;

	/// <summary>
	/// Gets whether this is the no-row case.
	/// </summary>
	/// <value><see langword="true"/> for <see cref="None"/>; otherwise, <see langword="false"/>.</value>
	public bool IsNone => _state == State.None;

	// A result that was never assigned: a failure, but one that is a defect in the caller's code, so Catch does not recover it.
	internal bool IsUnassigned => _state == State.Unassigned;

	/// <summary>
	/// Gets whether this is the failure case: an exception that was thrown, or a result that was never assigned.
	/// </summary>
	/// <value><see langword="true"/> for a failure and for a <see langword="default"/> result; otherwise, <see langword="false"/>.</value>
	[MemberNotNullWhen(true, nameof(Error))]
	public bool IsFailure => _state is State.Failed or State.Unassigned;

	/// <summary>
	/// Gets the exception of a failure.
	/// </summary>
	/// <value>The exception that was thrown; a new "never assigned" exception on every read for a <see langword="default"/> result; <see langword="null"/> for a value or <see cref="None"/>.</value>
	public Exception? Error
		=> _state switch
		{
			State.Failed => _error,
			State.Unassigned => new InvalidOperationException(UnionMessages.NeverAssigned),
			_ => null,
		};

	// default(T) is null only for a reference type or a Nullable<>, and the JIT folds it, so a non-nullable value type is never boxed for the test (not even at Tier 0).
	static bool IsNull(T? value) => default(T) is null && value is null;

	DbResult<T> IResultShape<DbResult<T>, T>.Core => this;

	static DbResult<T> IResultShape<DbResult<T>, T>.Wrap(DbResult<T> core) => core;

	static string IResultShape<DbResult<T>, T>.NeverAssignedMessage => UnionMessages.NeverAssigned;

	// The value of the value case, which can be a found NULL.
	internal T GetValue()
		=> _value!;

	// What this result becomes when its value is not used: no row stays no row, a failure stays the failure, and a result that was never assigned stays that.
	internal DbResult<U> Forward<U>()
		=> _state switch
		{
			State.None => new DbResult<U>(new None()),
			State.Failed => new DbResult<U>(_error!),
			_ => default,
		};

	/// <summary>
	/// For the C# union pattern: the value, <see cref="None"/> or the exception.
	/// </summary>
	/// <value>The current case as an object. Reading it boxes a value-type <typeparamref name="T"/>; a <see langword="switch"/> does not read it.</value>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public object? Value
		=> _state switch
		{
			State.Success => _value,
			State.None => default(None),
			State.Failed => _error,
			_ => new InvalidOperationException(UnionMessages.NeverAssigned),
		};

	/// <summary>
	/// For the C# union pattern: whether <see cref="Value"/> is not <see langword="null"/>.
	/// </summary>
	/// <value><see langword="false"/> only for a found NULL; it is <see langword="true"/> for <see cref="None"/> and for a failure.</value>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public bool HasValue => _state != State.Success || !IsNull(_value);

	/// <summary>
	/// Describes the case of this result in words, for a person reading a log, a debugger or the message of an exception.
	/// </summary>
	/// <returns>The type, then the case: a value, a found NULL, no row, or a failure with the type of its exception; for example <c>DbResult&lt;Post&gt;: no row</c>.</returns>
	/// <remarks>
	/// It names the case and the types only: it never reads the value or the message of an exception. The text is for people and can change, so do not match it in code.
	/// A <see langword="switch"/> over a result whose arms do not match it, which happens for a found NULL with no <see langword="null"/> arm, throws a <see cref="SwitchExpressionException"/> whose message carries this text.
	/// </remarks>
	public override string ToString()
		=> $"DbResult<{TypeNames.Of(typeof(T))}>: {Describe()}";

	internal string Describe()
		=> _state switch
		{
			State.Success => IsNull(_value) ? UnionMessages.FoundNull : "a value",
			State.None => "no row",
			State.Failed => $"a failure ({_error!.GetType().Name})",
			_ => "a failure (never assigned)",
		};
	/// <summary>
	/// Tells whether another result is the same case with the same content.
	/// </summary>
	/// <param name="other">The result to compare with.</param>
	/// <returns><see langword="true"/> when both are the value case and the values are equal by their own equality (two found NULLs are equal), both are no row, both are the same exception object, or both were never assigned; otherwise, <see langword="false"/>.</returns>
	/// <remarks>A failure equals another only when it holds the same exception object: two exceptions with equal messages are not equal. A value type is compared without boxing.</remarks>
	public bool Equals(DbResult<T> other)
		=> _state == other._state
		&& _state switch
		{
			State.Success => EqualityComparer<T>.Default.Equals(_value!, other._value!),
			State.Failed => ReferenceEquals(_error, other._error),
			_ => true,
		};

	/// <inheritdoc cref="Equals(DbResult{T})"/>
	/// <param name="obj">The object to compare with; it is equal only when it is a <see cref="DbResult{T}"/> of the same type that <see cref="Equals(DbResult{T})"/> finds equal.</param>
	public override bool Equals(object? obj)
		=> obj is DbResult<T> other && Equals(other);

	/// <summary>
	/// Gets a hash code that agrees with <see cref="Equals(DbResult{T})"/>.
	/// </summary>
	/// <returns>A hash code of the case and of the value or the exception.</returns>
	public override int GetHashCode()
		=> _state switch
		{
			State.Success => HashCode.Combine((byte)_state, _value is null ? 0 : EqualityComparer<T>.Default.GetHashCode(_value)),
			State.Failed => HashCode.Combine((byte)_state, RuntimeHelpers.GetHashCode(_error)),
			_ => (int)_state,
		};

	/// <summary>
	/// Tells whether two results are equal.
	/// </summary>
	/// <param name="left">The first result.</param>
	/// <param name="right">The second result.</param>
	/// <returns><see langword="true"/> when <see cref="Equals(DbResult{T})"/> says they are equal.</returns>
	public static bool operator ==(DbResult<T> left, DbResult<T> right)
		=> left.Equals(right);

	/// <summary>
	/// Tells whether two results are not equal.
	/// </summary>
	/// <param name="left">The first result.</param>
	/// <param name="right">The second result.</param>
	/// <returns><see langword="true"/> when <see cref="Equals(DbResult{T})"/> says they are not equal.</returns>
	public static bool operator !=(DbResult<T> left, DbResult<T> right)
		=> !left.Equals(right);
	/// <summary>
	/// Gets the value when this is the value case.
	/// </summary>
	/// <param name="value">The value; unspecified when this method returns <see langword="false"/>.</param>
	/// <returns><see langword="true"/> for a value; <see langword="false"/> for <see cref="None"/>, a failure, and a found NULL (for that, test <see cref="IsSuccess"/>).</returns>
	/// <seealso cref="TryGetValue(out None)"/>
	/// <seealso cref="TryGetValue(out Exception)"/>
	public bool TryGetValue([MaybeNullWhen(false)] out T value)
	{
		value = _value;
		return _state == State.Success && !IsNull(_value);
	}

	/// <summary>
	/// Tells whether this is the no-row case.
	/// </summary>
	/// <param name="none">The case.</param>
	/// <returns><see langword="true"/> for <see cref="None"/>; otherwise, <see langword="false"/>.</returns>
	/// <seealso cref="IsNone"/>
	/// <seealso cref="TryGetValue(out T)"/>
	/// <seealso cref="TryGetValue(out Exception)"/>
	public bool TryGetValue(out None none)
	{
		none = default;
		return _state == State.None;
	}

	/// <summary>
	/// Gets the exception when this is the failure case.
	/// </summary>
	/// <param name="error">The exception; a new "never assigned" exception for a <see langword="default"/> result.</param>
	/// <returns><see langword="true"/> for a failure; otherwise, <see langword="false"/>.</returns>
	/// <seealso cref="IsFailure"/>
	/// <seealso cref="Error"/>
	/// <seealso cref="TryGetValue(out T)"/>
	/// <seealso cref="TryGetValue(out None)"/>
	public bool TryGetValue([MaybeNullWhen(false)] out Exception error)
	{
		error = Error;
		return error is not null;
	}
}

/// <summary>
/// Refuses to write or read a <see cref="DbResult{T}"/> as JSON, so returning one from an endpoint by mistake is an error and not a silent answer.
/// </summary>
/// <typeparam name="T">The type of the result's value.</typeparam>
/// <remarks>
/// Switch on the result, or collapse it (<c>OrDefault</c>, <c>Or</c>, <c>OrThrow</c>, <c>Match</c>), before it is returned.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// // Throws NotSupportedException when it is serialized as JSON:
/// // return await posts.ById(id).Try().SingleAsync(ct);
/// // Collapse it first:
/// Post? post = await posts.ById(id).Try().SingleAsync(ct).OrDefault();
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
public sealed class DbResultJsonConverter<T> : JsonConverter<DbResult<T>>
{
	/// <summary>
	/// Always throws: a result is not data.
	/// </summary>
	/// <param name="reader">The reader.</param>
	/// <param name="typeToConvert">The type to read.</param>
	/// <param name="options">The serializer options.</param>
	/// <returns>Nothing: this always throws.</returns>
	/// <exception cref="NotSupportedException">Always: a DbResult cannot be read from JSON.</exception>
	public override DbResult<T> Read(
		ref Utf8JsonReader reader,
		Type typeToConvert,
		JsonSerializerOptions options)
		=> throw new NotSupportedException(UnionMessages.Json);

	/// <summary>
	/// Always throws: a result is not data.
	/// </summary>
	/// <param name="writer">The writer.</param>
	/// <param name="value">The result.</param>
	/// <param name="options">The serializer options.</param>
	/// <exception cref="NotSupportedException">Always: a DbResult cannot be written as JSON.</exception>
	public override void Write(
		Utf8JsonWriter writer,
		DbResult<T> value,
		JsonSerializerOptions options)
		=> throw new NotSupportedException(UnionMessages.Json);
}
