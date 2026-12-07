using System.ComponentModel;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Open.Database.Extensions;

/// <summary>
/// A result that cannot be a failure: the value, or <see cref="None"/>. A catch-all <c>Catch</c> gives one.
/// </summary>
/// <remarks>
/// <para>
/// It is a C# union of exactly two cases, so a <see langword="switch"/> with an arm for each is complete.
/// It converts to a <see cref="DbResult{T}"/> where that type is written.
/// </para>
/// <para>
/// A <see langword="default"/> value was never assigned: it has no case that could say so, so reading it throws <see cref="InvalidOperationException"/>.
/// Widened to a <see cref="DbResult{T}"/>, the same value is a failure that can be read.
/// </para>
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <typeparam name="T">The type of the value.</typeparam>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="DbTry{T}"/>
[Union]
[JsonConverter(typeof(DbOptionJsonConverter<>))]
[DebuggerDisplay("{ToString(),nq}")]
public readonly struct DbOption<T> : IUnion, IEquatable<DbOption<T>>, IResultShape<DbOption<T>, T>
{
	// The one field: the default of this type is the default of it, which is "never assigned".
	internal DbResult<T> Core { get; }

	/// <summary>
	/// Makes the value case by hand, for a test or a fallback.
	/// </summary>
	/// <param name="value">The value; a <see langword="null"/> is the value case holding <see langword="null"/>.</param>
	public DbOption(T value) => Core = new DbResult<T>(value);

	/// <summary>
	/// Makes the no-row case.
	/// </summary>
	/// <param name="none">Pass <c>new None()</c>; it carries nothing.</param>
	public DbOption(None none) => Core = new DbResult<T>(none);

	// A DbOption never holds a failure: what makes one from a core guarantees it.
	internal DbOption(DbResult<T> core)
	{
		Debug.Assert(core.IsUnassigned || !core.IsFailure, "A DbOption was made from a failed result.");
		Core = core;
	}

	// The core of a result that was assigned: there is no case that could report one that was not.
	DbResult<T> Assigned
		=> Core.IsUnassigned
			? throw new InvalidOperationException(UnionMessages.OptionNeverAssigned)
			: Core;

	/// <summary>
	/// Gets whether this is the value case: a value, or a found NULL of a nullable <typeparamref name="T"/>.
	/// </summary>
	/// <value><see langword="true"/> for the value case; otherwise, <see langword="false"/>.</value>
	public bool IsSuccess => Core.IsSuccess;

	/// <summary>
	/// Gets whether this is the no-row case.
	/// </summary>
	/// <value><see langword="true"/> for <see cref="None"/>; otherwise, <see langword="false"/>.</value>
	public bool IsNone => Core.IsNone;

	/// <summary>
	/// For the C# union pattern: the value or <see cref="None"/>.
	/// </summary>
	/// <value>The current case as an object. Reading it boxes a value-type <typeparamref name="T"/>; a <see langword="switch"/> does not read it.</value>
	/// <exception cref="InvalidOperationException">The result was never assigned.</exception>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public object? Value => Assigned.Value;

	/// <summary>
	/// For the C# union pattern: whether <see cref="Value"/> is not <see langword="null"/>.
	/// </summary>
	/// <value><see langword="false"/> only for a found NULL.</value>
	/// <exception cref="InvalidOperationException">The result was never assigned.</exception>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public bool HasValue => Assigned.HasValue;

	/// <summary>
	/// Gets the value when this is the value case.
	/// </summary>
	/// <param name="value">The value; unspecified when this method returns <see langword="false"/>.</param>
	/// <returns><see langword="true"/> for a value; <see langword="false"/> for <see cref="None"/> and a found NULL (for that, test <see cref="IsSuccess"/>).</returns>
	/// <exception cref="InvalidOperationException">The result was never assigned.</exception>
	public bool TryGetValue([MaybeNullWhen(false)] out T value)
		=> Assigned.TryGetValue(out value);

	/// <summary>
	/// Tells whether this is the no-row case.
	/// </summary>
	/// <param name="none">The case.</param>
	/// <returns><see langword="true"/> for <see cref="None"/>; otherwise, <see langword="false"/>.</returns>
	/// <exception cref="InvalidOperationException">The result was never assigned.</exception>
	public bool TryGetValue(out None none)
		=> Assigned.TryGetValue(out none);

	/// <summary>
	/// Describes the case of this result in words, for a person reading a log or a debugger. It never throws.
	/// </summary>
	/// <returns>The type, then the case; for example <c>DbOption&lt;Post&gt;: no row</c>. The text can change, so do not match it in code.</returns>
	public override string ToString()
		=> $"DbOption<{TypeNames.Of(typeof(T))}>: {(Core.IsUnassigned ? "never assigned" : Core.Describe())}";

	/// <summary>
	/// Tells whether another result is the same case with the same content.
	/// </summary>
	/// <param name="other">The result to compare with.</param>
	/// <returns><see langword="true"/> when both are the same case by the rule of <see cref="DbResult{T}.Equals(DbResult{T})"/>; otherwise, <see langword="false"/>.</returns>
	public bool Equals(DbOption<T> other)
		=> Core.Equals(other.Core);

	/// <inheritdoc cref="Equals(DbOption{T})"/>
	/// <param name="obj">The object to compare with; it is equal only when it is a <see cref="DbOption{T}"/> of the same type that <see cref="Equals(DbOption{T})"/> finds equal.</param>
	public override bool Equals(object? obj)
		=> obj is DbOption<T> other && Equals(other);

	/// <summary>
	/// Gets a hash code that agrees with <see cref="Equals(DbOption{T})"/>.
	/// </summary>
	/// <returns>A hash code of the case and of what it holds.</returns>
	public override int GetHashCode()
		=> Core.GetHashCode();

	/// <summary>
	/// Tells whether two results are equal.
	/// </summary>
	/// <param name="left">The first result.</param>
	/// <param name="right">The second result.</param>
	/// <returns><see langword="true"/> when <see cref="Equals(DbOption{T})"/> says they are equal.</returns>
	public static bool operator ==(DbOption<T> left, DbOption<T> right)
		=> left.Equals(right);

	/// <summary>
	/// Tells whether two results are not equal.
	/// </summary>
	/// <param name="left">The first result.</param>
	/// <param name="right">The second result.</param>
	/// <returns><see langword="true"/> when <see cref="Equals(DbOption{T})"/> says they are not equal.</returns>
	public static bool operator !=(DbOption<T> left, DbOption<T> right)
		=> !left.Equals(right);

	/// <summary>
	/// Widens to a <see cref="DbResult{T}"/>, which has all three cases and their operators.
	/// </summary>
	/// <param name="result">The result.</param>
	public static implicit operator DbResult<T>(DbOption<T> result)
		=> result.Core;

	DbResult<T> IResultShape<DbOption<T>, T>.Core => Core;

	static DbOption<T> IResultShape<DbOption<T>, T>.Wrap(DbResult<T> core) => new(core);

	static string IResultShape<DbOption<T>, T>.NeverAssignedMessage => UnionMessages.OptionNeverAssigned;

}

/// <summary>
/// Refuses to write or read a <see cref="DbOption{T}"/> as JSON, so returning one from an endpoint by mistake is an error and not a silent answer.
/// </summary>
/// <typeparam name="T">The type of the result's value.</typeparam>
/// <remarks>
/// Switch on the result, or collapse it (<c>OrDefault</c>, <c>Or</c>, <c>OrThrow</c>, <c>Match</c>), before it is returned.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
public sealed class DbOptionJsonConverter<T> : JsonConverter<DbOption<T>>
{
	/// <summary>
	/// Always throws: a result is not data.
	/// </summary>
	/// <param name="reader">The reader.</param>
	/// <param name="typeToConvert">The type to read.</param>
	/// <param name="options">The serializer options.</param>
	/// <returns>Nothing: this always throws.</returns>
	/// <exception cref="NotSupportedException">Always: a DbOption cannot be read from JSON.</exception>
	public override DbOption<T> Read(
		ref Utf8JsonReader reader,
		Type typeToConvert,
		JsonSerializerOptions options)
		=> throw new NotSupportedException(UnionMessages.OptionJson);

	/// <summary>
	/// Always throws: a result is not data.
	/// </summary>
	/// <param name="writer">The writer.</param>
	/// <param name="value">The result.</param>
	/// <param name="options">The serializer options.</param>
	/// <exception cref="NotSupportedException">Always: a DbOption cannot be written as JSON.</exception>
	public override void Write(
		Utf8JsonWriter writer,
		DbOption<T> value,
		JsonSerializerOptions options)
		=> throw new NotSupportedException(UnionMessages.OptionJson);
}
