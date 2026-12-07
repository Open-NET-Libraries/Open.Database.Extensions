using System.ComponentModel;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Open.Database.Extensions;

/// <summary>
/// The result of a call that always has something to give: the value, or the <see cref="Exception"/> that was thrown.
/// </summary>
/// <remarks>
/// <para>
/// It is a C# union of exactly two cases, so a <see langword="switch"/> with an arm for each is complete.
/// The terminals that can never find "no row" (<c>ToListAsync</c>, <c>CountAsync</c>, <c>ExecuteNonQueryAsync</c> and the rest) give one, and it converts to a <see cref="DbResult{T}"/> where that type is written.
/// A <see langword="default"/> value is a failure ("never assigned").
/// </para>
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <typeparam name="T">The type of the value.</typeparam>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="DbOption{T}"/>
[Union]
[JsonConverter(typeof(DbTryJsonConverter<>))]
[DebuggerDisplay("{ToString(),nq}")]
public readonly struct DbTry<T> : IUnion, IEquatable<DbTry<T>>, IResultShape<DbTry<T>, T>
{
	// The one field: the default of this type is the default of it, which is "never assigned".
	internal DbResult<T> Core { get; }

	/// <summary>
	/// Makes the value case by hand, for a test or a fallback.
	/// </summary>
	/// <param name="value">The value; a <see langword="null"/> is the value case holding <see langword="null"/>. A bare <see langword="null"/> where <typeparamref name="T"/> is <see cref="object"/> picks the exception constructor, which throws.</param>
	public DbTry(T value) => Core = new DbResult<T>(value);

	/// <summary>
	/// Makes the failure case.
	/// </summary>
	/// <param name="error">The exception that was thrown.</param>
	/// <exception cref="ArgumentNullException"><paramref name="error"/> is <see langword="null"/>: a failed result needs its exception.</exception>
	public DbTry(Exception error)
		=> Core = new DbResult<T>(error
			?? throw new ArgumentNullException(
				nameof(error), UnionMessages.TryFailureNeedsException));

	// A DbTry never holds "no row": what makes one from a core guarantees it.
	internal DbTry(DbResult<T> core)
	{
		Debug.Assert(!core.IsNone, "A DbTry was made from a result that is no row.");
		Core = core;
	}

	/// <summary>
	/// Gets whether this is the value case: a value, or a found NULL of a nullable <typeparamref name="T"/>.
	/// </summary>
	/// <value><see langword="true"/> for the value case; otherwise, <see langword="false"/>.</value>
	public bool IsSuccess => Core.IsSuccess;

	/// <summary>
	/// Gets whether this is the failure case: an exception that was thrown, or a result that was never assigned.
	/// </summary>
	/// <value><see langword="true"/> for a failure and for a <see langword="default"/> result; otherwise, <see langword="false"/>.</value>
	[MemberNotNullWhen(true, nameof(Error))]
	public bool IsFailure => Core.IsFailure;

	/// <summary>
	/// Gets the exception of a failure.
	/// </summary>
	/// <value>The exception that was thrown; a new "never assigned" exception on every read for a <see langword="default"/> result; <see langword="null"/> for a value.</value>
	public Exception? Error
		=> Core.IsUnassigned
			? new InvalidOperationException(UnionMessages.TryNeverAssigned)
			: Core.Error;

	/// <summary>
	/// For the C# union pattern: the value or the exception.
	/// </summary>
	/// <value>The current case as an object. Reading it boxes a value-type <typeparamref name="T"/>; a <see langword="switch"/> does not read it.</value>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public object? Value
		=> Core.IsUnassigned ? Error : Core.Value;

	/// <summary>
	/// For the C# union pattern: whether <see cref="Value"/> is not <see langword="null"/>.
	/// </summary>
	/// <value><see langword="false"/> only for a found NULL.</value>
	[EditorBrowsable(EditorBrowsableState.Never)]
	public bool HasValue => Core.HasValue;

	/// <summary>
	/// Gets the value when this is the value case.
	/// </summary>
	/// <param name="value">The value; unspecified when this method returns <see langword="false"/>.</param>
	/// <returns><see langword="true"/> for a value; <see langword="false"/> for a failure and a found NULL (for that, test <see cref="IsSuccess"/>).</returns>
	public bool TryGetValue([MaybeNullWhen(false)] out T value)
		=> Core.TryGetValue(out value);

	/// <summary>
	/// Gets the exception when this is the failure case.
	/// </summary>
	/// <param name="error">The exception; a new "never assigned" exception for a <see langword="default"/> result.</param>
	/// <returns><see langword="true"/> for a failure; otherwise, <see langword="false"/>.</returns>
	public bool TryGetValue([MaybeNullWhen(false)] out Exception error)
	{
		error = Error;
		return error is not null;
	}

	/// <summary>
	/// Describes the case of this result in words, for a person reading a log or a debugger.
	/// </summary>
	/// <returns>The type, then the case; for example <c>DbTry&lt;Int32&gt;: a value</c>. The text can change, so do not match it in code.</returns>
	public override string ToString()
		=> $"DbTry<{TypeNames.Of(typeof(T))}>: {Core.Describe()}";

	/// <summary>
	/// Tells whether another result is the same case with the same content.
	/// </summary>
	/// <param name="other">The result to compare with.</param>
	/// <returns><see langword="true"/> when both are the same case by the rule of <see cref="DbResult{T}.Equals(DbResult{T})"/>; otherwise, <see langword="false"/>.</returns>
	public bool Equals(DbTry<T> other)
		=> Core.Equals(other.Core);

	/// <inheritdoc cref="Equals(DbTry{T})"/>
	/// <param name="obj">The object to compare with; it is equal only when it is a <see cref="DbTry{T}"/> of the same type that <see cref="Equals(DbTry{T})"/> finds equal.</param>
	public override bool Equals(object? obj)
		=> obj is DbTry<T> other && Equals(other);

	/// <summary>
	/// Gets a hash code that agrees with <see cref="Equals(DbTry{T})"/>.
	/// </summary>
	/// <returns>A hash code of the case and of what it holds.</returns>
	public override int GetHashCode()
		=> Core.GetHashCode();

	/// <summary>
	/// Tells whether two results are equal.
	/// </summary>
	/// <param name="left">The first result.</param>
	/// <param name="right">The second result.</param>
	/// <returns><see langword="true"/> when <see cref="Equals(DbTry{T})"/> says they are equal.</returns>
	public static bool operator ==(DbTry<T> left, DbTry<T> right)
		=> left.Equals(right);

	/// <summary>
	/// Tells whether two results are not equal.
	/// </summary>
	/// <param name="left">The first result.</param>
	/// <param name="right">The second result.</param>
	/// <returns><see langword="true"/> when <see cref="Equals(DbTry{T})"/> says they are not equal.</returns>
	public static bool operator !=(DbTry<T> left, DbTry<T> right)
		=> !left.Equals(right);

	/// <summary>
	/// Widens to a <see cref="DbResult{T}"/>, which has all three cases and their operators.
	/// </summary>
	/// <param name="result">The result.</param>
	public static implicit operator DbResult<T>(DbTry<T> result)
		=> result.Core;

	DbResult<T> IResultShape<DbTry<T>, T>.Core => Core;

	static DbTry<T> IResultShape<DbTry<T>, T>.Wrap(DbResult<T> core) => new(core);

	static string IResultShape<DbTry<T>, T>.NeverAssignedMessage => UnionMessages.TryNeverAssigned;

}

/// <summary>
/// Refuses to write or read a <see cref="DbTry{T}"/> as JSON, so returning one from an endpoint by mistake is an error and not a silent answer.
/// </summary>
/// <typeparam name="T">The type of the result's value.</typeparam>
/// <remarks>
/// Switch on the result, or collapse it (<c>Catch</c>, <c>OrThrow</c>, <c>Match</c>), before it is returned.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
public sealed class DbTryJsonConverter<T> : JsonConverter<DbTry<T>>
{
	/// <summary>
	/// Always throws: a result is not data.
	/// </summary>
	/// <param name="reader">The reader.</param>
	/// <param name="typeToConvert">The type to read.</param>
	/// <param name="options">The serializer options.</param>
	/// <returns>Nothing: this always throws.</returns>
	/// <exception cref="NotSupportedException">Always: a DbTry cannot be read from JSON.</exception>
	public override DbTry<T> Read(
		ref Utf8JsonReader reader,
		Type typeToConvert,
		JsonSerializerOptions options)
		=> throw new NotSupportedException(UnionMessages.TryJson);

	/// <summary>
	/// Always throws: a result is not data.
	/// </summary>
	/// <param name="writer">The writer.</param>
	/// <param name="value">The result.</param>
	/// <param name="options">The serializer options.</param>
	/// <exception cref="NotSupportedException">Always: a DbTry cannot be written as JSON.</exception>
	public override void Write(
		Utf8JsonWriter writer,
		DbTry<T> value,
		JsonSerializerOptions options)
		=> throw new NotSupportedException(UnionMessages.TryJson);
}
