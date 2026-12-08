namespace Open.Database.Extensions;

/// <summary>
/// The exception that is thrown when a parameter cannot be sent as it was typed: a value longer than its size,
/// a <c>ParamType</c> name the procedure does not declare, or a provider's type that the command's parameter cannot take.
/// </summary>
/// <remarks>
/// It is an <see cref="InvalidOperationException"/>, and it is thrown before anything is sent to the database.
/// </remarks>
/// <param name="message">The error message.</param>
/// <param name="parameterName">The name of the parameter.</param>
/// <param name="size">The size stated or declared, when a value was too long.</param>
/// <param name="length">The length of the value, when a value was too long.</param>
[SuppressMessage("Roslynator", AnalyzerIds.RCS1194)]
public sealed class ParamException(
	string message,
	string parameterName,
	int? size = null,
	int? length = null)
	: InvalidOperationException(message)
{
	/// <summary>
	/// Gets the name of the parameter.
	/// </summary>
	/// <value>The name of the parameter.</value>
	public string ParameterName { get; } = parameterName;

	/// <summary>
	/// Gets the size stated or declared, when a value was too long.
	/// </summary>
	/// <value>The size in characters for text and in bytes for binary, or <see langword="null"/> when no value was too long.</value>
	public int? Size { get; } = size;

	/// <summary>
	/// Gets the length of the value, when a value was too long.
	/// </summary>
	/// <value>The length in characters for text and in bytes for binary, or <see langword="null"/> when no value was too long.</value>
	public int? Length { get; } = length;
}
