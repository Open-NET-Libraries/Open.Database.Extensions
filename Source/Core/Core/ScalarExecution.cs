using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions.Core;

/// <summary>
/// Runs a command for its scalar, asynchronously.
/// </summary>
/// <remarks>
/// SqlClient's <c>ExecuteScalarAsync</c> allocates a chain of tasks. Reading the same value through a reader allocates less.
/// Internal for the Unions package.
/// </remarks>
internal static class ScalarExecution
{
	const string SqlCommandTypeName = "Microsoft.Data.SqlClient.SqlCommand";

	// From this version SqlClient's ExecuteScalarAsync reads the response to its end, so an error raised after the value is thrown.
	// Reading through a reader does the same, which on an earlier version would throw what that version ignores.
	const int FirstSqlClientMajor = 7;

	// One entry for each command type that is run, and none outlives its type.
	static readonly ConditionalWeakTable<Type, StrongBox<bool>> CommandTypes = new();

	static readonly ConditionalWeakTable<Type, StrongBox<bool>>.CreateValueCallback Inspect
		= static type => new(IsReadWithReader(type.FullName, type.Assembly.GetName().Version));

	/// <summary>
	/// Gives what <see cref="DbCommand.ExecuteScalarAsync(CancellationToken)"/> gives and throws what it throws.
	/// </summary>
	/// <param name="command">The command to run.</param>
	/// <param name="cancellationToken">The token of the call.</param>
	/// <returns>A task whose result is the first column of the first row, or <see langword="null"/> when there is none.</returns>
	public static Task<object?> ExecuteAsync(DbCommand command, CancellationToken cancellationToken)
		=> CommandTypes.GetValue(command.GetType(), Inspect).Value
			? ReadAsync(command, cancellationToken)
			: command.ExecuteScalarAsync(cancellationToken);

	/// <summary>
	/// Tells whether the commands of a type are run with a reader.
	/// </summary>
	/// <param name="typeName">The full name of the command type. Core references no provider, so the name is what it has.</param>
	/// <param name="assemblyVersion">The version of the assembly that declares the type.</param>
	/// <returns><see langword="true"/> for the command of Microsoft.Data.SqlClient 7 or later.</returns>
	public static bool IsReadWithReader(string? typeName, Version? assemblyVersion)
		=> string.Equals(typeName, SqlCommandTypeName, StringComparison.Ordinal)
			&& assemblyVersion?.Major >= FirstSqlClientMajor;

	/// <summary>
	/// Runs the command with a reader, in the steps of SqlClient's <c>ExecuteScalarAsync</c>:
	/// the first row of the first result, then past every other result, then the disposal of the reader.
	/// </summary>
	/// <inheritdoc cref="ExecuteAsync"/>
	public static async Task<object?> ReadAsync(DbCommand command, CancellationToken cancellationToken)
	{
		// Disposed synchronously, as SqlClient does: netstandard2.0 has nothing else, and nothing is left to read by then.
#pragma warning disable RCS1261 // Resource can be disposed asynchronously
		using DbDataReader reader = await command
			.ExecuteReaderAsync(cancellationToken)
			.ConfigureAwait(false);
#pragma warning restore RCS1261

		object? value = null;
		// A value the provider cannot give is thrown after the rest is read: an error found there is thrown instead.
		ExceptionDispatchInfo? unreadable = null;
		if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
			&& reader.FieldCount > 0)
		{
			try
			{
				value = reader.GetValue(0);
			}
			catch (Exception ex)
			{
				unreadable = ExceptionDispatchInfo.Capture(ex);
			}
		}

		// An error raised after the value arrives here.
		while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
		{
		}

		unreadable?.Throw();
		return value;
	}
}
