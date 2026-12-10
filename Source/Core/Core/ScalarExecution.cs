using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions.Core;

/// <summary>
/// Runs a command for its scalar, asynchronously.
/// </summary>
/// <remarks>
/// Some providers' <c>ExecuteScalarAsync</c> allocates more than reading the same value through a reader does. A provider package that
/// knows this registers its command type with <see cref="CommandSwitches.ScalarThroughReader"/>; every other command runs its own
/// <c>ExecuteScalarAsync</c>. Internal for the Unions package.
/// </remarks>
internal static class ScalarExecution
{
	/// <summary>
	/// Gives what <see cref="DbCommand.ExecuteScalarAsync(CancellationToken)"/> gives and throws what it throws.
	/// </summary>
	/// <param name="command">The command to run.</param>
	/// <param name="cancellationToken">The token of the call.</param>
	/// <returns>A task whose result is the first column of the first row, or <see langword="null"/> when there is none.</returns>
	public static Task<object?> ExecuteAsync(DbCommand command, CancellationToken cancellationToken)
		=> ProviderCommands.Has(command.GetType(), CommandSwitches.ScalarThroughReader)
			? ReadAsync(command, cancellationToken)
			: command.ExecuteScalarAsync(cancellationToken);

	/// <summary>
	/// Runs the command with a reader, in the steps of SqlClient's <c>ExecuteScalarAsync</c>:
	/// the first row of the first result, then past every other result, then the disposal of the reader.
	/// </summary>
	/// <inheritdoc cref="ExecuteAsync"/>
	public static async Task<object?> ReadAsync(DbCommand command, CancellationToken cancellationToken)
	{
		// A plain using on every target, on purpose. Only SqlCommand is registered to come here (ScalarThroughReader), and SqlDataReader (8.0.0)
		// does not override DisposeAsync: await using would run the same synchronous Dispose, and add 48 bytes to each call that has to wait
		// (measured on .NET 10 and 11). ScalarExecutionTests fails if this allocates more than the same steps written by hand with a plain using
		// (AScalarThatWaitsAllocatesNoMoreThanByHand), or if SqlDataReader gets a DisposeAsync of its own (SqlDataReaderHasNoDisposeAsyncOfItsOwn).
#pragma warning disable RCS1261 // Resource can be disposed asynchronously
		// ReSharper disable once UseAwaitUsing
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
