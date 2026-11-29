namespace Open.Database.Extensions.Core;

// A reader that is closed before its rows were read makes some providers read the rest of them off the wire and throw them away
// (SQL Server's does: a close with unread rows costs about the time it takes to send them). On SQL Server, cancelling the command first makes it discard them instead.
//
// THE RULE is ownership. A command the library made (a DbQuery, an expressive command) is cancelled at once by an early stop,
// one that may leave rows unread: First and Any once they have their row, a take at its limit, a stream that is broken, disposed, stalled or canceled,
// and a read that ends in an exception (Single finding two rows included). A result seen to end is not canceled.
// A command or a reader of the caller's is never canceled.
// The terminals and loops cancel at their stop (RowReader); the executors that make their command hand it out (ILibraryCommandExecutor)
// and cancel it when their transform throws, which is how a stopped stream reaches it: the stream cancels its token, and the read throws.
//
// Reading through the later result sets is skipped only where the command was cancelled. Otherwise a later statement's failure still surfaces.
internal static class ReaderAbandon
{
	/// <summary>
	/// Cancels a command the library made, whose reader is being left before its end.
	/// </summary>
	/// <param name="command">The library's command, or <see langword="null"/> when there is none to cancel.</param>
	/// <returns><see langword="true"/> if the command was cancelled; otherwise, <see langword="false"/>.</returns>
	/// <remarks>
	/// <para>
	/// A command inside a transaction is left alone: the caller goes on to use the transaction, and a cancel can end it
	/// (SQL Server rolls it back when <c>XACT_ABORT</c> is on). A command with an output or return parameter is left alone too:
	/// those values arrive when the result is read to its end and closed. Either way the unread rows are drained.
	/// </para>
	/// <para>
	/// Nothing is thrown from here: a provider that cannot cancel, or a command that is already finished, closes the reader the usual way.
	/// </para>
	/// </remarks>
	public static bool Cancel(IDbCommand? command)
	{
		if (command is null) return false;

		try
		{
			if (command.Transaction is not null) return false;

			IDataParameterCollection parameters = command.Parameters;
			for (int i = 0; i < parameters.Count; i++)
			{
				if (parameters[i] is IDataParameter { Direction: not ParameterDirection.Input }) return false;
			}

			command.Cancel();
			return true;
		}
		catch (Exception)
		{
			// The reader is closed the usual way.
			return false;
		}
	}

	/// <summary>
	/// Cancels the command and closes its reader, for a read that has what it asked for.
	/// </summary>
	/// <param name="command">The library's command, or <see langword="null"/>.</param>
	/// <param name="reader">The reader.</param>
	// The closed reader is how the read-through learns that there is nothing to read through: NextResult on a cancelled command would fail.
	// A command that was not cancelled leaves its reader open, and it is read through as before.
	public static void CancelAndClose(IDbCommand? command, IDataReader reader)
	{
		if (Cancel(command)) reader.Close();
	}
}

/// <summary>
/// An executor that makes the command it runs, and hands it to the reader function,
/// so that a terminal that stops early can cancel it.
/// </summary>
/// <remarks>
/// A view over a caller's command, reader or table does not implement it, nor does a caller's own
/// <see cref="IExecuteReader"/>: nothing of the caller's is canceled.
/// </remarks>
internal interface ILibraryCommandExecutor
{
	/// <summary>Executes the command and passes the reader and the command to <paramref name="transform"/>.</summary>
	TResult ExecuteReader<TState, TResult>(
		TState state,
		Func<IDataReader, IDbCommand?, TState, TResult> transform,
		CommandBehavior behavior);

	/// <summary>The asynchronous form; <paramref name="cancellationToken"/> governs the whole call.</summary>
	ValueTask<TResult> ExecuteReaderAsync<TState, TResult>(
		TState state,
		Func<IDataReader, IDbCommand?, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken);
}
