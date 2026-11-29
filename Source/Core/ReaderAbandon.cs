using System.Diagnostics;

namespace Open.Database.Extensions.Core;

// A reader that is closed before its rows were read makes some providers read the rest of them off the wire and throw them away
// (SQL Server's does: a close with unread rows costs about the time it takes to send them). Cancelling the command first makes it discard them instead.
//
// THE RULE is the flag. Nothing is canceled unless the query opted in with CancelOnEarlyStop(); that opt-in is the consent,
// so a command of the caller's is canceled too. Without the flag no instance of this class exists and every read ends in the plain ADO.NET close.
//
// One instance serves one execution:
// - made by the terminal, on the thread that called it (see MappedQueryCore); a read that runs on another thread (StallStream, ChunkProducer)
//   makes it before it goes there;
// - armed by the executor with the command, before ExecuteReader, once the guards pass (Arm). An executor that has no command to hand out refuses (NoCommand);
// - told by the read loops (RowReader) to cancel at a stop that may leave rows unread, and by the core when the read ends in an exception;
// - disarmed when the read is over (EndRead), so a result seen to its end is never canceled.
//
// Reading through the later result sets is skipped only where Cancel returned normally.
/// <summary>
/// The one execution of a query that opted in to cancel its command on an early stop.
/// </summary>
internal sealed class ReaderAbandon
{
	const string Option = "CancelOnEarlyStop()";

	// Read when this is made: a TransactionScope without async flow is not seen after an await or on another thread.
	readonly bool _ambient = System.Transactions.Transaction.Current is not null;

	// The command while it may be canceled: from Arm to the cancel or the end of the read.
	IDbCommand? _command;

	/// <summary>
	/// Gets a value that indicates whether the command was canceled.
	/// </summary>
	/// <value><see langword="true"/> if <c>Cancel</c> returned normally; otherwise, <see langword="false"/>.</value>
	public bool Canceled { get; private set; }

	/// <summary>
	/// Checks that the command may be canceled, and keeps it. Called before the reader is executed.
	/// </summary>
	/// <param name="command">The command about to be executed.</param>
	/// <exception cref="InvalidOperationException">The command, or the ambient transaction, does not allow a cancel.</exception>
	public void Arm(IDbCommand command)
	{
		if (_ambient || System.Transactions.Transaction.Current is not null)
		{
			throw new InvalidOperationException(
				Option + " cannot be used inside a System.Transactions transaction (Transaction.Current is set): a cancel can abort it."
				+ " Remove " + Option + ", or run the query outside the TransactionScope.");
		}

		if (Blocker(command) is { } reason)
			throw new InvalidOperationException(reason);

		_command = command;
	}

	/// <summary>
	/// Makes the exception for a source that has no command to cancel.
	/// </summary>
	/// <returns>The exception.</returns>
	public static InvalidOperationException NoCommand()
		=> new(Option + " needs the command, and this source does not hand one out (a data reader, a DataTable or your own IExecuteReader)."
			+ " Remove " + Option + ", or map a DbQuery, an expressive command or an IDbCommand.");

	// The one predicate: it refuses the command before it runs, and is what the cancel asserts.
	static string? Blocker(IDbCommand command)
	{
		if (command.Transaction is not null)
		{
			return Option + " cannot be used on a command with a Transaction: a cancel can end the transaction."
				+ " Remove " + Option + ", or run the query outside the transaction.";
		}

		IDataParameterCollection parameters = command.Parameters;
		for (int i = 0; i < parameters.Count; i++)
		{
			if (parameters[i] is IDataParameter { Direction: not ParameterDirection.Input } parameter)
			{
				return Option + $" cannot be used on a command with an output, input-output or return-value parameter ('{parameter.ParameterName}'): a canceled command does not give its value."
					+ " Remove " + Option + ", or use input parameters only.";
			}
		}

		return null;
	}

	/// <summary>
	/// Marks the read as over: nothing is canceled after this.
	/// </summary>
	/// <returns><see langword="true"/> if the command was not canceled, so its later result sets can be read through; otherwise, <see langword="false"/>.</returns>
	public bool EndRead()
	{
		_command = null;
		return !Canceled;
	}

	/// <summary>
	/// Cancels the command, once. Does nothing when the read is over.
	/// </summary>
	/// <remarks>
	/// Nothing is thrown from here: a provider whose <c>Cancel</c> throws is treated as not canceled.
	/// </remarks>
	public void Cancel()
	{
		if (_command is not { } command) return;
		_command = null;

		// Arm refused these, so there is nothing to skip here. Outside the try: the catch must not take a failed assert.
		Debug.Assert(Blocker(command) is null, "The command changed after it was checked.");

		try
		{
			command.Cancel();
			Canceled = true;
		}
		catch (Exception)
		{
			// The reader is closed the usual way.
		}
	}

	/// <summary>
	/// Cancels the command and closes its reader, for a read that has what it asked for.
	/// </summary>
	/// <param name="reader">The reader.</param>
	// A command that was not canceled leaves its reader open, and it is read through as without the flag.
	public void CancelAndClose(IDataReader reader)
	{
		Cancel();
		if (Canceled) reader.Close();
	}

	/// <summary>
	/// Reads one more row, and cancels only if there is one.
	/// </summary>
	/// <param name="reader">The reader, positioned on the last row the terminal needs.</param>
	// A result that ends here was seen to its end: it is not canceled.
	public void CancelIfMore(IDataReader reader)
	{
		if (reader.Read()) CancelAndClose(reader);
	}

	/// <summary>
	/// The asynchronous form of <see cref="CancelIfMore"/>, reading as the terminal reads.
	/// </summary>
	/// <param name="reader">The reader, positioned on the last row the terminal needs.</param>
	/// <param name="useReadAsync">Whether to read with <c>ReadAsync</c>.</param>
	/// <param name="cancellationToken">The token that cancels the read.</param>
	/// <returns>A task that represents the asynchronous operation.</returns>
	public async ValueTask CancelIfMoreAsync(IDataReader reader, bool useReadAsync, CancellationToken cancellationToken)
	{
		if (await RowReader.NextRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
			CancelAndClose(reader);
	}
}

/// <summary>
/// An executor that can hand the command it runs to a <see cref="ReaderAbandon"/>.
/// </summary>
/// <remarks>
/// A <see cref="DbQuery"/> call is run directly (see <c>DbQueryCall</c>). A view over a caller's reader or table does not implement this,
/// nor does a caller's own <see cref="IExecuteReader"/>.
/// </remarks>
internal interface ICommandHandOut
{
	/// <summary>Arms <paramref name="abandon"/> with the command, executes it and passes the reader to <paramref name="transform"/>.</summary>
	TResult ExecuteReader<TState, TResult>(
		TState state,
		Func<IDataReader, TState, TResult> transform,
		CommandBehavior behavior,
		ReaderAbandon abandon);

	/// <summary>The asynchronous form; <paramref name="cancellationToken"/> governs the whole call.</summary>
	ValueTask<TResult> ExecuteReaderAsync<TState, TResult>(
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		ReaderAbandon abandon,
		CancellationToken cancellationToken);
}
