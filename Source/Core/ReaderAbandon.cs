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
// - armed by the executor with the command, before ExecuteReader, once the guards pass (ArmFor, Arm). The executor finds it as the target of the
//   delegate it was given (Read, ReadAsync). A source that is not marked as doing this is refused before it runs (NoCommand), and one that is
//   marked but did not arm is refused when its reader reaches Read or ReadAsync (RequireArmed);
// - told by the read loops (RowReader) to cancel at a stop that may leave rows unread, and cancels in Read when the read ends in an exception;
// - disarmed when the read is over (EndRead), so a result seen to its end is never canceled.
//
// Reading through the later result sets is skipped only where Cancel returned normally.
/// <summary>
/// The one execution of a query that opted in to cancel its command on an early stop.
/// </summary>
internal sealed class ReaderAbandon
{

	/// <summary>The name of the option, as the messages write it.</summary>
	public const string Option = "CancelOnEarlyStop()";

	/// <summary>
	/// A source that has no command, as the message of a refusal names it.
	/// </summary>
	public const string DataReaderSource = "a data reader";

	/// <summary>
	/// A source that has no command, as the message of a refusal names it.
	/// </summary>
	public const string DataTableSource = "a DataTable";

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
	/// Arms the abandon that runs <paramref name="transform"/>, if one does. Called by each executor before it executes the reader.
	/// </summary>
	/// <param name="transform">The function the reader is about to be passed to.</param>
	/// <param name="command">The command about to be executed.</param>
	/// <exception cref="InvalidOperationException">As for <see cref="Arm"/>.</exception>
	// An opted-in execution passes a delegate over its abandon (Read, ReadAsync), so no executor takes one:
	// without the flag this is a type test, and no state or state machine of an executor grows.
	public static void ArmFor(Delegate transform, IDbCommand command)
	{
		Debug.Assert(transform is not null);
		(transform.Target as ReaderAbandon)?.Arm(command);
	}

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
	/// Passes the reader to the transform: a read that ends in an exception cancels the command,
	/// and one that ends is read through, if asked, unless the command was canceled.
	/// </summary>
	/// <param name="reader">The reader.</param>
	/// <param name="s">The transform, its state, and whether to read through the later result sets.</param>
	/// <returns>The result of the transform.</returns>
	/// <exception cref="InvalidOperationException">The command was not armed.</exception>
	public TResult Read<TState, TResult>(IDataReader reader, (TState state, Func<IDataReader, TState, TResult> transform, bool readThrough) s)
	{
		RequireArmed();
		TResult result;
		try
		{
			result = s.transform(reader, s.state);
		}
		catch
		{
			Cancel();
			throw;
		}

		// The read is over: a later statement's failure is not a reason to cancel.
		if (s.readThrough && EndRead()) RowReader.ReadThrough(reader);
		return result;
	}

	/// <summary>The asynchronous form of <see cref="Read"/>.</summary>
	/// <param name="reader">The reader.</param>
	/// <param name="s">As for <see cref="Read"/>, with the token of the read-through.</param>
	/// <returns>A task that produces the result of the transform.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public async ValueTask<TResult> ReadAsync<TState, TResult>(IDataReader reader, (TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, bool readThrough, CancellationToken token) s)
	{
		RequireArmed();
		TResult result;
		try
		{
			result = await s.transform(reader, s.state).ConfigureAwait(false);
		}
		catch
		{
			Cancel();
			throw;
		}

		// As in Read.
		if (s.readThrough && EndRead())
			await RowReader.ReadThroughAsync(reader, s.token).ConfigureAwait(false);

		return result;
	}

	// Every executor of this library arms before it executes. What does not is a subclass of an expressive command that re-implements
	// IExecuteReader and does not pass the reader function to the base as it is: refused, rather than read with the flag silently ignored.
	// Unlike the other refusals this is after the execute, since nothing before the read sees it. Outside the catch: nothing to cancel.
	void RequireArmed()
	{
		if (_command is not null) return;

		throw new InvalidOperationException(
			Option + " needs the command before it is executed, and this source did not hand it over"
			+ " (a subclass that re-implements IExecuteReader and does not pass the reader function to the base unchanged)."
			+ " Remove " + Option + ", or pass that function to the base as it is.");
	}

	/// <summary>
	/// Makes the exception for a source that has no command to cancel.
	/// </summary>
	/// <returns>The exception.</returns>
	public static InvalidOperationException NoCommand()
		=> new(Option + " needs the command, and this source does not hand one out ("
			+ DataReaderSource + ", " + DataTableSource + " or your own IExecuteReader)."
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
		catch
		{
			// Every failure to cancel is swallowed: the reader is closed the usual way.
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
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <returns>A task that represents the asynchronous operation.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	public async ValueTask CancelIfMoreAsync(IDataReader reader, bool useReadAsync, CancellationToken cancellationToken)
	{
		if (await RowReader.NextRowAsync(reader, useReadAsync, cancellationToken).ConfigureAwait(false))
			CancelAndClose(reader);
	}
}

/// <summary>
/// Marks an executor that passes its command to <see cref="ReaderAbandon.ArmFor"/> before it executes it.
/// </summary>
/// <remarks>
/// A <see cref="DbQuery"/> call does so too, and is run directly (see <c>DbQueryCall</c>). A view over a caller's reader or table
/// is not marked, nor is a caller's own <see cref="IExecuteReader"/>.
/// </remarks>
internal interface ICommandHandOut;
