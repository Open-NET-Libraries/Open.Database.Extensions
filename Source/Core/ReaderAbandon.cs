namespace Open.Database.Extensions.Core;

// A reader that is closed before its rows were read makes some providers read the rest of them off the wire and throw them away
// (SQL Server's does: a close with unread rows costs about the time it takes to send them). Cancelling the command first makes the provider discard them instead.
internal static class ReaderAbandon
{
	/// <summary>
	/// Cancels the command of a reader the caller walked away from: the transform that was reading it threw, because a stream was stopped (a break, a dispose, a stall, a cancel) or a row could not be mapped.
	/// </summary>
	/// <param name="command">The command the reader was made by.</param>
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
	public static void Cancel(IDbCommand command)
	{
		try
		{
			if (command.Transaction is not null) return;

			IDataParameterCollection parameters = command.Parameters;
			for (int i = 0; i < parameters.Count; i++)
			{
				if (parameters[i] is IDataParameter { Direction: not ParameterDirection.Input }) return;
			}

			command.Cancel();
		}
		catch (Exception)
		{
			// The reader is closed the usual way.
		}
	}
}
