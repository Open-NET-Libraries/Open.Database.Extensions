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
	/// A command with an output or return parameter is left alone: those values arrive when the result is read to its end and closed, so the unread rows are drained as before.
	/// Nothing is thrown from here: a provider that cannot cancel, or a command that is already finished, closes the reader the usual way.
	/// </remarks>
	public static void Cancel(IDbCommand command)
	{
		try
		{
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
