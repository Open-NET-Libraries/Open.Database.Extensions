namespace Open.Database.Extensions;

public static partial class CoreExtensions
{
	/// <summary>
	/// Asynchronously determines whether the query returns a row, with no model to map it to.
	/// </summary>
	/// <remarks>
	/// <para>
	/// No column is read.
	/// It stops at the first row of the first result set:
	/// a command the library made is cancelled then (see <see cref="Map{T}(IExecuteReader, RowMap{T}?)"/>).
	/// With no rows, or where the command is not cancelled, the later result sets are read through,
	/// so a failure in a later statement is thrown; <c>SingleResult()</c> turns that off.
	/// </para>
	/// </remarks>
	/// <param name="command">The command to execute.</param>
	/// <param name="cancellationToken">Cancels the call, together with the cancellation token set on the command.</param>
	/// <returns>A task that produces <see langword="true"/> if there is a row; otherwise, <see langword="false"/>.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="command"/> is <see langword="null"/>.</exception>
	// The query core of a mapped query does the work; its row source is never asked for a mapper.
	public static ValueTask<bool> AnyAsync(
		this IExecuteReader command,
		CancellationToken cancellationToken = default)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		Contract.EndContractBlock();

		return Views.QueryCore(command, ObjectArraySource.Instance)
			.AnyAsync(cancellationToken);
	}

	/// <summary>
	/// Asynchronously counts the rows the query returns, with no model to map them to.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The rows of the first result set are read and counted here, not by the database; no column is read.
	/// The later result sets are then read through,
	/// so a failure in a later statement is thrown; <c>SingleResult()</c> turns that off.
	/// </para>
	/// </remarks>
	/// <param name="command">The command to execute.</param>
	/// <param name="cancellationToken">Cancels the call, together with the cancellation token set on the command.</param>
	/// <returns>A task that produces the number of rows.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="command"/> is <see langword="null"/>.</exception>
	/// <exception cref="OverflowException">There are more than <see cref="int.MaxValue"/> rows.</exception>
	public static ValueTask<int> CountAsync(
		this IExecuteReader command,
		CancellationToken cancellationToken = default)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		Contract.EndContractBlock();

		return Views.QueryCore(command, ObjectArraySource.Instance)
			.CountAsync(cancellationToken);
	}
}
