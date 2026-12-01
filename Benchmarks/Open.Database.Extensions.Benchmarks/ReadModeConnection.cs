using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// Benchmarks only: opens every reader in a fixed read mode over an open connection, so one read path can be measured in either mode.
/// The provider's own reader is returned, so nothing is added per row, only one call per command.
/// </summary>
/// <param name="inner">The open connection; the caller owns it.</param>
/// <param name="sequential"><see langword="true"/> adds <see cref="CommandBehavior.SequentialAccess"/>, <see langword="false"/> removes it, <see langword="null"/> leaves what the caller asked for.</param>
public sealed class ReadModeConnection(DbConnection inner, bool? sequential) : DbConnection
{
	/// <summary>The behaviour the last reader was opened with, or <see langword="null"/> since <see cref="Reset"/>.</summary>
	public CommandBehavior? Last { get; private set; }

	public void Reset() => Last = null;

	public CommandBehavior Apply(CommandBehavior behavior)
	{
		CommandBehavior used = sequential switch
		{
			true => behavior | CommandBehavior.SequentialAccess,
			false => behavior & ~CommandBehavior.SequentialAccess,
			null => behavior,
		};
		Last = used;
		return used;
	}

	[AllowNull]
	public override string ConnectionString { get => inner.ConnectionString; set => inner.ConnectionString = value; }
	public override string Database => inner.Database;
	public override string DataSource => inner.DataSource;
	public override string ServerVersion => inner.ServerVersion;
	public override ConnectionState State => inner.State;
	public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
	public override void Close() => inner.Close();
	public override void Open() => inner.Open();
	protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
	protected override DbCommand CreateDbCommand() => new ReadModeCommand(inner.CreateCommand(), this);
}

/// <summary>The command of a <see cref="ReadModeConnection"/>.</summary>
public sealed class ReadModeCommand(DbCommand inner, ReadModeConnection connection) : DbCommand
{
	[AllowNull]
	public override string CommandText { get => inner.CommandText; set => inner.CommandText = value; }
	public override int CommandTimeout { get => inner.CommandTimeout; set => inner.CommandTimeout = value; }
	public override CommandType CommandType { get => inner.CommandType; set => inner.CommandType = value; }
	public override bool DesignTimeVisible { get => inner.DesignTimeVisible; set => inner.DesignTimeVisible = value; }
	public override UpdateRowSource UpdatedRowSource { get => inner.UpdatedRowSource; set => inner.UpdatedRowSource = value; }
	protected override DbConnection? DbConnection { get => connection; set { } }
	protected override DbParameterCollection DbParameterCollection => inner.Parameters;
	protected override DbTransaction? DbTransaction { get => inner.Transaction; set => inner.Transaction = value; }
	public override void Cancel() => inner.Cancel();
	public override int ExecuteNonQuery() => inner.ExecuteNonQuery();
	public override object? ExecuteScalar() => inner.ExecuteScalar();
	public override void Prepare() => inner.Prepare();
	protected override DbParameter CreateDbParameter() => inner.CreateParameter();
	protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => inner.ExecuteReader(connection.Apply(behavior));

	protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
		=> inner.ExecuteReaderAsync(connection.Apply(behavior), cancellationToken);

	protected override void Dispose(bool disposing)
	{
		if (disposing) inner.Dispose();
		base.Dispose(disposing);
	}
}
