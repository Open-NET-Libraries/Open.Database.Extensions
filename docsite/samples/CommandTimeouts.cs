using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Open.Database.Extensions;

namespace Samples;

// Not shown in the docs: checks what "Expressive commands" says about a definition's timeout, without a server.
// This connection says it is open and hands out SqlClient's commands, so the command a definition builds can be looked at.
// Running it fails, as nothing is really open.

public sealed class CommandRecorder(string connectionString) : DbConnection
{
	readonly SqlConnection _inner = new(connectionString);

	public List<DbCommand> Commands { get; } = [];

	[System.Diagnostics.CodeAnalysis.AllowNull]
	public override string ConnectionString
	{
		get => _inner.ConnectionString;
		set => _inner.ConnectionString = value;
	}

	public override string Database => _inner.Database;

	public override string DataSource => _inner.DataSource;

	public override string ServerVersion => string.Empty;

	public override ConnectionState State => ConnectionState.Open;

	public override void ChangeDatabase(string databaseName)
		=> throw new NotSupportedException();

	public override void Close()
	{
	}

	public override void Open()
	{
	}

	protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
		=> throw new NotSupportedException();

	protected override DbCommand CreateDbCommand()
	{
		DbCommand command = _inner.CreateCommand();
		Commands.Add(command);
		return command;
	}

	protected override void Dispose(bool disposing)
	{
		if (disposing) _inner.Dispose();
		base.Dispose(disposing);
	}

	// The timeouts of the commands that a definition without SetTimeout, then one with it, build on this connection.
	public async Task<int[]> DefinitionTimeoutsAsync(ushort seconds, CancellationToken cancellationToken)
	{
		DbNonQuery plain = DbNonQuery.Text("select 1");
		foreach (DbNonQuery definition in new[] { plain, plain.SetTimeout(seconds) })
		{
			try
			{
				await definition.Using(this).ExecuteNonQueryAsync(cancellationToken);
			}
			catch (InvalidOperationException)
			{
				// SqlClient has no open connection to run it on.
			}
		}

		return [.. Commands.Select(static command => command.CommandTimeout)];
	}
}
