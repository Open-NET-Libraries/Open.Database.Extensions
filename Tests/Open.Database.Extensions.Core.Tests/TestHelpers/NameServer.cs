using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

/// <summary>
/// A fake database server: every connection it makes reports the same <c>DataSource</c> and
/// <c>Database</c> and answers the schema lookup <c>ProcedureParameters</c> with the same
/// parameter names, and <see cref="Reads"/> counts how often any of them was asked.
/// </summary>
/// <remarks>
/// A test gives each server a name no other test uses (<see cref="Unique"/>), because what the
/// library remembers about a procedure of a server and a database is shared by the whole
/// process.
/// </remarks>
[ExcludeFromCodeCoverage]
internal sealed class NameServer(string? dataSource, string? database = "db")
{
	static int _counter;

	/// <summary>A server name that no other test in this process uses.</summary>
	public static string Unique()
		=> "server" + Interlocked.Increment(ref _counter);

	/// <summary>Makes a server with a name of its own.</summary>
	public static NameServer Create()
		=> new(Unique());

	int _reads;

	public string? DataSource { get; } = dataSource;

	public string? Database { get; } = database;

	/// <summary>Gets how many schema lookups the connections of this server answered.</summary>
	public int Reads
		=> Volatile.Read(ref _reads);

	/// <summary>Gets or sets the names every lookup answers; none answers an empty table.</summary>
	public string[] Names { get; set; } = ["@region"];

	/// <summary>Gets or sets what every command run on a connection throws, when set.</summary>
	public Exception? Failure { get; set; }

	public NameConnection Connect()
		=> new(this);

	/// <summary>Makes a connection of another kind of provider to the same server and database.</summary>
	public NameConnection ConnectOtherKind()
		=> new OtherKindConnection(this);

	DataTable Answer()
	{
		Interlocked.Increment(ref _reads);
		var table = new DataTable("ProcedureParameters");
		table.Columns.Add("SPECIFIC_SCHEMA", typeof(string));
		table.Columns.Add("SPECIFIC_NAME", typeof(string));
		table.Columns.Add("ORDINAL_POSITION", typeof(int));
		table.Columns.Add("PARAMETER_NAME", typeof(string));
		for (int i = 0; i < Names.Length; i++)
		{
			table.Rows.Add("dbo", "proc", i + 1, Names[i]);
		}

		return table;
	}

	/// <summary>An open connection to a <see cref="NameServer"/>.</summary>
	public class NameConnection(NameServer server) : DbConnection
	{
		readonly DerivedParameterNameTests.RecordingDbCommand _command = new();

		/// <summary>Gets the names of the parameters the last run sent.</summary>
		public string[] Sent
			=> [.. _command.Sent.Select(p => p.ParameterName)];

		[AllowNull]
		public override string ConnectionString { get; set; } = "";
		public override string Database
			=> server.Database!;
		public override string DataSource
			=> server.DataSource!;
		public override string ServerVersion
			=> "1.0";
		public override ConnectionState State
			=> ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
			=> new NameTransaction(this, isolationLevel);

		protected override DbCommand CreateDbCommand()
		{
			_command.Parameters.Clear(); // the fake hands out one command
			_command.Failure = server.Failure;
			return _command;
		}

		public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
			=> server.Answer();
	}

	// The same server and database, reported by another connection class.
	sealed class OtherKindConnection(NameServer server) : NameConnection(server);

	sealed class NameTransaction(NameConnection connection, IsolationLevel level)
		: DbTransaction
	{
		public override IsolationLevel IsolationLevel
			=> level;
		protected override DbConnection DbConnection
			=> connection;
		public override void Commit() { }
		public override void Rollback() { }
	}
}
