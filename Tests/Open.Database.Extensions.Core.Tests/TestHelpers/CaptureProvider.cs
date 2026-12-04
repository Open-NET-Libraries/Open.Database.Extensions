using Open.Database.Extensions.Benchmarks;
using System.Data.Common;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The provider of the capture tests: it records its parameters, fills the
// outputs when it executes, can hold an async execution at a gate, and can
// fail its execution.
internal sealed class CaptureConnection(
	params (string Name, object? Value)[] outputs)
	: DbConnection
{
	public CaptureCommand? Last { get; private set; }

	public int Executed { get; set; }

	public int Rows { get; set; } = 3;

	// When set, every execution throws it, after counting.
	public Exception? Fault { get; set; }

	// When set, an async execution waits for it before it runs.
	public TaskCompletionSource? Gate { get; set; }

	public (string Name, object? Value)[] Outputs { get; } = outputs;

	[AllowNull]
	public override string ConnectionString { get; set; } = "capture";
	public override string Database => "capture";
	public override string DataSource { get; } = NameServer.Unique();
	public override string ServerVersion => "1.0";
	public override ConnectionState State => ConnectionState.Open;
	public override void ChangeDatabase(string databaseName) { }
	public override void Close() { }
	public override void Open() { }

	protected override DbTransaction BeginDbTransaction(
		IsolationLevel isolationLevel)
		=> throw new NotSupportedException();

	protected override DbCommand CreateDbCommand()
		=> Last = new CaptureCommand(this);
}

internal sealed class CaptureCommand(CaptureConnection connection) : DbCommand
{
	readonly BenchParameterCollection _parameters = [];

	public IReadOnlyList<DbParameter> All
		=> [.. _parameters.Cast<DbParameter>()];

	public DbParameter Named(string name)
		=> All.Single(p => p.ParameterName == name);

	[AllowNull]
	public override string CommandText { get; set; } = "";
	public override int CommandTimeout { get; set; }
	public override CommandType CommandType { get; set; }
	public override bool DesignTimeVisible { get; set; }
	public override UpdateRowSource UpdatedRowSource { get; set; }

	protected override DbConnection? DbConnection
	{
		get => connection;
		set { }
	}

	protected override DbParameterCollection DbParameterCollection
		=> _parameters;

	protected override DbTransaction? DbTransaction { get; set; }
	public override void Cancel() { }
	public override void Prepare() { }

	protected override DbParameter CreateDbParameter()
		=> new CaptureParameter();

	public override int ExecuteNonQuery()
	{
		Run();
		return 1;
	}

	public override object? ExecuteScalar()
	{
		Run();
		return 1;
	}

	protected override DbDataReader ExecuteDbDataReader(
		CommandBehavior behavior)
	{
		Run();
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		for (int i = 1; i <= connection.Rows; i++) table.Rows.Add(i);
		return table.CreateDataReader();
	}

	protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(
		CommandBehavior behavior,
		CancellationToken cancellationToken)
	{
		if (connection.Gate is { } gate)
		{
			await gate.Task.WaitAsync(cancellationToken);
		}

		return ExecuteDbDataReader(behavior);
	}

	public override async Task<int> ExecuteNonQueryAsync(
		CancellationToken cancellationToken)
	{
		if (connection.Gate is { } gate)
		{
			await gate.Task.WaitAsync(cancellationToken);
		}

		return ExecuteNonQuery();
	}

	// Sets every output (and the return value, under "") from the values
	// the connection was given, by name.
	void Run()
	{
		connection.Executed++;
		if (connection.Fault is { } fault) throw fault;

		foreach (DbParameter p in All)
		{
			if (p.Direction == ParameterDirection.Input) continue;

			string key = p.Direction == ParameterDirection.ReturnValue
				? ""
				: p.ParameterName;
			foreach ((string name, object? value) in connection.Outputs)
			{
				if (name == key) p.Value = value;
			}
		}
	}
}

internal sealed class CaptureParameter : DbParameter
{
	public override DbType DbType { get; set; }

	public override ParameterDirection Direction { get; set; }
		= ParameterDirection.Input;

	public override bool IsNullable { get; set; }
	[AllowNull]
	public override string ParameterName { get; set; } = "";
	public override int Size { get; set; }
	public override byte Precision { get; set; }
	public override byte Scale { get; set; }
	[AllowNull]
	public override string SourceColumn { get; set; } = "";
	public override bool SourceColumnNullMapping { get; set; }
	public override object? Value { get; set; }
	public override void ResetDbType() { }
}

