extern alias mssql;

using Microsoft.Data.SqlClient;
using Open.Database.Extensions.Benchmarks;
using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A provider whose parameter remembers what was written to it, so "left unset" can be told from a default value.
// It can also make SqlClient's own parameter, which needs no server, so the SqlDbType forms are seen on the real thing.
[ExcludeFromCodeCoverage]
internal sealed class ParamTypeRuleConnection(bool sqlParameters = false) : DbConnection
{
	public ParamTypeRuleCommand? Last { get; private set; }

	public int Executed { get; set; }

	public bool SqlParameters { get; } = sqlParameters;

	// What an execution puts on every parameter that returns a value.
	public object? Returns { get; set; } = 1;

	public IReadOnlyList<DbParameter> Parameters
		=> Last?.All ?? [];

	[AllowNull]
	public override string ConnectionString { get; set; } = "rules";
	public override string Database => "rules";
	public override string DataSource { get; } = NameServer.Unique();
	public override string ServerVersion => "1.0";
	public override ConnectionState State => ConnectionState.Open;
	public override void ChangeDatabase(string databaseName) { }
	public override void Close() { }
	public override void Open() { }

	protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
		=> throw new NotSupportedException();

	protected override DbCommand CreateDbCommand()
		=> Last = new ParamTypeRuleCommand(this);

	// The one parameter of a name, however the @ is written.
	public DbParameter Sent(string name)
		=> Parameters.Single(p => p.ParameterName.TrimStart('@').Equals(name.TrimStart('@'), StringComparison.OrdinalIgnoreCase));

	public ParamTypeRuleParameter Recorded(string name)
		=> (ParamTypeRuleParameter)Sent(name);

	public SqlParameter Sql(string name)
		=> (SqlParameter)Sent(name);
}

[ExcludeFromCodeCoverage]
internal sealed class ParamTypeRuleCommand(ParamTypeRuleConnection connection) : DbCommand
{
	readonly DbParameterCollection _parameters
		= connection.SqlParameters ? new SqlCommand().Parameters : new BenchParameterCollection();

	// Kept as it was at execution: the command is disposed afterwards.
	public List<DbParameter> All { get; } = [];

	[AllowNull]
	public override string CommandText { get; set; } = "";
	public override int CommandTimeout { get; set; }
	public override CommandType CommandType { get; set; }
	public override bool DesignTimeVisible { get; set; }
	public override UpdateRowSource UpdatedRowSource { get; set; }
	protected override DbConnection? DbConnection { get => connection; set { } }
	protected override DbParameterCollection DbParameterCollection => _parameters;
	protected override DbTransaction? DbTransaction { get; set; }
	public override void Cancel() { }
	public override void Prepare() { }

	protected override DbParameter CreateDbParameter()
		=> connection.SqlParameters ? new SqlParameter() : new ParamTypeRuleParameter();

	void Run()
	{
		connection.Executed++;
		All.Clear();
		All.AddRange(_parameters.Cast<DbParameter>());
		foreach (DbParameter p in All)
		{
			if (p.Direction != ParameterDirection.Input) p.Value = connection.Returns;
		}
	}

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

	protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
	{
		Run();
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		table.Rows.Add(1);
		return table.CreateDataReader();
	}
}

[ExcludeFromCodeCoverage]
internal sealed class ParamTypeRuleParameter : DbParameter
{
	// Null when nothing wrote it.
	public DbType? GivenType { get; private set; }
	public int? GivenSize { get; private set; }
	public byte? GivenPrecision { get; private set; }
	public byte? GivenScale { get; private set; }

	public override DbType DbType { get => GivenType ?? DbType.String; set => GivenType = value; }
	public override int Size { get => GivenSize ?? 0; set => GivenSize = value; }
	public override byte Precision { get => GivenPrecision ?? 0; set => GivenPrecision = value; }
	public override byte Scale { get => GivenScale ?? 0; set => GivenScale = value; }
	public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
	public override bool IsNullable { get; set; }
	[AllowNull]
	public override string ParameterName { get; set; } = "";
	[AllowNull]
	public override string SourceColumn { get; set; } = "";
	public override bool SourceColumnNullMapping { get; set; }
	public override object? Value { get; set; }
	public override void ResetDbType() => GivenType = null;
}
