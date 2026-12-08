extern alias mssql;

using Open.Database.Extensions.Benchmarks;
using System.Data.Common;
using System.Runtime.CompilerServices;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The registry of provider packages is process-wide, and this project also references the SQL Server package. Its module is run
// before any test, so ProviderParamTypes.Current does not change under a test just because another one first used the package.
static class ParamTypeProcedureSwitchOn
{
	[ModuleInitializer]
	[SuppressMessage("Usage", "CA2255:The 'ModuleInitializer' attribute should not be used in libraries", Justification = "A test host.")]
	public static void Run()
		=> RuntimeHelpers.RunModuleConstructor(typeof(mssql::Open.Database.Extensions.SqlParamExtensions).Module.ModuleHandle);
}

// Tests that put another provider (or none) in the registry. A collection that disables parallelization runs alone.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ParamTypeProcedureCollection
{
	/// <summary>The name of the collection.</summary>
	public const string Name = "Provider parameter types";
}

/// <summary>Puts a provider in the registry, and the one that was there back when disposed.</summary>
sealed class ProviderScope(ProviderParamType? provider) : IDisposable
{
	readonly ProviderParamType? _previous = ProviderParamTypes.Swap(provider);

	public void Dispose()
		=> ProviderParamTypes.Swap(_previous);
}

/// <summary>
/// A provider whose types are numbers of its own (a <see cref="DbType"/> plus <see cref="Offset"/>), and whose
/// <c>DATA_TYPE</c> is the name of a <see cref="DbType"/>; any other name is one it knows nothing of.
/// </summary>
sealed class FactProvider(Type? connectionType = null) : ProviderParamType
{
	public const int Offset = 1000;

	public override Type ConnectionType { get; } = connectionType ?? typeof(FactConnection);

	public override string Provider => "Fake";

	/// <summary>A type that no foreign parameter takes and that has no <see cref="DbType"/>.</summary>
	public ParamSpec Refused()
		=> new(this, 0, 0, null, null);

	public override bool TryApply(DbParameter parameter, int type)
	{
		if (type < Offset) return false;

		parameter.DbType = (DbType)(type - Offset);
		return true;
	}

	public override DbType? Equivalent(int type)
		=> type < Offset ? null : (DbType)(type - Offset);

	public override string Describe(int type)
		=> "Fake." + type;

	public override bool TryReadDeclared(DataRow parameter, out ParamSpec declared, out string declaredAs)
	{
		declared = default;
		declaredAs = string.Empty;
		if (parameter["DATA_TYPE"] is not string name || !Enum.TryParse(name, out DbType type)) return false;

		int size = parameter["CHARACTER_MAXIMUM_LENGTH"] is int length ? length : 0;
		byte? precision = parameter["NUMERIC_PRECISION"] is int p ? (byte)p : null;
		byte? scale = parameter["NUMERIC_SCALE"] is int s ? (byte)s : null;
		declared = new(this, Offset + (int)type, size, precision, scale);
		declaredAs = size == 0 ? name : $"{name}({size})";
		return true;
	}

	public override bool SaysNothingAboutParameters(DbException failure)
		=> failure is FactFailure { Keep: true };
}

/// <summary>A database failure: one the provider knows to pass, one the failure itself marks transient, or neither.</summary>
#pragma warning disable RCS1194 // Implement exception constructors
sealed class FactFailure(bool keep = false, bool transient = false)
#pragma warning restore RCS1194 // Implement exception constructors
	: DbException("The fake database failed.")
{
	public bool Keep { get; } = keep;

	public override bool IsTransient { get; } = transient;
}

/// <summary>One row of the schema collection <c>ProcedureParameters</c>.</summary>
sealed record FactRow(string Name, string DataType)
{
	public int? Size { get; init; }

	public int? Precision { get; init; }

	public int? Scale { get; init; }

	public string? Mode { get; init; } = "IN";

	public string Schema { get; init; } = "dbo";

	public static FactRow Of(string name, DbType type, int? size = null)
		=> new(name, type.ToString()) { Size = size };

	/// <summary>The output parameter that the output calls of these tests read.</summary>
	public static FactRow Total
		=> new("@total", nameof(DbType.Int32)) { Mode = "INOUT" };
}

/// <summary>What one parameter of a run looked like. <c>Type</c> is <see langword="null"/> when nothing set it.</summary>
sealed record FactSent(
	string Name,
	DbType? Type,
	int Size,
	byte? Precision,
	byte? Scale,
	ParameterDirection Direction,
	object? Value);

/// <summary>A fake server: it answers the schema lookup from <see cref="Rows"/>, counts the lookups and records what each run sent.</summary>
sealed class FactServer(params FactRow[] rows)
{
	int _reads;
	int _asyncReads;
	int _commands;

	public string DataSource { get; } = NameServer.Unique();

	public FactRow[] Rows { get; set; } = rows;

	public bool HasModeColumn { get; set; } = true;

	/// <summary>Runs inside each lookup with its number (from 1), before the answer is made: it may throw.</summary>
	public Action<FactConnection, int>? OnRead { get; set; }

	/// <summary>What every run throws, when set.</summary>
	public Exception? Failure { get; set; }

	/// <summary>Gets how many lookups were made, synchronous and asynchronous.</summary>
	public int Reads => Volatile.Read(ref _reads);

	public int AsyncReads => Volatile.Read(ref _asyncReads);

	/// <summary>How many rows a reader answers.</summary>
	public int ResultRows { get; set; }

	/// <summary>What a scalar run answers.</summary>
	public object ScalarValue { get; set; } = 1;

	/// <summary>What a run writes to every parameter that is not an input.</summary>
	public object OutputValue { get; set; } = 1;

	public int Commands => Volatile.Read(ref _commands);

	public List<FactSent[]> Runs { get; } = [];

	public FactSent[] LastRun
	{
		get
		{
			lock (Runs) return Runs[^1];
		}
	}

	/// <summary>Gets a parameter of the last run by its name without the <c>@</c>.</summary>
	public FactSent Sent(string name)
		=> LastRun.Single(p => string.Equals(p.Name.TrimStart('@'), name, StringComparison.OrdinalIgnoreCase));

	public FactConnection Connect()
		=> new(this);

	public void CountCommand()
		=> Interlocked.Increment(ref _commands);

	public void CountAsyncRead()
		=> Interlocked.Increment(ref _asyncReads);

	public DataTable Answer(FactConnection connection, string?[] restrictions)
	{
		int read = Interlocked.Increment(ref _reads);
		OnRead?.Invoke(connection, read);

		DataTable table = ProcedureParametersTable.Create();
		if (HasModeColumn) table.Columns.Add(ProcedureSchemaNames.ParameterModeColumn, typeof(string));
		table.Columns.Add("DATA_TYPE", typeof(string));
		table.Columns.Add("CHARACTER_MAXIMUM_LENGTH", typeof(int));
		table.Columns.Add("NUMERIC_PRECISION", typeof(int));
		table.Columns.Add("NUMERIC_SCALE", typeof(int));

		int ordinal = 0;
		foreach (FactRow row in Rows)
		{
			ordinal++;
			if (restrictions[1] is { } schema && !string.Equals(schema, row.Schema, StringComparison.OrdinalIgnoreCase)) continue;

			DataRow made = table.NewRow();
			made[ProcedureSchemaNames.SpecificSchemaColumn] = row.Schema;
			made[ProcedureSchemaNames.OrdinalPositionColumn] = ordinal;
			made[ProcedureSchemaNames.ParameterNameColumn] = row.Name;
			if (HasModeColumn) made[ProcedureSchemaNames.ParameterModeColumn] = (object?)row.Mode ?? DBNull.Value;
			made["DATA_TYPE"] = row.DataType;
			made["CHARACTER_MAXIMUM_LENGTH"] = (object?)row.Size ?? DBNull.Value;
			made["NUMERIC_PRECISION"] = (object?)row.Precision ?? DBNull.Value;
			made["NUMERIC_SCALE"] = (object?)row.Scale ?? DBNull.Value;
			table.Rows.Add(made);
		}

		return table;
	}
}

class FactConnection(FactServer server) : DbConnection
{
	ConnectionState _state = ConnectionState.Open;

	[AllowNull]
	public override string ConnectionString { get; set; } = "";
	public override string Database => "facts";
	public override string DataSource => server.DataSource;
	public override string ServerVersion => "1.0";
	public override ConnectionState State => _state;
	public override void ChangeDatabase(string databaseName) { }
	public override void Open() => _state = ConnectionState.Open;
	public override void Close() => _state = ConnectionState.Closed;

	protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
		=> new FactTransaction(this);

	protected override DbCommand CreateDbCommand()
	{
		server.CountCommand();
		return new FactCommand(server, this);
	}

	public override DataTable GetSchema(string collectionName, string?[] restrictionValues)
		=> server.Answer(this, restrictionValues);

	public override async Task<DataTable> GetSchemaAsync(
		string collectionName,
		string?[] restrictionValues,
		CancellationToken cancellationToken = default)
	{
		await Task.Yield();
		server.CountAsyncRead();
		DataTable table = server.Answer(this, restrictionValues);
		cancellationToken.ThrowIfCancellationRequested();
		return table;
	}
}

sealed class DerivedFactConnection(FactServer server) : FactConnection(server);

sealed class FactTransaction(FactConnection connection) : DbTransaction
{
	public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;
	protected override DbConnection DbConnection => connection;
	public override void Commit() { }
	public override void Rollback() { }
}

sealed class FactFactory(FactServer server) : IDbConnectionFactory<FactConnection>
{
	public FactConnection Create()
	{
		FactConnection connection = server.Connect();
		connection.Close();
		return connection;
	}

	IDbConnection IDbConnectionFactory.Create() => Create();
}

sealed class FactCommand(FactServer server, FactConnection connection) : DbCommand
{
	readonly BenchParameterCollection _parameters = [];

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
	protected override DbParameter CreateDbParameter() => new FactParameter();

	void Run()
	{
		List<FactSent> sent = [];
		foreach (FactParameter p in _parameters.Cast<FactParameter>())
		{
			sent.Add(new(p.ParameterName, p.SetType, p.Size, p.SetPrecision, p.SetScale, p.Direction, p.Value));
		}

		lock (server.Runs) server.Runs.Add([.. sent]);
		if (server.Failure is { } failure) throw failure;

		foreach (FactParameter p in _parameters.Cast<FactParameter>())
		{
			if (p.Direction != ParameterDirection.Input) p.Value = server.OutputValue;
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
		return server.ScalarValue;
	}

	protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
	{
		Run();
		using var table = new DataTable();
		table.Columns.Add("v", typeof(int));
		for (int i = 0; i < server.ResultRows; i++) table.Rows.Add(i);

		return table.CreateDataReader();
	}
}

sealed class FactParameter : DbParameter
{
	public DbType? SetType { get; private set; }
	public byte? SetPrecision { get; private set; }
	public byte? SetScale { get; private set; }

	public override DbType DbType
	{
		get => SetType ?? DbType.Object;
		set => SetType = value;
	}

	public override byte Precision
	{
		get => SetPrecision ?? 0;
		set => SetPrecision = value;
	}

	public override byte Scale
	{
		get => SetScale ?? 0;
		set => SetScale = value;
	}

	public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
	public override bool IsNullable { get; set; }
	[AllowNull]
	public override string ParameterName { get; set; } = "";
	public override int Size { get; set; }
	[AllowNull]
	public override string SourceColumn { get; set; } = "";
	public override bool SourceColumnNullMapping { get; set; }
	public override object? Value { get; set; }
	public override void ResetDbType() => SetType = null;
}

/// <summary>The ways a definition's call reaches the database.</summary>
public enum FactPath
{
	SyncRows,
	AsyncRows,
	NonQuery,
	Output,
}

/// <summary>A <c>ParamType</c> line.</summary>
sealed record Declare(string Name, DbType Type = DbType.String, int Size = 0);

static class FactCalls
{
	public static DbQuery Query(string procedure, Declare? declare = null)
		=> declare is null
			? DbQuery.Procedure(procedure)
			: DbQuery.Procedure(procedure).ParamType(declare.Name, declare.Type, declare.Size);

	static DbNonQuery NonQuery(string procedure, Declare? declare)
		=> declare is null
			? DbNonQuery.Procedure(procedure)
			: DbNonQuery.Procedure(procedure).ParamType(declare.Name, declare.Type, declare.Size);

	/// <summary>Runs a definition on a connection and returns what was sent.</summary>
	public static FactSent[] Send(FactServer server, DbQuery definition, Func<DbQueryUsing, DbQueryCall> add, FactConnection? connection = null)
	{
		_ = add(definition.Using(connection ?? server.Connect()))
			.Map(static r => r.GetInt32(0))
			.FirstOrDefault();
		return server.LastRun;
	}

	/// <summary>Runs a procedure by one of the paths, its parameters the members of <paramref name="values"/>.</summary>
	/// <param name="path">The path.</param>
	/// <param name="source">A connection, a transaction or a <see cref="FactFactory"/>.</param>
	/// <param name="procedure">The procedure.</param>
	/// <param name="values">The values of the call.</param>
	/// <param name="declare">A <c>ParamType</c> line of the definition.</param>
	/// <param name="token">The token of an asynchronous path; the test's when not given.</param>
	public static async Task Run<TValues>(
		FactPath path,
		object source,
		string procedure,
		TValues values,
		Declare? declare = null,
		CancellationToken? token = null)
		where TValues : notnull
	{
		CancellationToken cancel = token ?? TestContext.Current.CancellationToken;
		switch (path)
		{
			case FactPath.SyncRows:
			case FactPath.AsyncRows:
				DbQuery query = Query(procedure, declare);
				DbQueryUsing used = source switch
				{
					DbTransaction transaction => query.Using(transaction),
					FactFactory factory => query.Using(factory),
					_ => query.Using((DbConnection)source),
				};
				MappedQuery<int> mapped = used.AddParams(values).Map(static r => r.GetInt32(0));
				_ = path == FactPath.SyncRows
					? mapped.FirstOrDefault()
					: await mapped.FirstOrDefaultAsync(cancel);
				break;

			case FactPath.NonQuery:
				DbNonQuery nonQuery = NonQuery(procedure, declare);
				BoundCall<NonQueryKind> bound = source switch
				{
					DbTransaction transaction => nonQuery.Using(transaction),
					FactFactory factory => nonQuery.Using(factory),
					_ => nonQuery.Using((DbConnection)source),
				};
				_ = await bound
					.AddParams(values)
					.ExecuteNonQueryAsync(cancel);
				break;

			default:
				OutputDbNonQuery<int> output = NonQuery(procedure, declare).Output<int>("total");
				BoundCall<OutputKind<int>> reading = source switch
				{
					DbTransaction transaction => output.Using(transaction),
					FactFactory factory => output.Using(factory),
					_ => output.Using((DbConnection)source),
				};
				_ = await reading
					.AddParams(values)
					.ExecuteOutputAsync(cancel);
				break;
		}
	}
}
