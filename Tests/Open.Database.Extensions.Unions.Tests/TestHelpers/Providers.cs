using System.Data;
using System.Data.Common;
using Open.Database.Extensions.Benchmarks;

namespace Open.Database.Extensions.Unions.Tests;

/// <summary>A row of the synthetic provider's first three columns (Id, Created, Title).</summary>
public sealed record SynPost(int Id, DateTime Created, string Title);

/// <summary>
/// The synthetic provider (linked from the benchmark project), as the unions tests use it: with and without reads that suspend.
/// With a refill, a read of the second row and later waits on another thread, so <c>AsyncReads()</c> reads give a task that is not complete.
/// A test that checks that the task is not complete passes a gate: the read then ends only when the test completes it, never by the clock.
/// The refill is served by one timer thread that spins until its deadline, so a long refill delays the others: keep them short.
/// </summary>
[ExcludeFromCodeCoverage]
public static class Synthetic
{
	public static readonly MappedDbQuery<SynPost> Query
		= DbQuery.Text("select").Map<SynPost>();

	/// <summary>A factory of connections to a table of <paramref name="rows"/> rows.</summary>
	/// <param name="rows">The number of rows.</param>
	/// <param name="suspends">Whether a read after the first row waits for a refill on another thread.</param>
	/// <param name="refillMicroseconds">How long a refill takes.</param>
	/// <param name="gate">When set, a refill also waits for this task to complete, so the read cannot end before the test says so.</param>
	public static IDbConnectionFactory<SyntheticConnection> Factory(
		int rows,
		bool suspends,
		int refillMicroseconds = 30_000,
		Task? gate = null)
	{
		SyntheticTable table = SyntheticTable.Create(3, rows);
		SyntheticOptions options = suspends
			? new() { BufferRows = 1, RefillCostUs = refillMicroseconds, RefillGate = gate }
			: new();
		return DbConnectionFactory.Create(
			() => new SyntheticConnection(table, options));
	}

	/// <summary>The query with async reads on, over <paramref name="rows"/> rows that suspend (or not).</summary>
	public static MappedQuery<SynPost> Rows(
		int rows,
		bool suspends,
		int refillMicroseconds = 30_000,
		Task? gate = null)
		=> Query
			.Using(Factory(rows, suspends, refillMicroseconds, gate))
			.AsyncReads();
}

/// <summary>
/// A connection with a command that does as the test says, for the terminals the synthetic provider cannot drive:
/// it throws from the call itself (from <c>CreateCommand</c>, or from every execute method, before any task exists),
/// or it answers when the test completes its gate (a task that is not complete until then), or it waits until the token is canceled and then throws another exception than the cancellation.
/// </summary>
[ExcludeFromCodeCoverage]
public sealed class StubConnection(StubOptions options) : DbConnection
{
	[AllowNull]
	public override string ConnectionString { get; set; } = "stub";
	public override string Database => "stub";
	public override string DataSource => "stub";
	public override string ServerVersion => "1.0";
	public override ConnectionState State => ConnectionState.Open;
	public override void ChangeDatabase(string databaseName) { }
	public override void Close() { }
	public override void Open() { }

	protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
		=> throw new NotSupportedException();

	protected override DbCommand CreateDbCommand()
		=> options.ThrowAtCreateCommand && options.Error is { } error
			? throw error
			: new StubCommand(this, options);

	/// <summary>A factory of connections that behave as <paramref name="options"/> say.</summary>
	public static IDbConnectionFactory<StubConnection> Factory(StubOptions options)
		=> DbConnectionFactory.Create(() => new StubConnection(options));
}

/// <summary>What a <see cref="StubConnection"/> does.</summary>
public sealed class StubOptions
{
	/// <summary>The exception every execute method throws, before it returns a task.</summary>
	public Exception? Error { get; init; }

	/// <summary>With <see cref="Error"/>: throw it from <c>CreateCommand</c> instead.</summary>
	public bool ThrowAtCreateCommand { get; init; }

	/// <summary>When set, the answer waits for this task to complete, so the task the caller gets has not completed until the test says so.</summary>
	public Task? Gate { get; init; }

	/// <summary>Wait for the token to be canceled and then throw this exception, which is not a cancellation.</summary>
	public Exception? ThrowsWhenCanceled { get; init; }

	/// <summary>The rows affected a write reports.</summary>
	public int RowsAffected { get; init; } = 3;

	/// <summary>The value a scalar read gives.</summary>
	public object? Scalar { get; init; } = 5;

	/// <summary>When set, the value the return-code parameter holds after a call.</summary>
	public object? ReturnCode { get; init; }

	/// <summary>When set, the value every output parameter holds after a call.</summary>
	public object? OutputValue { get; init; }
}

[ExcludeFromCodeCoverage]
public sealed class StubCommand(StubConnection connection, StubOptions options)
	: DbCommand
{
	[AllowNull]
	public override string CommandText { get; set; } = "";
	public override int CommandTimeout { get; set; } = 30;
	public override CommandType CommandType { get; set; }
	public override bool DesignTimeVisible { get; set; }
	public override UpdateRowSource UpdatedRowSource { get; set; }
	protected override DbConnection? DbConnection { get => connection; set { } }
	protected override DbParameterCollection DbParameterCollection { get; } = new BenchParameterCollection();
	protected override DbTransaction? DbTransaction { get; set; }
	public override void Cancel() { }
	public override void Prepare() { }
	protected override DbParameter CreateDbParameter() => new BenchParameter();

	public override int ExecuteNonQuery() => options.Error is { } error ? throw error : options.RowsAffected;

	public override object? ExecuteScalar() => options.Error is { } error ? throw error : options.Scalar;

	protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
		=> options.Error is { } error ? throw error : throw new NotSupportedException();

	// Not async methods: an error reaches the caller before any task exists.
	public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
		=> options.Error is { } error
			? throw error
			: Answer(options.RowsAffected, cancellationToken);

	public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
		=> options.Error is { } error
			? throw error
			: Answer(options.Scalar, cancellationToken);

	protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
		=> options.Error is { } error
			? throw error
			: throw new NotSupportedException();

	// What a server does when a call ends: the parameters that carry a value back are filled.
	void Deliver()
	{
		if (options.ReturnCode is null && options.OutputValue is null)
		{
			return;
		}

		foreach (DbParameter parameter in DbParameterCollection)
		{
			if (parameter.Direction == ParameterDirection.ReturnValue)
			{
				parameter.Value = options.ReturnCode;
			}
			else if (parameter.Direction is ParameterDirection.Output or ParameterDirection.InputOutput)
			{
				parameter.Value = options.OutputValue;
			}
		}
	}

	async Task<T> Answer<T>(T value, CancellationToken cancellationToken)
	{
		if (options.ThrowsWhenCanceled is { } error)
		{
			try
			{
				await Task.Delay(Timeout.Infinite, cancellationToken);
			}
			catch (OperationCanceledException)
			{
				throw error;
			}
		}

		if (options.Gate is { } gate)
		{
			await gate;
		}

		Deliver();
		return value;
	}
}
