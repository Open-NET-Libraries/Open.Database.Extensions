using Microsoft.Data.Sqlite;
using System.Collections;
using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Wraps an in-memory SQLite connection so that every async call of the provider really suspends (Task.Yield) before it answers, as a database across
// a network does. SQLite alone completes each call before it returns, and a call that completes never has a state machine moved to the heap.
public sealed class SuspendingConnection : DbConnection
{
	readonly SqliteConnection _inner = new("Data Source=:memory:");

	public SuspendingConnection()
	{
		_inner.Open();
		using SqliteCommand setup = _inner.CreateCommand();
		setup.CommandText = "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER); INSERT INTO t VALUES(1, 0);";
		_ = setup.ExecuteNonQuery();
	}

	[AllowNull]
	public override string ConnectionString
	{
		get => _inner.ConnectionString;
		set => _inner.ConnectionString = value;
	}

	public override string Database => _inner.Database;

	public override string DataSource => _inner.DataSource;

	public override string ServerVersion => _inner.ServerVersion;

	public override ConnectionState State => _inner.State;

	public override void ChangeDatabase(string databaseName) => _inner.ChangeDatabase(databaseName);

	public override void Close() { }

	public override void Open() { }

	public override Task OpenAsync(CancellationToken cancellationToken) => Task.CompletedTask;

	protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();

	protected override DbCommand CreateDbCommand() => new Command(_inner.CreateCommand(), this);

	protected override void Dispose(bool disposing)
	{
		if (disposing) _inner.Dispose();
		base.Dispose(disposing);
	}

	sealed class Command(SqliteCommand inner, SuspendingConnection connection) : DbCommand
	{
		[AllowNull]
		public override string CommandText
		{
			get => inner.CommandText;
			set => inner.CommandText = value;
		}

		public override int CommandTimeout
		{
			get => inner.CommandTimeout;
			set => inner.CommandTimeout = value;
		}

		public override CommandType CommandType
		{
			get => inner.CommandType;
			set => inner.CommandType = value;
		}

		public override bool DesignTimeVisible { get; set; }

		public override UpdateRowSource UpdatedRowSource { get; set; }

		protected override DbConnection? DbConnection
		{
			get => connection;
			set { }
		}

		protected override DbParameterCollection DbParameterCollection => inner.Parameters;

		protected override DbTransaction? DbTransaction { get; set; }

		public override void Cancel() => inner.Cancel();

		public override int ExecuteNonQuery() => inner.ExecuteNonQuery();

		public override object? ExecuteScalar() => inner.ExecuteScalar();

		public override void Prepare() { }

		protected override DbParameter CreateDbParameter() => inner.CreateParameter();

		protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => new Reader(inner.ExecuteReader(behavior));

		public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
		{
			await Task.Yield();
			return inner.ExecuteNonQuery();
		}

		public override async Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
		{
			await Task.Yield();
			return inner.ExecuteScalar();
		}

		protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
		{
			await Task.Yield();
			return new Reader(inner.ExecuteReader(behavior));
		}

		protected override void Dispose(bool disposing)
		{
			if (disposing) inner.Dispose();
			base.Dispose(disposing);
		}
	}

	sealed class Reader(DbDataReader inner) : DbDataReader
	{
		public override int Depth => inner.Depth;

		public override int FieldCount => inner.FieldCount;

		public override bool HasRows => inner.HasRows;

		public override bool IsClosed => inner.IsClosed;

		public override int RecordsAffected => inner.RecordsAffected;

		public override object this[int ordinal] => inner[ordinal];

		public override object this[string name] => inner[name];

		public override bool GetBoolean(int ordinal) => inner.GetBoolean(ordinal);

		public override byte GetByte(int ordinal) => inner.GetByte(ordinal);

		public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length)
			=> inner.GetBytes(ordinal, dataOffset, buffer, bufferOffset, length);

		public override char GetChar(int ordinal) => inner.GetChar(ordinal);

		public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
			=> inner.GetChars(ordinal, dataOffset, buffer, bufferOffset, length);

		public override string GetDataTypeName(int ordinal) => inner.GetDataTypeName(ordinal);

		public override DateTime GetDateTime(int ordinal) => inner.GetDateTime(ordinal);

		public override decimal GetDecimal(int ordinal) => inner.GetDecimal(ordinal);

		public override double GetDouble(int ordinal) => inner.GetDouble(ordinal);

		public override IEnumerator GetEnumerator() => ((IEnumerable)inner).GetEnumerator();

		public override Type GetFieldType(int ordinal) => inner.GetFieldType(ordinal);

		public override T GetFieldValue<T>(int ordinal) => inner.GetFieldValue<T>(ordinal);

		public override float GetFloat(int ordinal) => inner.GetFloat(ordinal);

		public override Guid GetGuid(int ordinal) => inner.GetGuid(ordinal);

		public override short GetInt16(int ordinal) => inner.GetInt16(ordinal);

		public override int GetInt32(int ordinal) => inner.GetInt32(ordinal);

		public override long GetInt64(int ordinal) => inner.GetInt64(ordinal);

		public override string GetName(int ordinal) => inner.GetName(ordinal);

		public override int GetOrdinal(string name) => inner.GetOrdinal(name);

		public override string GetString(int ordinal) => inner.GetString(ordinal);

		public override object GetValue(int ordinal) => inner.GetValue(ordinal);

		public override int GetValues(object[] values) => inner.GetValues(values);

		public override bool IsDBNull(int ordinal) => inner.IsDBNull(ordinal);

		public override Task<bool> IsDBNullAsync(int ordinal, CancellationToken cancellationToken) => Task.FromResult(inner.IsDBNull(ordinal));

		public override bool NextResult() => inner.NextResult();

		public override bool Read() => inner.Read();

		public override async Task<bool> NextResultAsync(CancellationToken cancellationToken)
		{
			await Task.Yield();
			return inner.NextResult();
		}

		public override async Task<bool> ReadAsync(CancellationToken cancellationToken)
		{
			await Task.Yield();
			return inner.Read();
		}

		public override DataTable GetSchemaTable() => inner.GetSchemaTable()!;

		public override void Close() => inner.Close();

		protected override void Dispose(bool disposing)
		{
			if (disposing) inner.Dispose();
			base.Dispose(disposing);
		}
	}
}
