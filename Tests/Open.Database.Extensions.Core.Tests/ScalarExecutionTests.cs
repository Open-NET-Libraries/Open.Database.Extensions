using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions.Core;
using System.Collections;
using System.Data.Common;
using System.Reflection;
using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The asynchronous scalar: which commands are run with a reader (only those a provider package registered), and that running one with a reader keeps the steps of SqlClient's ExecuteScalarAsync
// (one row, past every other result, the disposal, and only then a value or an error). The same against a SQL Server is checked live before a release.
[ExcludeFromCodeCoverage]
public static class ScalarExecutionTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	[Fact]
	public static async Task AnUnregisteredCommandRunsItsOwnExecuteScalar()
	{
		Assert.False(ProviderCommands.Has(typeof(SqliteCommand), CommandSwitches.ScalarThroughReader));

		// Through the call itself: the fake's own ExecuteScalar throws, and it records each reader it is asked for.
		await using var command = new UnregisteredCommand(new SqliteConnection(), static () => new ScriptedReader());
		await Assert.ThrowsAsync<NotSupportedException>(() => ScalarExecution.ExecuteAsync(command, Token));
		Assert.Empty(command.Behaviors);
	}

	// This project references the package, and its module is run before any test (ParamTypeProcedureSwitchOn).
	[Fact]
	public static void TheSqlServerPackageRegistersSqlCommand()
		=> Assert.True(ProviderCommands.Has(typeof(SqlCommand), CommandSwitches.ScalarThroughReader));

	[Fact]
	public static async Task OnlyTheExactTypeIsRegistered()
	{
		ProviderCommands.Register(typeof(RegisteredCommand), CommandSwitches.ScalarThroughReader);

		// A type that derives from it, such as a wrapper, is not registered: it runs its own ExecuteScalarAsync.
		Assert.False(ProviderCommands.Has(typeof(WrappedCommand), CommandSwitches.ScalarThroughReader));
		await using var command = new WrappedCommand(new SqliteConnection(), static () => new ScriptedReader());
		await Assert.ThrowsAsync<NotSupportedException>(() => ScalarExecution.ExecuteAsync(command, Token));
		Assert.Empty(command.Behaviors);
	}

	[Fact]
	public static void RegisteringFromManyThreadsLosesNoSwitch()
	{
		// Each thread turns on a switch of its own; every one must be on afterwards.
		Parallel.For(0, 24, static bit => ProviderCommands.Register(typeof(ManyThreadsCommand), (CommandSwitches)(1 << bit)));

		for (int bit = 0; bit < 24; bit++)
			Assert.True(ProviderCommands.Has(typeof(ManyThreadsCommand), (CommandSwitches)(1 << bit)), $"switch {bit}");
	}

	[Fact]
	public static void RegisteringKeepsTheSwitchesAlreadyOn()
	{
		// A type of its own: the registry is process-wide, and tests run in any order.
		ProviderCommands.Register(typeof(SwitchedCommand), CommandSwitches.None);
		Assert.False(ProviderCommands.Has(typeof(SwitchedCommand), CommandSwitches.ScalarThroughReader));

		ProviderCommands.Register(typeof(SwitchedCommand), CommandSwitches.ScalarThroughReader);
		ProviderCommands.Register(typeof(SwitchedCommand), CommandSwitches.None);
		Assert.True(ProviderCommands.Has(typeof(SwitchedCommand), CommandSwitches.ScalarThroughReader));
	}

	[Fact]
	public static async Task ARegisteredCommandIsReadWithAReader()
	{
		ProviderCommands.Register(typeof(RegisteredCommand), CommandSwitches.ScalarThroughReader);
		await using var command = new RegisteredCommand(new SqliteConnection(), static () => new ScriptedReader());

		Assert.Equal(42, await ScalarExecution.ExecuteAsync(command, Token));

		Assert.Equal([CommandBehavior.Default], command.Behaviors);
	}

	[Fact]
	public static void SwitchesAskedAboutTogetherNeedAllOfThem()
	{
		ProviderCommands.Register(typeof(PartlySwitchedCommand), CommandSwitches.ScalarThroughReader);

		Assert.True(ProviderCommands.Has(typeof(PartlySwitchedCommand), CommandSwitches.ScalarThroughReader));
		Assert.False(ProviderCommands.Has(typeof(PartlySwitchedCommand), CommandSwitches.ScalarThroughReader | CommandSwitches.SharesBoxes));
		Assert.False(ProviderCommands.Has(typeof(PartlySwitchedCommand), CommandSwitches.None));
	}

	class RegisteredCommand(DbConnection? connection, Func<DbDataReader> readerFactory)
		: FakeDbCommand(connection, readerFactory);

	sealed class PartlySwitchedCommand(DbConnection? connection, Func<DbDataReader> readerFactory)
		: FakeDbCommand(connection, readerFactory);

	sealed class SwitchedCommand(DbConnection? connection, Func<DbDataReader> readerFactory)
		: FakeDbCommand(connection, readerFactory);

	sealed class ManyThreadsCommand(DbConnection? connection, Func<DbDataReader> readerFactory)
		: FakeDbCommand(connection, readerFactory);

	sealed class UnregisteredCommand(DbConnection? connection, Func<DbDataReader> readerFactory)
		: FakeDbCommand(connection, readerFactory);

	sealed class WrappedCommand(DbConnection? connection, Func<DbDataReader> readerFactory)
		: RegisteredCommand(connection, readerFactory);

	[Theory]
	[InlineData("SELECT 7", 7L)]
	[InlineData("SELECT 7 UNION ALL SELECT 8", 7L)]
	[InlineData("SELECT 7; SELECT 8", 7L)]
	[InlineData("SELECT 1 WHERE 1 = 0", null)]
	[InlineData("CREATE TABLE t (id int)", null)]
	public static async Task GivesTheFirstValueOfTheFirstResult(string sql, long? expected)
	{
		await using var connection = new SqliteConnection("Data Source=:memory:");
		await connection.OpenAsync(Token);
		await using SqliteCommand command = connection.CreateCommand();
		command.CommandText = sql;

		Assert.Equal(expected, await ScalarExecution.ReadAsync(command, Token));
	}

	[Fact]
	public static async Task ThrowsAnErrorRaisedAfterTheValue()
	{
		await using var connection = new SqliteConnection("Data Source=:memory:");
		await connection.OpenAsync(Token);
		await using SqliteCommand command = connection.CreateCommand();
		command.CommandText = "SELECT 7; SELECT abs(-9223372036854775808)";

		await Assert.ThrowsAsync<SqliteException>(() => ScalarExecution.ReadAsync(command, Token));
	}

	[Fact]
	public static async Task SkipsEveryOtherResultThenDisposes()
	{
		var reader = new ScriptedReader { Rows = 2, MoreResults = 2 };

		Assert.Equal(42, await Run(reader));
		Assert.Equal(["Read", "GetValue", "NextResult", "NextResult", "NextResult", "Dispose"], reader.Calls);
	}

	[Fact]
	public static async Task AsksForNoValueWithoutARow()
	{
		var reader = new ScriptedReader { Rows = 0 };

		Assert.Null(await Run(reader));
		Assert.Equal(["Read", "NextResult", "Dispose"], reader.Calls);
	}

	[Fact]
	public static async Task GivesDBNullAsTheProviderGivesIt()
		=> Assert.Same(DBNull.Value, await Run(new ScriptedReader { Value = static () => DBNull.Value }));

	[Fact]
	public static async Task ThrowsForAnUnreadableValueAfterTheRestIsRead()
	{
		var reader = new ScriptedReader { Value = static () => throw new OverflowException("unreadable"), MoreResults = 1 };

		OverflowException thrown = await Assert.ThrowsAsync<OverflowException>(() => Run(reader));

		Assert.Equal("unreadable", thrown.Message);
		Assert.Equal(["Read", "GetValue", "NextResult", "NextResult", "Dispose"], reader.Calls);
	}

	[Fact]
	public static async Task ALaterErrorIsThrownInsteadOfAnUnreadableValue()
	{
		var reader = new ScriptedReader
		{
			Value = static () => throw new OverflowException("unreadable"),
			NextError = new InvalidOperationException("later"),
		};

		InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => Run(reader));

		Assert.Equal("later", thrown.Message);
		Assert.Equal(["Read", "GetValue", "NextResult", "Dispose"], reader.Calls);
	}

	[Fact]
	public static async Task PassesTheTokenToEveryRead()
	{
		using var source = new CancellationTokenSource();
		var reader = new ScriptedReader();

		await Run(reader, source.Token);

		Assert.Equal([source.Token, source.Token], reader.Tokens);
	}

	static Task<object?> Run(ScriptedReader reader, CancellationToken? token = null)
		=> ScalarExecution.ReadAsync(
			new FakeDbCommand(new SqliteConnection(), () => reader),
			token ?? Token);

	// ReadAsync disposes with a plain using because SqlDataReader has nothing of its own to do asynchronously.
	// The interface map also finds a DisposeAsync that is implemented again rather than overridden.
	[Fact]
	public static void SqlDataReaderHasNoDisposeAsyncOfItsOwn()
	{
		MethodInfo disposal = typeof(SqlDataReader)
			.GetInterfaceMap(typeof(IAsyncDisposable))
			.TargetMethods
			.Single();

		Assert.True(
			disposal.DeclaringType == typeof(DbDataReader),
			"SqlClient now has real async disposal: revisit ScalarExecution.ReadAsync.");
	}

	// A call that has to wait keeps its locals on the heap, so what ReadAsync holds is part of what it allocates.
	// An await using there would dispose the same way (SqlDataReader has no DisposeAsync of its own) and hold more.
	[Fact]
	public static async Task AScalarThatWaitsAllocatesNoMoreThanByHand()
		// On the thread pool, with no synchronization context: the call resumes inside SetResult, on the counted thread.
		=> await Task.Run(
			static () =>
			{
				long byHand = BytesPerWaitingCall(static command => ByHand(command, Token));
				long actual = BytesPerWaitingCall(static command => ScalarExecution.ReadAsync(command, Token));

				// Within one 8 B word counts as the same.
				Assert.True(actual < byHand + 8, $"{actual} B a call; by hand, {byHand} B.");
			},
			Token);

	// The steps of ReadAsync, written out with a plain using.
	static async Task<object?> ByHand(DbCommand command, CancellationToken cancellationToken)
	{
#pragma warning disable RCS1261 // Resource can be disposed asynchronously
		// ReSharper disable once UseAwaitUsing
		using DbDataReader reader = await command
			.ExecuteReaderAsync(cancellationToken)
			.ConfigureAwait(false);
#pragma warning restore RCS1261

		object? value = null;
		ExceptionDispatchInfo? unreadable = null;
		if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
			&& reader.FieldCount > 0)
		{
			try
			{
				value = reader.GetValue(0);
			}
			catch (Exception ex)
			{
				unreadable = ExceptionDispatchInfo.Capture(ex);
			}
		}

		while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
		{
		}

		unreadable?.Throw();
		return value;
	}

	// After a round that warms up, the smallest of five counted ones.
	static long BytesPerWaitingCall(Func<DbCommand, Task<object?>> scalar)
	{
		const int calls = 1000;
		var command = new WaitingCommand();
		long best = long.MaxValue;
		for (int round = 0; round < 6; round++)
		{
			long before = GC.GetAllocatedBytesForCurrentThread();
			for (int i = 0; i < calls; i++)
			{
				command.Open = new();
				Task<object?> call = scalar(command);
				Assert.False(call.IsCompleted);
				command.Open.SetResult(new ScriptedReader());
				Assert.True(call.IsCompletedSuccessfully);
			}

			if (round != 0)
				best = Math.Min(best, (GC.GetAllocatedBytesForCurrentThread() - before) / calls);
		}

		return best;
	}

	// Its reader arrives when the test says so.
	sealed class WaitingCommand()
		: FakeDbCommand(null, static () => throw new NotSupportedException())
	{
		public TaskCompletionSource<DbDataReader> Open { get; set; } = null!;

		protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
			=> Open.Task;
	}

	sealed class ScriptedReader : DbDataReader
	{
		int _row;
		int _result;

		public List<string> Calls { get; } = [];

		public List<CancellationToken> Tokens { get; } = [];

		public int Rows { get; init; } = 1;

		public int MoreResults { get; init; }

		public Exception? NextError { get; init; }

		public Func<object> Value { get; init; } = static () => 42;

		public override int FieldCount => 1;

		public override Task<bool> ReadAsync(CancellationToken cancellationToken)
		{
			Tokens.Add(cancellationToken);
			Calls.Add("Read");
			return Task.FromResult(_row++ < Rows);
		}

		public override Task<bool> NextResultAsync(CancellationToken cancellationToken)
		{
			Tokens.Add(cancellationToken);
			Calls.Add("NextResult");
			return NextError is null
				? Task.FromResult(_result++ < MoreResults)
				: Task.FromException<bool>(NextError);
		}

		public override object GetValue(int ordinal)
		{
			Calls.Add("GetValue");
			return Value();
		}

		protected override void Dispose(bool disposing) => Calls.Add("Dispose");

		public override bool Read() => throw new NotSupportedException();

		public override bool NextResult() => throw new NotSupportedException();

		public override int Depth => 0;

		public override bool HasRows => Rows > 0;

		public override bool IsClosed => false;

		public override int RecordsAffected => -1;

		public override object this[int ordinal] => throw new NotSupportedException();

		public override object this[string name] => throw new NotSupportedException();

		public override bool GetBoolean(int ordinal) => throw new NotSupportedException();

		public override byte GetByte(int ordinal) => throw new NotSupportedException();

		public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();

		public override char GetChar(int ordinal) => throw new NotSupportedException();

		public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();

		public override string GetDataTypeName(int ordinal) => throw new NotSupportedException();

		public override DateTime GetDateTime(int ordinal) => throw new NotSupportedException();

		public override decimal GetDecimal(int ordinal) => throw new NotSupportedException();

		public override double GetDouble(int ordinal) => throw new NotSupportedException();

		public override IEnumerator GetEnumerator() => throw new NotSupportedException();

		public override Type GetFieldType(int ordinal) => throw new NotSupportedException();

		public override float GetFloat(int ordinal) => throw new NotSupportedException();

		public override Guid GetGuid(int ordinal) => throw new NotSupportedException();

		public override short GetInt16(int ordinal) => throw new NotSupportedException();

		public override int GetInt32(int ordinal) => throw new NotSupportedException();

		public override long GetInt64(int ordinal) => throw new NotSupportedException();

		public override string GetName(int ordinal) => throw new NotSupportedException();

		public override int GetOrdinal(string name) => throw new NotSupportedException();

		public override string GetString(int ordinal) => throw new NotSupportedException();

		public override int GetValues(object[] values) => throw new NotSupportedException();

		public override bool IsDBNull(int ordinal) => throw new NotSupportedException();
	}
}
