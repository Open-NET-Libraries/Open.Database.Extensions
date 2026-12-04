using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A schema lookup that is canceled and surfaces as an ArgumentException (or a
// NotSupportedException) must not be kept as "the provider reports no names":
// the metadata twin stores nothing in that case, and the next call must read
// the names again.
[ExcludeFromCodeCoverage]
public static class CanceledLookupTests
{
	// Cancels the caller's source inside the schema call of the first lookup and
	// throws the given failure; every later lookup answers @order_id.
	sealed class CancelingConnection(
		Func<Exception> failure,
		CancellationTokenSource toCancel) : DbConnection
	{
		public DerivedParameterNameTests.RecordingDbCommand Command { get; } = new();
		public int AsyncSchemaCalls { get; private set; }

		[AllowNull]
		public override string ConnectionString { get; set; } = "";
		public override string Database => "fake";
		public override string DataSource { get; } = NameServer.Unique();
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Open() { }
		public override void Close() { }
		protected override DbTransaction BeginDbTransaction(
			IsolationLevel isolationLevel)
			=> throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => Command;

		public override DataTable GetSchema(
			string collectionName,
			string?[] restrictionValues)
			=> throw new InvalidOperationException("the async path was expected");

		public override Task<DataTable> GetSchemaAsync(
			string collectionName,
			string?[] restrictionValues,
			CancellationToken cancellationToken)
		{
			AsyncSchemaCalls++;
			if (AsyncSchemaCalls == 1)
			{
				toCancel.Cancel();
				throw failure();
			}

			DataTable table = ProcedureParametersTable.Create();
			table.Rows.Add("dbo", "proc", 1, "@order_id");
			return Task.FromResult(table);
		}
	}

	public static TheoryData<Exception> Failures => new()
	{
		new ArgumentException("canceled inside the provider"),
		new NotSupportedException(),
	};

	[Theory]
	[MemberData(nameof(Failures), DisableDiscoveryEnumeration = true)]
	public static async Task ACanceledLookup_IsNotRemembered(
		Exception failure)
	{
		const int orderId = 5;
		using var source = new CancellationTokenSource();
		var connection = new CancelingConnection(() => failure, source);
		string procedure = ParameterNameHarness.NewProcedure();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			() => new ExpressiveDbCommand(
					connection, CommandType.StoredProcedure, procedure)
				.AddParam(orderId)
				.ExecuteNonQueryAsync(source.Token)
				.AsTask());

		Assert.Equal(1, connection.AsyncSchemaCalls);
		connection.Command.Sent.Clear();

		await new ExpressiveDbCommand(
				connection, CommandType.StoredProcedure, procedure)
			.AddParam(orderId)
			.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

		Assert.Equal(2, connection.AsyncSchemaCalls);
		Assert.Equal(
			["@order_id"],
			connection.Command.Sent.Select(p => p.ParameterName));
	}
}
