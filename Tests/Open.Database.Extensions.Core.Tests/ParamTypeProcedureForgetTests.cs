extern alias mssql;

using System.Data.Common;
using System.Reflection;
using SqlException = Microsoft.Data.SqlClient.SqlException;
using SqlParamTypes = mssql::Open.Database.Extensions.SqlParamTypes;

#nullable enable

namespace Open.Database.Extensions.Tests;

// Which failures forget the cached parameters of a procedure (spec section 4 and 6.4): the number of lookups tells.
[Collection(ParamTypeProcedureCollection.Name)]
[ExcludeFromCodeCoverage]
public static class ParamTypeProcedureForgetTests
{
	public enum Site
	{
		SyncRows,
		AsyncRows,
		NonQuery,
		Output,
		Scalar,
		CaptureRows,
		FluentSync,
		FluentAsync,
		FluentRows,
		FluentRowsAsync,
	}

	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	static async Task Call(
		Site site,
		FactConnection connection,
		string procedure,
		Func<IDataRecord, int>? map = null)
	{
		map ??= static r => r.GetInt32(0);
		var values = new { data = "abc" };
		switch (site)
		{
			case Site.SyncRows:
				_ = DbQuery
					.Procedure(procedure)
					.Using(connection)
					.AddParams(values)
					.Map(map)
					.FirstOrDefault();
				return;

			case Site.AsyncRows:
				_ = await DbQuery
					.Procedure(procedure)
					.Using(connection)
					.AddParams(values)
					.Map(map)
					.FirstOrDefaultAsync(Token);
				return;

			case Site.NonQuery:
			case Site.Output:
				await FactCalls.Run((FactPath)site, connection, procedure, values);
				return;

			case Site.Scalar:
				_ = await DbQuery
					.Procedure(procedure)
					.Scalar<int>()
					.Using(connection)
					.AddParams(values)
					.ExecuteScalarAsync(Token);
				return;

			case Site.CaptureRows:
				_ = await DbQuery
					.Procedure(procedure)
					.Using(connection)
					.AddParams(values)
					.Map(map)
					.CaptureOutput(out DbCapture<int> _, "total")
					.ToListAsync(Token);
				return;
		}

		var command = new ExpressiveDbCommand(connection, CommandType.StoredProcedure, procedure)
			.AddParam(value: "abc", expression: "data");
		switch (site)
		{
			case Site.FluentSync:
				_ = command.ExecuteNonQuery();
				break;
			case Site.FluentAsync:
				_ = await command.ExecuteNonQueryAsync(Token);
				break;
			case Site.FluentRows:
				command.ExecuteReader(static r => r.Read());
				break;
			default:
				await command.ExecuteReaderAsync(static r => r.Read(), cancellationToken: Token);
				break;
		}
	}

	// One call that succeeds, then calls that fail with the failure: how many lookups were made in all.
	static async Task<int> Reads<TException>(Site site, TException failure, int calls)
		where TException : Exception
	{
		var server = new FactServer(FactRow.Of("@data", DbType.String, 20), FactRow.Total);
		FactConnection connection = server.Connect();
		string procedure = ParameterNameHarness.NewProcedure();
		await Call(site, connection, procedure);
		server.Failure = failure;

		for (int i = 0; i < calls; i++)
		{
			Exception ex = await Assert.ThrowsAnyAsync<Exception>(() => Call(site, connection, procedure));
			Assert.Same(failure, ex);
		}

		Assert.Equal(calls + 1, server.Runs.Count);
		server.Failure = null;
		await Call(site, connection, procedure);
		return server.Reads;
	}

	public static TheoryData<Site> Sites()
		=> [.. Enum.GetValues<Site>()];

	[Theory]
	[MemberData(nameof(Sites))]
	public static async Task AFailureTheProviderKnowsToPass_KeepsTheSet(Site site)
	{
		using var provider = new ProviderScope(new FactProvider());

		Assert.Equal(1, await Reads(site, new FactFailure(keep: true), 100));
	}

	[Theory]
	[MemberData(nameof(Sites))]
	public static async Task AnyOtherDatabaseFailure_ForgetsTheSet(Site site)
	{
		using var provider = new ProviderScope(new FactProvider());

		// Each failing call but the first reads again, and so does the call after the last.
		Assert.Equal(6, await Reads(site, new FactFailure(), 5));
	}

	[Theory]
	[MemberData(nameof(Sites))]
	public static async Task AFailureMarkedTransient_KeepsTheSet_WithOrWithoutAProvider(Site site)
	{
		using (var provider = new ProviderScope(new FactProvider()))
		{
			Assert.Equal(1, await Reads(site, new FactFailure(transient: true), 100));
		}

		using var none = new ProviderScope(null);
		Assert.Equal(1, await Reads(site, new FactFailure(transient: true), 100));
	}

	[Theory]
	[MemberData(nameof(Sites))]
	public static async Task WithoutAProvider_ADatabaseFailureForgets_AsBefore(Site site)
	{
		using var none = new ProviderScope(null);

		Assert.Equal(6, await Reads(site, new FactFailure(keep: true), 5));
	}

	[Theory]
	[MemberData(nameof(Sites))]
	public static async Task ACancellation_KeepsTheSet(Site site)
	{
		using var provider = new ProviderScope(new FactProvider());

		Assert.Equal(1, await Reads(site, new OperationCanceledException(), 100));
	}

	// ---- whatever the provider's execute throws -------------------------------

	public static TheoryData<Site> DefinitionSites()
		=> [.. Enum.GetValues<Site>().Where(static s => s < Site.FluentSync)];

	// A smallmoney parameter widened to money: the provider refuses the value itself, against the type read before.
	[Theory]
	[MemberData(nameof(DefinitionSites))]
	public static async Task AnExceptionOfTheProvidersExecute_Forgets_AndTheNextCallReadsAgain(Site site)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.String, 20), FactRow.Total);
		FactConnection connection = server.Connect();
		string procedure = ParameterNameHarness.NewProcedure();
		await Call(site, connection, procedure);
		server.Failure = new OverflowException();

		await Assert.ThrowsAsync<OverflowException>(() => Call(site, connection, procedure));
		Assert.Equal(1, server.Reads);

		server.Failure = null;
		server.Rows = [FactRow.Of("@data", DbType.String, 40), FactRow.Total];
		await Call(site, connection, procedure);
		Assert.Equal(40, server.Sent("data").Size);
		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[MemberData(nameof(DefinitionSites))]
	public static async Task EachFailingExecuteCostsOneRead_AndASuccessfulCallNone(Site site)
	{
		using var provider = new ProviderScope(new FactProvider());

		// One for the first call, then one after each of the five failures.
		Assert.Equal(6, await Reads(site, new OverflowException(), 5));
		Assert.Equal(6, await Reads(site, new InvalidOperationException(), 5));

		var server = new FactServer(FactRow.Of("@data", DbType.String, 20), FactRow.Total);
		FactConnection connection = server.Connect();
		string procedure = ParameterNameHarness.NewProcedure();
		await Call(site, connection, procedure);
		for (int i = 0; i < 5; i++)
		{
			server.Failure = new OverflowException();
			await Assert.ThrowsAsync<OverflowException>(() => Call(site, connection, procedure));
			server.Failure = null;
			for (int j = 0; j < 3; j++) await Call(site, connection, procedure);
		}

		Assert.Equal(6, server.Reads);
	}

	public static TheoryData<Site, bool> Mappings()
	{
		TheoryData<Site, bool> data = [];
		foreach (Site site in new[] { Site.SyncRows, Site.AsyncRows, Site.CaptureRows })
		{
			data.Add(site, false);
			data.Add(site, true);
		}

		return data;
	}

	// While the rows are read only a database failure forgets.
	[Theory]
	[MemberData(nameof(Mappings))]
	public static async Task AFailureWhileRowsAreMapped_ForgetsOnlyWhenItIsTheDatabases(Site site, bool database)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.String, 20), FactRow.Total) { ResultRows = 1 };
		FactConnection connection = server.Connect();
		string procedure = ParameterNameHarness.NewProcedure();
		await Call(site, connection, procedure);
		Exception failure = database ? new FactFailure() : new OverflowException();

		for (int i = 0; i < 5; i++)
		{
			Exception ex = await Assert.ThrowsAnyAsync<Exception>(() => Call(site, connection, procedure, _ => throw failure));
			Assert.Same(failure, ex);
		}

		await Call(site, connection, procedure);
		Assert.Equal(database ? 6 : 1, server.Reads);
	}

	// What comes back cannot be converted: a scalar, an output, a return code.
	[Theory]
	[InlineData(Site.Scalar)]
	[InlineData(Site.Output)]
	[InlineData(Site.NonQuery)]
	public static async Task AValueThatCannotBeConverted_KeepsTheSet(Site site)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.String, 20), FactRow.Total);
		FactConnection connection = server.Connect();
		string procedure = ParameterNameHarness.NewProcedure();

		Task Convert()
			=> site == Site.NonQuery
				? DbNonQuery
					.Procedure(procedure)
					.Using(connection)
					.AddParams(new { data = "abc" })
					.ExecuteReturnAsync<int>(Token)
					.AsTask()
				: Call(site, connection, procedure);

		await Convert();
		server.ScalarValue = "not a number";
		server.OutputValue = "not a number";

		for (int i = 0; i < 5; i++) _ = await Assert.ThrowsAnyAsync<Exception>(Convert);

		Assert.Equal(6, server.Runs.Count);
		Assert.Equal(1, server.Reads);
	}

	// ---- the SQL Server package's numbers -------------------------------------

	// SqlClient has no public way to make its exception.
	static SqlException Sql(int number)
	{
		Assembly assembly = typeof(SqlException).Assembly;
		Type errorType = assembly.GetType("Microsoft.Data.SqlClient.SqlError", throwOnError: true)!;
		ConstructorInfo constructor = errorType
			.GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)
			.OrderBy(static c => c.GetParameters().Length)
			.First();
		object?[] arguments = [.. constructor.GetParameters().Select(p =>
			p.Name == "infoNumber" ? number
			: p.ParameterType == typeof(string) ? "x"
			: p.ParameterType.IsValueType ? Activator.CreateInstance(p.ParameterType)
			: null)];
		object error = constructor.Invoke(arguments);

		Type collectionType = assembly.GetType("Microsoft.Data.SqlClient.SqlErrorCollection", throwOnError: true)!;
		object collection = Activator.CreateInstance(collectionType, nonPublic: true)!;
		_ = collectionType
			.GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)!
			.Invoke(collection, [error]);

		MethodInfo create = typeof(SqlException)
			.GetMethods(BindingFlags.Static | BindingFlags.NonPublic)
			.Where(static m => m.Name == "CreateException" && m.GetParameters().Length == 2)
			.First(m => m.GetParameters()[0].ParameterType == collectionType && m.GetParameters()[1].ParameterType == typeof(string));
		var exception = (SqlException)create.Invoke(null, [collection, "16.0"])!;
		Assert.Equal(number, exception.Number);
		return exception;
	}

	[Theory]
	[InlineData(-2, true)]
	[InlineData(1205, true)]
	[InlineData(1222, true)]
	[InlineData(8144, false)]
	[InlineData(2812, false)]
	[InlineData(0, false)]
	public static async Task SqlServer_KeepsTheSetOnATimeoutADeadlockAndALockTimeoutOnly(int number, bool keeps)
	{
		SqlException failure = Sql(number);
		Assert.Equal(keeps, SqlParamTypes.Instance.SaysNothingAboutParameters(failure));
		Assert.False(((DbException)failure).IsTransient);

		using var provider = new ProviderScope(SqlParamTypes.Instance);
		foreach (Site site in new[] { Site.SyncRows, Site.NonQuery, Site.Output, Site.FluentSync })
		{
			Assert.Equal(keeps ? 1 : 6, await Reads(site, failure, 5));
		}
	}

	[Fact]
	public static void SqlServer_KeepsNothingForAnotherProvidersFailure()
		=> Assert.False(SqlParamTypes.Instance.SaysNothingAboutParameters(new FactFailure(keep: true)));
}
