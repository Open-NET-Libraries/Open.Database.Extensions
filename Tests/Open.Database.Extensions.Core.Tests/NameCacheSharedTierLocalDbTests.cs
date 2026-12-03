extern alias mssql;

using Microsoft.Data.SqlClient;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The shared tier against SQL Server: what a schema-qualified name means for logins with different default schemas, and what a login that may only
// execute a procedure can see of it. A login is a database user without a login, entered with EXECUTE AS USER on a connection of its own: a name is
// resolved by the user's default schema and the metadata a user sees by the user's permissions, whichever way the user got in. Skipped without LocalDB
// (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class NameCacheSharedTierLocalDbTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	// Schemas, users and procedures made for one test and dropped when it ends.
	sealed class Scene : IDisposable
	{
		readonly List<string> _drops = [];

		public Scene()
		{
			string id = Guid.NewGuid().ToString("N")[..12];
			Procedure = "p_" + id;
			First = "d1_" + id;
			Second = "d2_" + id;
			Shared = "s_" + id;
			ExecuteOnly = "ode_u3_" + id;
			foreach (string schema in new[] { First, Second, Shared })
			{
				Run($"create schema [{schema}]");
				_drops.Add($"drop schema if exists [{schema}]");
			}
		}

		/// <summary>Gets the name of the procedure in each schema.</summary>
		public string Procedure { get; }

		/// <summary>Gets the default schema of the first user.</summary>
		public string First { get; }

		/// <summary>Gets the default schema of the second user.</summary>
		public string Second { get; }

		/// <summary>Gets the schema both users name when they give one.</summary>
		public string Shared { get; }

		/// <summary>Gets the user that may only execute one procedure.</summary>
		public string ExecuteOnly { get; }

		public static void Run(string sql) => LocalDbFixture.Execute(sql);

		public string AddUser(string name, string defaultSchema)
		{
			Run($"create user [{name}] without login with default_schema = [{defaultSchema}]");
			_drops.Insert(0, $"drop user if exists [{name}]");
			return name;
		}

		public void AddProcedure(string schema, string parameter, string answer)
		{
			Run($"create procedure [{schema}].[{Procedure}] {parameter} as select '{answer}' as which");
			_drops.Insert(0, $"drop procedure if exists [{schema}].[{Procedure}]");
		}

		public void Dispose()
		{
			foreach (string drop in _drops) Run(drop);
		}
	}

	// A connection of its own (not pooled, so nothing of the impersonation outlives it) that acts as a database user.
	static async Task<SqlConnection> OpenAs(string user)
	{
		var builder = new SqlConnectionStringBuilder(LocalDbFixture.ConnectionString) { Pooling = false };
		var connection = new SqlConnection(builder.ConnectionString);
		await connection.OpenAsync(Token);
		await using SqlCommand command = connection.CreateCommand();
		command.CommandText = $"execute as user = '{user}'";
		await command.ExecuteNonQueryAsync(Token);
		return connection;
	}

	static string? Which(SqlConnection connection, string procedure, string member)
		=> connection.StoredProcedure(procedure)
			.AddParam(value: 1, expression: member)
			.ExecuteScalar<string>();

	static bool IsShared(string procedure)
		=> ProcedureParameterNames.Shared.ByProcedure.Keys.Any(key => key.Procedure == procedure);

	// Two logins whose default schemas differ, each with a procedure of the same name in its own schema, and a third schema with another: a name with a
	// schema is the one procedure for both, with the same names, and is shared; the name without one is each login's own procedure, and is not.
	[Fact]
	public static async Task TwoLoginsWithDifferentDefaultSchemas_ShareASchemaQualifiedProcedure_AndEachGetsItsOwnUnqualifiedOne()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using var scene = new Scene();
		string one = scene.AddUser("ode_u1_" + scene.Procedure, scene.First);
		string two = scene.AddUser("ode_u2_" + scene.Procedure, scene.Second);
		scene.AddProcedure(scene.First, "@alpha int", "first");
		scene.AddProcedure(scene.Second, "@beta int", "second");
		scene.AddProcedure(scene.Shared, "@region int", "shared");
		Scene.Run($"grant execute on schema::[{scene.First}] to [{one}]");
		Scene.Run($"grant execute on schema::[{scene.Second}] to [{two}]");
		Scene.Run($"grant execute on schema::[{scene.Shared}] to [{one}]");
		Scene.Run($"grant execute on schema::[{scene.Shared}] to [{two}]");
		string qualified = $"{scene.Shared}.{scene.Procedure}";

		await using SqlConnection first = await OpenAs(one);
		await using SqlConnection second = await OpenAs(two);

		Assert.Equal("shared", Which(first, qualified, "filter.Region"));
		Assert.True(IsShared(qualified));
		Assert.Equal("shared", Which(second, qualified, "filter.Region"));

		// Each login's own procedure of that name, by the names it declares: another login's names would not fit.
		Assert.Equal("first", Which(first, scene.Procedure, "filter.Alpha"));
		Assert.Equal("second", Which(second, scene.Procedure, "filter.Beta"));
		Assert.False(IsShared(scene.Procedure));
	}

	// A login that may only execute one procedure: the schema lookup answers with its parameters (observed on SQL Server), so such a login reads the names
	// as any other and is not given an empty answer. Pinned because the docs say what a shared set shows to a login with no right on the procedure.
	[Fact]
	public static async Task ALoginThatMayOnlyExecuteAProcedure_SeesItsParametersInTheSchemaLookup()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using var scene = new Scene();
		string user = scene.AddUser(scene.ExecuteOnly, "dbo");
		scene.AddProcedure(scene.Shared, "@region int, @other int = 0", "shared");
		Scene.Run($"grant execute on object::[{scene.Shared}].[{scene.Procedure}] to [{user}]");

		await using SqlConnection connection = await OpenAs(user);
		using DataTable table = connection.GetSchema("ProcedureParameters", [null, scene.Shared, scene.Procedure, null]);

		// SQL Server reports both parameters to a user whose only right on the procedure is EXECUTE.
		Assert.Equal(2, table.Rows.Count);
		Assert.Equal(["@region", "@other"], table.Rows.Cast<DataRow>().OrderBy(row => Convert.ToInt32(row["ORDINAL_POSITION"], System.Globalization.CultureInfo.InvariantCulture)).Select(row => (string)row["PARAMETER_NAME"]));
	}
}
