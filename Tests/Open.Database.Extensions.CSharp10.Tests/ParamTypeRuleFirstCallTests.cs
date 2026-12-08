using Microsoft.Data.SqlClient;
using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Open.Database.Extensions.CSharp10.Tests;

// Design 9.2 item 11: in a C# 10 project the first procedure call, made before any member of the SQL Server package is used,
// is bound by its value alone, and the first call after one is used has the procedure's declared type and size.
// It needs a real SqlConnection (the package speaks for no other class): SQL Server LocalDB, skipped when there is none,
// or a failure when ODX_REQUIRE_SQL is set.
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleFirstCallTests
{
	const string ConnectionString = @"Server=(localdb)\MSSQLLocalDB;Database=tempdb;Integrated Security=true;Encrypt=False;Connect Timeout=20";

	const string Package = "Open.Database.Extensions.MSSqlClient";

	static bool PackageLoaded
		=> AppDomain.CurrentDomain.GetAssemblies().Any(a => a.GetName().Name == Package);

	[Fact]
	public static async Task TheProcedureAnswers_OnlyFromTheFirstUseOfAPackageMember()
	{
		CancellationToken token = TestContext.Current.CancellationToken;
		await using SqlConnection connection = await Open(token);
		string procedure = $"dbo.odx_cs10_{Guid.NewGuid():N}";
		await Run(connection, $"CREATE PROCEDURE {procedure} @Via varchar(32) AS SELECT 1;", token);
		try
		{
			var sent = new List<(SqlDbType Type, int Size)>();
			DbNonQuery save = DbNonQuery
				.Procedure(procedure)
				.ParamType("Via", p => sent.Add((((SqlParameter)p).SqlDbType, p.Size)));
			const string via = "abc";

			Assert.False(PackageLoaded, "The package was loaded before the first call: the test proves nothing.");
			await save.Using(connection).AddParam(via).ExecuteNonQueryAsync(token);

			UseThePackage();
			Assert.True(PackageLoaded);
			await save.Using(connection).AddParam(via).ExecuteNonQueryAsync(token);

			Assert.Equal(new[] { (SqlDbType.NVarChar, 3), (SqlDbType.VarChar, 32) }, sent);
		}
		finally
		{
			await Run(connection, $"DROP PROCEDURE {procedure};", CancellationToken.None);
		}
	}

	// Kept apart, so that nothing of the package is touched before this runs.
	[MethodImpl(MethodImplOptions.NoInlining)]
	static void UseThePackage()
		=> _ = DbNonQuery.Text("select 1").ParamType("x", SqlDbType.Int);

	static async Task<SqlConnection> Open(CancellationToken token)
	{
		var connection = new SqlConnection(ConnectionString);
		try
		{
			await connection.OpenAsync(token);
			return connection;
		}
		catch (Exception ex) when (ex is SqlException or InvalidOperationException or PlatformNotSupportedException)
		{
			await connection.DisposeAsync();
			string reason = $"SQL Server LocalDB is not available on this machine ({ex.GetType().Name}).";
			if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("ODX_REQUIRE_SQL"))) Assert.Fail(reason);
			Assert.Skip(reason);
			throw;
		}
	}

	static async Task Run(SqlConnection connection, string sql, CancellationToken token)
	{
		await using SqlCommand command = connection.CreateCommand();
		command.CommandText = sql;
		await command.ExecuteNonQueryAsync(token);
	}
}
