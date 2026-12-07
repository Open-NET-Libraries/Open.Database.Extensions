using Microsoft.Data.SqlClient;

namespace Open.Database.Extensions.Unions.Tests;

/// <summary>
/// SQL Server LocalDB for the tests that need a real server (output parameters, return codes, stored procedures and the cancellation of SqlClient, which SQLite has none of).
/// Call <see cref="SkipUnlessAvailable"/> first in such a test: it reports the test as skipped, not as passed or failed, when LocalDB cannot be reached, so the suite stays green on a machine without it.
/// Where a skip would hide a gap (continuous integration), set the environment variable named by <see cref="RequireVariable"/>: the same tests then fail, with the reason, instead of being skipped.
/// </summary>
/// <remarks>
/// The same convention as the fixture of the Core tests. Everything a test creates lives in <c>tempdb</c> under a name made unique by a new <see cref="Guid"/>, and is dropped when its <see cref="Scratch"/> is disposed.
/// <see cref="RequireVariable"/> wins over <see cref="ForceSkipVariable"/>: with both set the server tests fail.
/// </remarks>
[ExcludeFromCodeCoverage]
internal static class LocalDbFixture
{
	/// <summary>The environment variable that, when it has any value, skips every test that needs LocalDB.</summary>
	public const string ForceSkipVariable = "ODE_TEST_NO_LOCALDB";

	/// <summary>The environment variable that, when it has any value, makes every test that needs LocalDB fail instead of skip when LocalDB cannot be reached (or when <see cref="ForceSkipVariable"/> is set).</summary>
	public const string RequireVariable = "ODX_REQUIRE_SQL";

	/// <summary>The default instance every Visual Studio and SQL Server Express LocalDB install creates, working in <c>tempdb</c>.</summary>
	public const string ConnectionString = @"Server=(localdb)\MSSQLLocalDB;Database=tempdb;Integrated Security=true;Encrypt=False;Connect Timeout=20";

	static readonly Lazy<string?> Unavailable
		= new(Probe, LazyThreadSafetyMode.ExecutionAndPublication);

	// null when the server answered, else the reason the tests are skipped.
	static string? Probe()
	{
		if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable(ForceSkipVariable)))
		{
			return $"{ForceSkipVariable} is set: the tests that need SQL Server LocalDB are skipped.";
		}

		try
		{
			using var connection = new SqlConnection(ConnectionString);
			connection.Open();
			return null;
		}
		catch (Exception ex) when (ex is SqlException or InvalidOperationException or PlatformNotSupportedException or TimeoutException or ArgumentException)
		{
			return $"SQL Server LocalDB is not available on this machine ({ex.GetType().Name}); the tests that need it are skipped.";
		}
	}

	/// <summary>Skips the calling test (it is reported as skipped) when LocalDB cannot be reached, or fails it instead when <see cref="RequireVariable"/> is set.</summary>
	public static void SkipUnlessAvailable()
	{
		if (Unavailable.Value is not { } reason)
		{
			return;
		}

		if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable(RequireVariable)))
		{
			Assert.Fail($"{RequireVariable} is set, so a missing SQL Server is a failure, not a skip: {reason}");
		}

		Assert.Skip(reason);
	}

	/// <summary>A new, closed connection to LocalDB's <c>tempdb</c>. The caller disposes it.</summary>
	public static SqlConnection Create() => new(ConnectionString);

	/// <summary>A name no other test, and no earlier run, uses.</summary>
	public static string UniqueName(string prefix)
		=> $"{prefix}_{Guid.NewGuid():N}";

	/// <summary>Runs one statement on a connection of its own.</summary>
	public static void Execute(string sql)
	{
		using SqlConnection connection = Create();
		connection.Open();
		using SqlCommand command = connection.CreateCommand();
		command.CommandText = sql;
		command.ExecuteNonQuery();
	}

	/// <summary>A stored procedure with the given parameter list and body (the statements after <c>as</c>).</summary>
	public static Scratch CreateProcedureWithBody(
		string parameters,
		string body,
		string prefix = "ode_u")
	{
		string name = UniqueName(prefix);
		Execute($"create procedure dbo.[{name}] {parameters} as {body}");
		return new Scratch("procedure", name);
	}

	/// <summary>An object created in <c>tempdb</c> for one test. Disposing it drops the object.</summary>
	public sealed class Scratch(string kind, string name) : IDisposable
	{
		/// <summary>The object's name, without the schema.</summary>
		public string Name { get; } = name;

		public void Dispose() => Execute($"drop {kind} if exists dbo.[{Name}]");
	}
}
