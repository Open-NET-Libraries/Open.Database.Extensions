using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// What the library remembers about a schema-qualified procedure is kept for the whole process,
// by server, database, kind of connection and procedure text (ProcedureParameterNames.Shared).
// A fake connection that always reports the same server, or a test that uses a procedure name
// the harness also hands out, can find the names another test left, so it passes or fails by
// the order the tests ran in. These tests read the test project's own source files and fail
// when either comes back.
[ExcludeFromCodeCoverage]
public static partial class SharedTierIsolationTests
{
	// A server name written as a string literal: as an expression body or as an initializer.
	[GeneratedRegex(@"\bstring\s+DataSource\s*(?:=>|\{\s*get;\s*\}\s*=)\s*""(?<name>[^""]*)""")]
	private static partial Regex FixedServerName();

	// A procedure name of the kind ParameterNameHarness.NewProcedure hands out, not as the end of
	// a longer name (a database part makes it another text).
	[GeneratedRegex(@"(?<![\w.])dbo\.names\d")]
	private static partial Regex HarnessProcedureName();

	// The files whose fake connection reports an empty server name, and why that is safe: a
	// connection that names no server is never told apart from another, so the library keeps
	// nothing of it in the shared tier. Any other fixed name is the harness's to hand out
	// (NameServer.Unique).
	static readonly Dictionary<string, string> NoServerAllowed = new()
	{
		["ConfigureAwaitTests.cs"] = "GatedConnection: reports no server, and never creates a command.",
	};

	static IEnumerable<string> SourceFiles([CallerFilePath] string here = "")
	{
		string? directory = Path.GetDirectoryName(here);
		if (directory is null || !Directory.Exists(directory))
		{
			throw new InvalidOperationException(
				$"The test project's source folder '{directory}' is not there. This test reads the .cs files of Open.Database.Extensions.Core.Tests: run it from a build made in the repository.");
		}

		string separator = Path.DirectorySeparatorChar.ToString();
		return Directory.EnumerateFiles(directory, "*.cs", SearchOption.AllDirectories)
			.Where(path => !path.Contains(separator + "obj" + separator)
				&& !path.Contains(separator + "bin" + separator));
	}

	[Fact]
	public static void NoFakeConnection_ReportsAFixedServerName()
	{
		List<string> found = [];
		foreach (string path in SourceFiles())
		{
			string file = Path.GetFileName(path);
			foreach (Match match in FixedServerName().Matches(File.ReadAllText(path)))
			{
				string name = match.Groups["name"].Value;
				if (name.Length == 0 && NoServerAllowed.ContainsKey(file)) continue;

				found.Add($"{file}: DataSource is the fixed name \"{name}\"");
			}
		}

		Assert.True(
			found.Count == 0,
			"A fake connection reports a fixed server name, so a procedure name another test used on a fake of the same name can be found there already remembered, and the result depends on the order the tests run in. Report a name of the test's own: DataSource { get; } = NameServer.Unique(), or a name made once for a rig that hands out several connections. Found: "
			+ string.Join("; ", found));
	}

	[Fact]
	public static void NoTestUses_AProcedureNameTheHarnessHandsOut()
	{
		List<string> found = [];
		foreach (string path in SourceFiles())
		{
			if (HarnessProcedureName().IsMatch(File.ReadAllText(path)))
			{
				found.Add(Path.GetFileName(path));
			}
		}

		Assert.True(
			found.Count == 0,
			"A test uses a procedure name of the form ParameterNameHarness.NewProcedure hands out (dbo.names followed by a number), so it can meet the names remembered for another test's procedure. Use a name of its own, or call ParameterNameHarness.NewProcedure. Found in: "
			+ string.Join(", ", found));
	}
}
