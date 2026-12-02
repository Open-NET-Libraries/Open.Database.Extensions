using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

#nullable enable

namespace Open.Database.Extensions.Tests;

// A constant zero of type byte on the SQL Server command used to bind to the
// direction overload. The release notes say it is now an ambiguous call
// (CS0121), and what to pass instead; this compiles the three shapes.
[ExcludeFromCodeCoverage]
public static class ParameterByteZeroCompileTests
{
	static readonly Lazy<MetadataReference[]> References = new(static () =>
	{
		var paths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
		if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
		{
			foreach (string path in tpa.Split(Path.PathSeparator))
			{
				// The legacy adapter defines types of the same name as the SQL
				// Server package (CS0433): only the package is referenced.
				string file = Path.GetFileName(path);
				if (file.Equals(
						"Open.Database.Extensions.SqlClient.dll",
						StringComparison.OrdinalIgnoreCase))
				{
					continue;
				}

				paths.Add(path);
			}
		}

		return [.. paths.Select(static p =>
			(MetadataReference)MetadataReference.CreateFromFile(p))];
	});

	static string[] ErrorIds(string body)
	{
		string source = "using System.Data;\n"
			+ "using Open.Database.Extensions;\n"
			+ "static class Probe\n{\n"
			+ "\tstatic void M(ExpressiveSqlCommand c) { " + body + " }\n}\n";
		var compilation = CSharpCompilation.Create(
			"ByteZeroProbe",
			[CSharpSyntaxTree.ParseText(
				source,
				new CSharpParseOptions(LanguageVersion.Preview))],
			References.Value,
			new CSharpCompilationOptions(
				OutputKind.DynamicallyLinkedLibrary,
				specificDiagnosticOptions: new Dictionary<string, ReportDiagnostic>
				{
					["CS1701"] = ReportDiagnostic.Suppress,
					["CS1702"] = ReportDiagnostic.Suppress,
				}));
		return [.. compilation
			.GetDiagnostics(TestContext.Current.CancellationToken)
			.Where(static d => d.Severity == DiagnosticSeverity.Error)
			.Select(static d => d.Id)];
	}

	[Fact]
	public static void ConstantByteZero_WithoutAType_IsAnAmbiguousCall()
		=> Assert.Equal(["CS0121"], ErrorIds("c.AddParam(\"x\", (byte)0);"));

	[Fact]
	public static void AByteVariable_OrAGivenType_Compiles()
	{
		Assert.Empty(ErrorIds("byte b = 0; c.AddParam(\"x\", b);"));
		Assert.Empty(ErrorIds(
			"c.AddParam(\"x\", (byte)0, SqlDbType.TinyInt);"));
	}
}
