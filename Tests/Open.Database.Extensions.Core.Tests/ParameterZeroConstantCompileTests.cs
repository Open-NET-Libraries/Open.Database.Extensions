using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

#nullable enable

namespace Open.Database.Extensions.Tests;

// A constant zero converts to any enum. These compile calls on the SQL Server command: a constant zero is a value,
// and a database type or a direction given alone still binds to the overload that is a compile error.
[ExcludeFromCodeCoverage]
public static class ParameterZeroConstantCompileTests
{
	static readonly Lazy<MetadataReference[]> References = new(static () =>
	{
		var paths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
		if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
		{
			foreach (string path in tpa.Split(Path.PathSeparator))
			{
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
			"ZeroConstantProbe",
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

	[Theory]
	[InlineData("0f")]
	[InlineData("0d")]
	[InlineData("0m")]
	[InlineData("(byte)0")]
	[InlineData("(sbyte)0")]
	[InlineData("(short)0")]
	[InlineData("(ushort)0")]
	[InlineData("0u")]
	[InlineData("0UL")]
	public static void AConstantZero_Compiles(string zero)
	{
		Assert.Empty(ErrorIds($"c.AddParam(\"x\", {zero});"));
		Assert.Empty(ErrorIds($"c.AddParamIf(true, \"x\", {zero});"));
	}

	[Theory]
	[InlineData("DbType.Int32", "SqlDbType.Int")]
	[InlineData("ParameterDirection.Output", "ParameterDirection.Output")]
	public static void AnEnumGivenAlone_IsStillRefused(string onCommand, string onSqlCommand)
	{
		// CS0619: the obsolete-as-error overload was chosen.
		Assert.Equal(["CS0619"], ErrorIds($"ExpressiveCommand o = null!; o.AddParam(\"x\", {onCommand});"));
		Assert.Equal(["CS0619"], ErrorIds($"c.AddParam(\"x\", {onSqlCommand});"));
	}

	[Fact]
	public static void AByteVariable_OrAGivenType_Compiles()
	{
		Assert.Empty(ErrorIds("byte b = 0; c.AddParam(\"x\", b);"));
		Assert.Empty(ErrorIds(
			"c.AddParam(\"x\", (byte)0, SqlDbType.TinyInt);"));
	}
}
