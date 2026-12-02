using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The captures on a bound call are extension methods of the kinds that run
// them (a write and a scalar), so a capture on a call made from Output does
// not compile, and on a scalar the type of the value comes only from a typed
// out declaration. Compiled in memory, as DbQueryBindingTests does.
[ExcludeFromCodeCoverage]
public static class BoundCallCaptureCompileTests
{
	static readonly Dictionary<string, ReportDiagnostic> Suppressed = new()
	{
		["CS1701"] = ReportDiagnostic.Suppress,
		["CS1702"] = ReportDiagnostic.Suppress,
	};

	static readonly Lazy<MetadataReference[]> References = new(static () =>
	{
		var paths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
		if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
		{
			foreach (string path in tpa.Split(Path.PathSeparator))
			{
				string file = Path.GetFileName(path);
				if (file.StartsWith("Open.Database.Extensions.", StringComparison.OrdinalIgnoreCase)
					&& !file.Equals("Open.Database.Extensions.Core.dll", StringComparison.OrdinalIgnoreCase))
				{
					continue;
				}

				paths.Add(path);
			}
		}

		paths.Add(typeof(DbQuery).Assembly.Location);
		return [.. paths.Select(static p => (MetadataReference)MetadataReference.CreateFromFile(p))];
	});

	const string Header = """
		#nullable enable
		using System;
		using System.Data.Common;
		using System.Threading.Tasks;
		using Open.Database.Extensions;
		readonly record struct Ids(int Id);
		sealed record Totals(int Total);
		static class Probe
		{
			static readonly DbNonQuery W = DbNonQuery.Procedure("dbo.P");
			static readonly ScalarDbQuery<int> S = DbQuery.Procedure("dbo.P").Scalar<int>();
			static readonly OutputDbNonQuery<int> O = W.Output<int>("total");
			static readonly OutputDbNonQuery<Totals> Mo = W.Output<Totals>();
			static readonly OutputDbNonQuery<Ids, int> T = W.Params<Ids>().Output<int>("total");
		""";

	static Diagnostic[] Errors(string body)
	{
		SyntaxTree tree = CSharpSyntaxTree.ParseText(
			Header + "\n" + body + "\n}\n",
			new CSharpParseOptions(LanguageVersion.Preview));
		var compilation = CSharpCompilation.Create(
			"CaptureProbe",
			[tree],
			References.Value,
			new CSharpCompilationOptions(
				OutputKind.DynamicallyLinkedLibrary,
				specificDiagnosticOptions: Suppressed,
				nullableContextOptions: NullableContextOptions.Enable));
		return [.. compilation
			.GetDiagnostics(TestContext.Current.CancellationToken)
			.Where(static d => d.Severity >= DiagnosticSeverity.Warning)];
	}

	static string Show(IEnumerable<Diagnostic> diagnostics)
		=> string.Join(" ; ", diagnostics.Select(static d => d.ToString()));

	[Theory]
	[InlineData("W.Using(c).CaptureOutput(out DbCapture<int> total, \"total\").ExecuteNonQueryAsync()")]
	[InlineData("W.Using(c).CaptureOutput(out DbCapture<Totals> totals).ExecuteNonQueryAsync()")]
	[InlineData("W.Using(c).CaptureOutput(out var total, 18, 2, \"total\").ExecuteNonQueryAsync()")]
	[InlineData("W.Using(c).CaptureOutput<int>(out var total, \"total\").ExecuteNonQueryAsync()")]
	[InlineData("W.Using(c).CaptureOutputDecimal(out var total, 18, 2, \"total\").ExecuteNonQueryAsync()")]
	[InlineData("W.Using(c).CaptureReturn(out DbCapture<int> code).ExecuteNonQueryAsync()")]
	[InlineData("W.Using(c).CaptureReturn<int>(out var code).ExecuteNonQueryAsync()")]
	[InlineData("S.Using(c).CaptureOutput(out DbCapture<int> total, \"total\").ExecuteScalarAsync()")]
	[InlineData("S.Using(c).CaptureOutput(out DbCapture<Totals> totals).ExecuteScalarAsync()")]
	[InlineData("S.Using(c).CaptureOutput(out var total, 18, 2, \"total\").ExecuteScalarAsync()")]
	[InlineData("S.Using(c).CaptureOutputDecimal(out var total, 18, 2, \"total\").ExecuteScalarAsync()")]
	[InlineData("S.Using(c).CaptureReturn(out DbCapture<int> code).ExecuteScalarAsync()")]
	[InlineData("S.AddParam(\"a\", 1).Using(c).CaptureOutput(out DbCapture<int> total, \"total\").AddParam(\"b\", 2).ExecuteScalarAsync()")]
	public static void TheTypedSpellings_CompileOnAWriteAndOnAScalar(string expression)
	{
		Diagnostic[] errors = Errors(
			"static void M(DbConnection c) { var call = " + expression + "; }");

		Assert.True(errors.Length == 0, Show(errors));
	}

	[Fact]
	public static void OnAScalar_ADecimalShapeWithTheScalarsTypeArgument_BindsTheDecimalForm()
	{
		// <int> is the scalar's T, so the capture is a DbCapture<decimal>.
		Diagnostic[] errors = Errors("""
			static void M(DbConnection c)
			{
				var call = S.Using(c).CaptureOutput<int>(out var t, 18, 2, "t");
				DbCapture<decimal> check = t;
			}
			""");

		Assert.True(errors.Length == 0, Show(errors));
	}

	[Theory]
	[InlineData("S.Using(c).CaptureOutput<int>(out var t, \"t\")")]
	[InlineData("S.Using(c).CaptureReturn<int>(out var r)")]
	[InlineData("O.Using(c).CaptureOutput(out DbCapture<int> t, \"t\")")]
	[InlineData("O.Using(c).CaptureReturn(out DbCapture<int> r)")]
	[InlineData("Mo.Using(c).CaptureOutput(out DbCapture<Totals> t)")]
	[InlineData("O.Using(c).CaptureOutput(out var t, 18, 2, \"t\")")]
	[InlineData("O.Using(c).CaptureOutputDecimal(out var t, 18, 2, \"t\")")]
	[InlineData("O.AddParam(\"a\", 1).Using(c).CaptureOutput(out DbCapture<int> t, \"t\")")]
	[InlineData("O.Using(c).AddParam(\"a\", 1).CaptureOutput(out DbCapture<int> t, \"t\")")]
	[InlineData("T.Using(c).AddParams(new Ids(1)).CaptureOutput(out DbCapture<int> t, \"t\")")]
	[InlineData("T.AddParams(new Ids(1)).Using(c).CaptureReturn(out DbCapture<int> r)")]
	public static void ACaptureOnACallMadeFromOutput_OrOnAScalarWithTheTypeArgument_DoesNotCompile(
		string expression)
	{
		Diagnostic[] errors = Errors(
			"static void M(DbConnection c) { var call = " + expression + "; }");

		Assert.NotEmpty(errors);
		Assert.All(
			errors,
			static d => Assert.True(
				d.Severity == DiagnosticSeverity.Error,
				d.ToString()));
		// Seen: the receiver is not one the extension takes (CS1929).
		Assert.True(
			errors.All(static d => d.Id == "CS1929"),
			Show(errors));
	}

	[Theory]
	[InlineData("c.StoredProcedure(\"p\")")]
	[InlineData("c.StoredProcedure(\"p\").Map<Totals>()")]
	public static void ADecimalShape_WithANonDecimalCapture_DoesNotCompile_OnACommandAndAMappedQuery(
		string receiver)
	{
		Diagnostic[] errors = Errors(
			"static void M(DbConnection c) { var call = " + receiver
			+ ".CaptureOutput(out DbCapture<int> x, 19, 4); }");

		Assert.NotEmpty(errors);
		Assert.Contains(errors, static d => d.Severity == DiagnosticSeverity.Error);
		Assert.True(
			// Seen: no argument converts to the decimal form (CS1503).
			errors.All(static d => d.Id == "CS1503"),
			Show(errors));
	}

	[Theory]
	[InlineData("c.StoredProcedure(\"p\")")]
	[InlineData("c.StoredProcedure(\"p\").Map<Totals>()")]
	public static void ADecimalShape_InfersADecimalCapture_OnACommandAndAMappedQuery(
		string receiver)
	{
		Diagnostic[] errors = Errors(
			"static void M(DbConnection c) { var call = " + receiver
			+ ".CaptureOutput(out var x, 19, 4); DbCapture<decimal> check = x; }");

		Assert.True(errors.Length == 0, Show(errors));
	}
}
