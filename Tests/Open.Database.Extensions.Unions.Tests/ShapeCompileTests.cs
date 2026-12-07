using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Open.Database.Extensions.Unions.Tests;

// What the compiler says about the union: a switch with three arms is exhaustive and one arm fewer warns,
// a nullable T asks for the null arm, a null literal does not convert, and a consumer with the default language settings can switch.
// Compiled in memory with Roslyn, as the Core tests compile their call shapes.
[ExcludeFromCodeCoverage]
public static class ShapeCompileTests
{
	static readonly Lazy<MetadataReference[]> References = new(static () =>
	{
		var paths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
		if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
		{
			foreach (string path in tpa.Split(Path.PathSeparator))
			{
				// The test assembly itself is not a reference of the code compiled here.
				if (Path.GetFileName(path).StartsWith("Open.Database.Extensions.Unions.Tests", StringComparison.OrdinalIgnoreCase))
				{
					continue;
				}

				paths.Add(path);
			}
		}

		paths.Add(typeof(DbResult<>).Assembly.Location);
		return [.. paths.Select(static p => (MetadataReference)MetadataReference.CreateFromFile(p))];
	});

	const string Header = """
		#nullable enable
		using System;
		using System.Collections.Generic;
		using System.Threading.Tasks;
		using Open.Database.Extensions;
		sealed record Post(int Id, string Title);
		static class Probe
		{
		""";

	// The warnings and errors of a class body, with the language version given (null: the compiler's default).
	internal static Diagnostic[] Diagnose(string body, LanguageVersion? version = null, string usings = "")
	{
		SyntaxTree tree = CSharpSyntaxTree.ParseText(
			usings + "\n" + Header + "\n" + body + "\n}\n",
			new CSharpParseOptions(version ?? LanguageVersion.Default));
		var compilation = CSharpCompilation.Create(
			"UnionProbe",
			[tree],
			References.Value,
			new CSharpCompilationOptions(
				OutputKind.DynamicallyLinkedLibrary,
				specificDiagnosticOptions: new Dictionary<string, ReportDiagnostic>
				{
					["CS1701"] = ReportDiagnostic.Suppress,
					["CS1702"] = ReportDiagnostic.Suppress,
				},
				nullableContextOptions: NullableContextOptions.Enable));
		return [.. compilation
			.GetDiagnostics(TestContext.Current.CancellationToken)
			.Where(static d => d.Severity >= DiagnosticSeverity.Warning)];
	}

	internal static string Show(IEnumerable<Diagnostic> diagnostics)
		=> string.Join(" ; ", diagnostics.Select(static d => d.ToString()));

	[Fact]
	public static void ASwitchWithThreeArms_IsExhaustive_WithNoWarning()
	{
		Diagnostic[] found = Diagnose("""
			static string M(DbResult<Post> r)
				=> r switch
				{
					Post p => p.Title,
					None => "none",
					Exception e => e.Message,
				};
			""");

		Assert.True(found.Length == 0, Show(found));
	}

	[Theory]
	[InlineData("None => \"none\",", "Exception e => e.Message,")]
	[InlineData("Post p => p.Title,", "Exception e => e.Message,")]
	[InlineData("Post p => p.Title,", "None => \"none\",")]
	public static void ASwitchWithAnArmFewer_WarnsItIsNotExhaustive(
		string firstArm,
		string secondArm)
	{
		Diagnostic[] found = Diagnose($$"""
			static string M(DbResult<Post> r)
				=> r switch
				{
					{{firstArm}}
					{{secondArm}}
				};
			""");

		Assert.Contains(found, static d => d.Id == "CS8509");
	}

	[Fact]
	public static void ASwitchOnANullableT_WithoutTheNullArm_WarnsCS8655()
	{
		Diagnostic[] found = Diagnose("""
			static string M(DbResult<string?> r)
				=> r switch
				{
					string s => s,
					None => "none",
					Exception e => e.Message,
				};
			""");

		Assert.Contains(found, static d => d.Id == "CS8655");
		Assert.DoesNotContain(found, static d => d.Severity == DiagnosticSeverity.Error);
	}

	[Fact]
	public static void ASwitchOnANullableT_WithTheNullArm_IsExhaustive()
	{
		Diagnostic[] found = Diagnose("""
			static string M(DbResult<string?> r)
				=> r switch
				{
					string s => s,
					null => "found NULL",
					None => "none",
					Exception e => e.Message,
				};
			""");

		Assert.True(found.Length == 0, Show(found));
	}

	[Fact]
	public static void ANullLiteral_DoesNotConvertToAResultOfANullableString()
	{
		Diagnostic[] found = Diagnose(
			"static void M() { DbResult<string?> r = null; }");

		Assert.Contains(found, static d => d.Id == "CS0037");
		Assert.Contains(found, static d => d.Severity == DiagnosticSeverity.Error);
	}

	[Fact]
	public static void ASwitchWithADiscardArm_And_AnIsPattern_Compile()
	{
		Diagnostic[] found = Diagnose("""
			static string M(DbResult<Post> r)
				=> r switch
				{
					Post p => p.Title,
					_ => "other",
				};
			static bool IsNone(DbResult<Post> r) => r is None;
			static bool IsPost(DbResult<Post> r) => r is Post;
			static bool IsFailure(DbResult<Post> r) => r is Exception;
			""");

		Assert.True(found.Length == 0, Show(found));
	}

	[Fact]
	public static void AConsumerWithTheDefaultLanguageVersion_CanSwitchOnTheUnion()
	{
		// A11.4: the compiler's own default language version, with no preview setting.
		Diagnostic[] found = Diagnose(
			"""
			static string M(DbResult<Post> r)
				=> r switch
				{
					Post p => p.Title,
					None => "none",
					Exception e => e.Message,
				};
			""",
			LanguageVersion.Default);

		Assert.True(found.Length == 0, Show(found));
	}

	[Fact]
	public static void TheThreeTryGetValueOverloads_NeedTheTypeWrittenOut()
	{
		// Builder note: `out var` does not bind against three overloads; the docs write the type.
		Diagnostic[] typed = Diagnose("""
			static void M(DbResult<Post> r)
			{
				if (r.TryGetValue(out Post? p)) { _ = p.Title; }
				if (r.TryGetValue(out None n)) { _ = n; }
				if (r.TryGetValue(out Exception? e)) { _ = e.Message; }
			}
			""");
		Diagnostic[] untyped = Diagnose(
			"static void M(DbResult<Post> r) { if (r.TryGetValue(out var x)) { } }");

		Assert.True(typed.Length == 0, Show(typed));
		Assert.Contains(untyped, static d => d.Severity == DiagnosticSeverity.Error);
	}
}
