using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using System.Globalization;

namespace Open.Database.Extensions.Generator.Tests;

/// <summary>
/// The generator runs under the culture of the machine that builds, and some cultures write a minus sign that C# does not read. The
/// generator is run here over a consumer's source under such cultures, and what it writes must compile.
/// </summary>
public class CultureTests
{
	const string Consumer = """
		using Open.Database.Extensions;
		public class Post { public int Id { get; set; } public string Title { get; set; } = ""; }
		public static class Reads { public static object Read(System.Data.IDbCommand command) => command.Map<Post>(); }
		""";

	[Theory]
	[InlineData("sv-SE")]
	[InlineData("nb-NO")]
	[InlineData("fa-IR")]
	public void The_generated_file_compiles_under_the_culture(string culture)
	{
		CultureInfo before = CultureInfo.CurrentCulture;
		try
		{
			CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(culture);

			CSharpParseOptions parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.CSharp12)
				.WithFeatures([new("InterceptorsNamespaces", MapGenerator.GeneratedNamespace)]);
			IEnumerable<MetadataReference> references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
				.Split(Path.PathSeparator)
				.Select(static path => MetadataReference.CreateFromFile(path));
			var compilation = CSharpCompilation.Create(
				"consumer",
				[CSharpSyntaxTree.ParseText(Consumer, parse, "Consumer.cs", cancellationToken: TestContext.Current.CancellationToken)],
				references,
				new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

			GeneratorDriver run = CSharpGeneratorDriver.Create([new MapGenerator().AsSourceGenerator()], parseOptions: parse);
			run = run.RunGeneratorsAndUpdateCompilation(compilation, out Compilation built, out _, TestContext.Current.CancellationToken);

			Assert.Single(run.GetRunResult().GeneratedTrees, static tree => tree.FilePath.EndsWith("OdxMaps.g.cs", StringComparison.Ordinal));
			Assert.Empty(built.GetDiagnostics(TestContext.Current.CancellationToken).Where(static d => d.Severity == DiagnosticSeverity.Error));
		}
		finally
		{
			CultureInfo.CurrentCulture = before;
		}
	}
}
