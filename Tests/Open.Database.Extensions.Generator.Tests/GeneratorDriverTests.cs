using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using System.Data;
using System.Reflection;

namespace Open.Database.Extensions.Generator.Tests;

/// <summary>The generator run here over a consumer's source, for what the test project's own build cannot set up.</summary>
public class GeneratorDriverTests
{
	static readonly CSharpParseOptions Parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.CSharp12)
		.WithFeatures([new("InterceptorsNamespaces", MapGenerator.GeneratedNamespace)]);

	const string PartialConsumer = """
		using Open.Database.Extensions;
		using Open.Database.Extensions.Synchronous;
		public partial class Post { public Post() { } public int Id { get; set; } }
		public static class Reads { public static int Read(System.Data.IDataReader reader) => reader.Map<Post>().ToList()[0].Id; }
		""";

	const string AliasConsumer = """
		extern alias Lib;
		using Open.Database.Extensions;
		public class Post { public int Id { get; set; } public Lib::Kind[]? Kinds { get; set; } }
		public static class Reads { public static object Read(System.Data.IDbCommand command) => command.Map<Post>(); }
		""";

	static CSharpCompilation Compile(string name, string source, params MetadataReference[] more)
		=> CSharpCompilation.Create(
			name,
			[CSharpSyntaxTree.ParseText(source, Parse, name + ".cs", cancellationToken: TestContext.Current.CancellationToken)],
			[
				.. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
					.Split(Path.PathSeparator)
					.Select(static path => MetadataReference.CreateFromFile(path)),
				.. more,
			],
			new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

	// The generators see the same input: none sees what another adds. What the first (the ODX generator) wrote is returned as text.
	static (Compilation Built, string Generated) Generate(Compilation compilation, params ISourceGenerator[] others)
	{
		GeneratorDriver run = CSharpGeneratorDriver.Create([new MapGenerator().AsSourceGenerator(), .. others], parseOptions: Parse);
		run = run.RunGeneratorsAndUpdateCompilation(compilation, out Compilation built, out _, TestContext.Current.CancellationToken);
		Assert.Empty(built.GetDiagnostics(TestContext.Current.CancellationToken).Where(static d => d.Severity == DiagnosticSeverity.Error));
		return (built, string.Concat(run.GetRunResult().Results[0].GeneratedSources.Select(static s => s.SourceText.ToString())));
	}

	static byte[] Emit(Compilation compilation)
	{
		using var image = new MemoryStream();
		Assert.True(compilation.Emit(image, cancellationToken: TestContext.Current.CancellationToken).Success);
		return image.ToArray();
	}

	// A long column into an int member tells the two apart: the runtime map converts it, a generated reader refuses it.
	static object? ReadLongAsId(byte[] image)
	{
		var table = new DataTable();
		table.Columns.Add("Id", typeof(long));
		table.Rows.Add(7L);
		using DataTableReader reader = table.CreateDataReader();
		return Assembly.Load(image).GetType("Reads")!.GetMethod("Read")!.Invoke(null, [reader]);
	}

	[Fact]
	public void A_constructor_another_generator_added_leaves_the_partial_model_to_the_runtime_map()
	{
		CSharpCompilation compilation = Compile("partial_consumer", PartialConsumer);

		(Compilation alone, _) = Generate(compilation);
		var refused = Assert.Throws<TargetInvocationException>(() => ReadLongAsId(Emit(alone)));
		Assert.IsType<ValueMappingException>(refused.InnerException);

		(Compilation added, string generated) = Generate(compilation, new AddsConstructor().AsSourceGenerator());
		Assert.Contains("RowMap<global::Post>", generated, StringComparison.Ordinal);
		Assert.Equal(7, ReadLongAsId(Emit(added)));
	}

	[Fact]
	public void A_member_type_behind_an_extern_alias_alone_leaves_the_model_to_the_runtime_map()
	{
		byte[] library = Emit(Compile("aliased_library", "public enum Kind { None }"));

		string With(params string[] aliases)
			=> Generate(Compile("aliased_consumer", AliasConsumer, MetadataReference.CreateFromImage(library).WithAliases(aliases))).Generated;

		// Under the global alias too, the generated file can name the type.
		Assert.Contains("RowMap<global::Post>", With("global", "Lib"), StringComparison.Ordinal);
		Assert.DoesNotContain("RowMap<global::Post>", With("Lib"), StringComparison.Ordinal);
	}

	// A second source generator: it gives the partial model a constructor the ODX generator cannot see.
	sealed class AddsConstructor : IIncrementalGenerator
	{
		public void Initialize(IncrementalGeneratorInitializationContext context)
			=> context.RegisterSourceOutput(context.CompilationProvider, static (output, _)
				=> output.AddSource("Added.g.cs", "public partial class Post { public Post(int id) : this() => Id = id; }"));
	}
}
