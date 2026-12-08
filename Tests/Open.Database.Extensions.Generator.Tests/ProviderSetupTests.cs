using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.Loader;

namespace Open.Database.Extensions.Generator.Tests;

/// <summary>
/// The line that switches on a referenced provider package: when the generator writes it, what it says, and that a program compiled with it has
/// the SQL Server package switched on without ever using it.
/// </summary>
public class ProviderSetupTests
{
	const string Package = "Open.Database.Extensions.MSSqlClient";

	const string Core = "Open.Database.Extensions.Core";

	const string Hint = "OdxProviders.g.cs";

	const string Application = "public static class Program { public static void Main() { } }";

	static CancellationToken Token => TestContext.Current.CancellationToken;

	static CSharpParseOptions Parse(LanguageVersion version = LanguageVersion.CSharp11)
		=> CSharpParseOptions.Default.WithLanguageVersion(version);

	// Everything the tests run on, the SQL Server package only when asked for.
	static IEnumerable<MetadataReference> Platform(bool withPackage)
		=> ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
			.Split(Path.PathSeparator)
			.Where(path => withPackage || Path.GetFileNameWithoutExtension(path) != Package)
			.Select(static path => MetadataReference.CreateFromFile(path));

	static CSharpCompilation Compile(
		string name,
		string source,
		bool withPackage,
		OutputKind kind = OutputKind.DynamicallyLinkedLibrary,
		LanguageVersion version = LanguageVersion.CSharp11,
		params MetadataReference[] more)
		=> CSharpCompilation.Create(
			name,
			[CSharpSyntaxTree.ParseText(source, Parse(version), name + ".cs", cancellationToken: Token)],
			[.. Platform(withPackage), .. more],
			new CSharpCompilationOptions(kind));

	static CSharpGeneratorDriver Driver(LanguageVersion version, params (string Key, string Value)[] properties)
		=> CSharpGeneratorDriver.Create(
			[new MapGenerator().AsSourceGenerator()],
			parseOptions: Parse(version),
			optionsProvider: new Properties(properties),
			driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

	// Runs the generator; the compilation with what it added has no error. Returns the switch-on file, or null where none was written.
	static (Compilation Built, string? File) Generate(
		CSharpCompilation compilation,
		LanguageVersion version = LanguageVersion.CSharp11,
		params (string Key, string Value)[] properties)
	{
		GeneratorDriver run = Driver(version, properties)
			.RunGeneratorsAndUpdateCompilation(compilation, out Compilation built, out _, Token);
		Assert.Empty(built.GetDiagnostics(Token).Where(static d => d.Severity == DiagnosticSeverity.Error));

		GeneratedSourceResult[] files = [.. run.GetRunResult().Results[0].GeneratedSources.Where(static s => s.HintName == Hint)];
		return (built, files.Length == 0 ? null : Assert.Single(files).SourceText.ToString());
	}

	static byte[] Emit(Compilation compilation)
	{
		using var image = new MemoryStream();
		var result = compilation.Emit(image, cancellationToken: Token);
		Assert.True(result.Success, string.Join('\n', result.Diagnostics));
		return image.ToArray();
	}

	// A provider package of the test's own: the mark is Core's by its full name, which is all the generator goes by.
	static PortableExecutableReference Marked(string name, string type, string visibility = "public", string? body = null, params MetadataReference[] more)
	{
		string[] parts = type.Split('.');
		string source = $$"""
			[assembly: Open.Database.Extensions.ParamTypeProvider(typeof({{type}}))]
			{{body ?? $"namespace {parts[0]} {{ {visibility} class {parts[1]} {{ }} }}"}}
			namespace Open.Database.Extensions
			{
				[System.AttributeUsage(System.AttributeTargets.Assembly)]
				sealed class ParamTypeProviderAttribute(System.Type switchOn) : System.Attribute { public System.Type SwitchOn { get; } = switchOn; }
			}
			""";

		CSharpCompilation compilation = Compile(name, source, withPackage: false, version: LanguageVersion.CSharp12, more: more);
		return MetadataReference.CreateFromImage(Emit(compilation));
	}

	static string[] Lines(string file)
		=> [.. file.Split('\n').Select(static line => line.Trim()).Where(static line => line.Contains("RunModuleConstructor", StringComparison.Ordinal))];

	static string Line(string type)
		=> $"global::System.Runtime.CompilerServices.RuntimeHelpers.RunModuleConstructor(typeof(global::{type}).Module.ModuleHandle);";

	[Theory]
	[InlineData(LanguageVersion.CSharp11)]
	[InlineData(LanguageVersion.CSharp12)]
	[InlineData(LanguageVersion.Latest)]
	public void A_referenced_package_that_is_not_used_gets_its_line_without_the_interceptors_namespace(LanguageVersion version)
	{
		(_, string? file) = Generate(Compile("unused", Application, withPackage: true, version: version), version);

		Assert.NotNull(file);
		Assert.Equal([Line("Open.Database.Extensions.SqlParamExtensions")], Lines(file));
		Assert.Contains("file static class OdxProviders", file, StringComparison.Ordinal);
		Assert.DoesNotContain("\r", file, StringComparison.Ordinal);
		GeneratedSourceTests.AssertEveryTypeIsMarked(file);
	}

	[Fact]
	public void Turning_the_maps_off_leaves_the_line()
		=> Assert.NotNull(Generate(Compile("no_maps", Application, withPackage: true), properties: ("OdxGenerateMaps", "false")).File);

	[Theory]
	[InlineData("false")]
	[InlineData(" False ")]
	public void The_build_property_turns_the_line_off(string value)
		=> Assert.Null(Generate(Compile("off", Application, withPackage: true), properties: ("OdxGenerateProviderSetup", value)).File);

	[Fact]
	public void There_is_no_line_before_CSharp_11()
		=> Assert.Null(Generate(Compile("ten", Application, withPackage: true, version: LanguageVersion.CSharp10), LanguageVersion.CSharp10).File);

	[Fact]
	public void There_is_no_line_without_a_marked_reference()
		=> Assert.Null(Generate(Compile("unmarked", Application, withPackage: false)).File);

	// A second public ModuleInitializerAttribute makes the name ambiguous, so the file could not write it; netstandard2.0 has none at all.
	[Fact]
	public void There_is_no_line_where_the_module_initializer_attribute_cannot_be_named()
	{
		const string Second = "namespace System.Runtime.CompilerServices { public sealed class ModuleInitializerAttribute : System.Attribute { } }";
		MetadataReference second = MetadataReference.CreateFromImage(Emit(Compile("second_attribute", Second, withPackage: false)));

		Assert.Null(Generate(Compile("ambiguous", Application, withPackage: true, more: second)).File);
	}

	// A package marks a top-level, non-generic public type of its own: another mark is passed over.
	[Theory]
	[InlineData("Nested.Outer.Setup", "namespace Nested { public class Outer { public class Setup { } } }")]
	[InlineData("Generic.Setup<>", "namespace Generic { public class Setup<T> { } }")]
	public void A_mark_on_a_nested_or_generic_type_gives_no_line(string type, string body)
	{
		MetadataReference package = Marked("odd_mark", type, body: body);

		Assert.Null(Generate(Compile("odd_mark_user", Application, withPackage: false, more: package)).File);
	}

	[Fact]
	public void Two_packages_and_a_second_mark_of_one_type_give_one_class_and_two_lines_in_name_order()
	{
		MetadataReference zeta = Marked("zeta_package", "Zeta.Setup");
		MetadataReference alpha = Marked("alpha_package", "Alpha.Setup");
		MetadataReference again = Marked("again_package", "Alpha.Setup", body: "", more: alpha);

		string? first = Generate(Compile("two", Application, withPackage: false, more: [zeta, alpha, again])).File;
		string? reordered = Generate(Compile("two", Application, withPackage: false, more: [again, alpha, zeta])).File;

		Assert.NotNull(first);
		Assert.Equal([Line("Alpha.Setup"), Line("Zeta.Setup")], Lines(first));
		Assert.Equal(first, reordered);
		GeneratedSourceTests.AssertEveryTypeIsMarked(first);
	}

	[Fact]
	public void A_mark_the_file_cannot_write_is_passed_over()
	{
		MetadataReference hidden = Marked("hidden_package", "Hidden.Setup", visibility: "internal");
		MetadataReference aliased = Marked("aliased_package", "Aliased.Setup").WithAliases(["Other"]);

		Assert.Null(Generate(Compile("unwritable", Application, withPackage: false, more: [hidden, aliased])).File);
	}

	[Fact]
	public void An_edit_of_the_source_writes_nothing_again()
	{
		CSharpCompilation compilation = Compile("edited", Application, withPackage: true);
		GeneratorDriver run = Driver(LanguageVersion.CSharp11).RunGenerators(compilation, Token);
		run = run.RunGenerators(compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText("class Added { }", Parse(), cancellationToken: Token)), Token);

		GeneratorRunResult result = run.GetRunResult().Results[0];
		IncrementalGeneratorRunStep types = Assert.Single(result.TrackedSteps["OdxProviderTypes"]);
		Assert.Equal(IncrementalStepRunReason.Unchanged, Assert.Single(types.Outputs).Reason);

		Assert.All(
			result.TrackedOutputSteps.SelectMany(static step => step.Value).SelectMany(static step => step.Outputs),
			static output => Assert.Equal(IncrementalStepRunReason.Cached, output.Reason));
	}

	[Fact]
	public void A_program_has_the_package_switched_on_without_using_it()
	{
		(Compilation built, _) = Generate(Compile("program_with", Application, withPackage: true, kind: OutputKind.ConsoleApplication));

		Assert.True(SwitchedOn(Emit(built)));
	}

	// Without the line nothing loads the package: what shows that the test above can fail.
	[Fact]
	public void A_program_without_the_line_does_not()
	{
		(Compilation built, _) = Generate(
			Compile("program_without", Application, withPackage: true, kind: OutputKind.ConsoleApplication),
			properties: ("OdxGenerateProviderSetup", "false"));

		Assert.False(SwitchedOn(Emit(built)));
	}

	[Fact]
	public void A_library_switches_the_package_on_for_an_application_that_does_not_reference_it()
	{
		(Compilation library, _) = Generate(Compile("provider_library", "public static class Library { public static void Use() { } }", withPackage: true));
		byte[] libraryImage = Emit(library);
		CSharpCompilation application = Compile(
			"library_user",
			"public static class Program { public static void Main() => Library.Use(); }",
			withPackage: false,
			kind: OutputKind.ConsoleApplication,
			more: MetadataReference.CreateFromImage(libraryImage));

		(Compilation built, string? file) = Generate(application);

		Assert.Null(file);
		Assert.True(SwitchedOn(Emit(built), libraryImage));
	}

	// Runs the program's Main beside copies of Core and the package of its own, so that what other tests switched on does not count.
	static bool SwitchedOn(byte[] program, byte[]? library = null)
	{
		var context = new Fresh(library);
		try
		{
			Assembly core = context.LoadFromAssemblyPath(Path.Combine(AppContext.BaseDirectory, Core + ".dll"));
			using var image = new MemoryStream(program);
			context.LoadFromStream(image).EntryPoint!.Invoke(null, null);

			PropertyInfo current = core.GetType("Open.Database.Extensions.ProviderParamTypes", throwOnError: true)!.GetProperty("Current")!;
			return current.GetValue(null) is not null;
		}
		finally
		{
			context.Unload();
		}
	}

	sealed class Fresh(byte[]? library) : AssemblyLoadContext("fresh", isCollectible: true)
	{
		protected override Assembly? Load(AssemblyName assemblyName)
		{
			if (assemblyName.Name is Core or Package)
				return LoadFromAssemblyPath(Path.Combine(AppContext.BaseDirectory, assemblyName.Name + ".dll"));

			if (assemblyName.Name != "provider_library" || library is null) return null;

			using var image = new MemoryStream(library);
			return LoadFromStream(image);
		}
	}

	// The build properties, as the compiler hands them to a generator.
	sealed class Properties((string Key, string Value)[] values) : AnalyzerConfigOptionsProvider
	{
		readonly Options _global = new(values.ToDictionary(static v => "build_property." + v.Key, static v => v.Value));

		public override AnalyzerConfigOptions GlobalOptions => _global;

		public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => _global;

		public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => _global;

		sealed class Options(Dictionary<string, string> values) : AnalyzerConfigOptions
		{
			public override bool TryGetValue(string key, [NotNullWhen(true)] out string? value)
				=> values.TryGetValue(key, out value);
		}
	}
}
