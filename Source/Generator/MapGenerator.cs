using System.Collections.Immutable;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Open.Database.Extensions.Generator;

/// <summary>
/// Intercepts each plain <c>x.Map&lt;T&gt;()</c> call bound to <c>Open.Database.Extensions.CoreExtensions</c>
/// (receivers <c>IExecuteReader</c>, <c>IDbCommand</c>, <c>IDataReader</c>) or to the method of <c>DbQuery</c>, <c>DbQuery&lt;TParams&gt;</c>,
/// <c>DbQueryCall</c> or <c>DbQueryUsing</c>, and serves it with generated row readers through the same type's existing
/// <c>Map(RowMap&lt;T&gt;?)</c> overload, the map made by Core's hidden <c>GeneratedRowMap.Create</c>. Emits nothing (the call keeps running today's code) when:
/// C# is below 12, the interceptors feature is not enabled for <c>Open.Database.Extensions.Generated</c>, <c>OdxGenerateMaps</c> is false,
/// or T is a shape the generated code does not describe exactly.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class MapGenerator : IIncrementalGenerator
{
	/// <summary>The namespace of the generated interceptors; the consuming project must list it in <c>InterceptorsNamespaces</c>.</summary>
	public const string GeneratedNamespace = "Open.Database.Extensions.Generated";

	/// <inheritdoc/>
	public void Initialize(IncrementalGeneratorInitializationContext context)
	{
		IncrementalValueProvider<Options> options = context.ParseOptionsProvider
			.Combine(context.AnalyzerConfigOptionsProvider)
			.Select(static (pair, _) => ReadOptions(pair.Left, pair.Right))
			.Combine(context.CompilationProvider)
			.Select(static (pair, _) => pair.Left with
			{
				GeneratedCode = CanName(pair.Right, "System.CodeDom.Compiler.GeneratedCodeAttribute"),
				ExcludeFromCoverage = CanName(pair.Right, "System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverageAttribute"),
			});

		IncrementalValuesProvider<Site> sites = context.SyntaxProvider
			.CreateSyntaxProvider(static (node, _) => IsCandidate(node), static (ctx, ct) => Transform(ctx, ct))
			.Where(static s => s is not null)
			.Select(static (s, _) => s!);

		context.RegisterSourceOutput(sites.Collect().Combine(options), static (spc, pair) =>
		{
			(ImmutableArray<Site> all, Options o) = pair;
			if (!o.Enabled || all.IsEmpty) return;
			spc.AddSource("OdxMaps.g.cs", Emitter.Emit(all, o));
		});

		ProviderSetup.Register(context, options);
	}

	static Options ReadOptions(ParseOptions parse, AnalyzerConfigOptionsProvider config)
	{
		bool language = parse is CSharpParseOptions { LanguageVersion: >= LanguageVersion.CSharp12 };

		// The switch-on file is a file-local type: C# 11.
		config.GlobalOptions.TryGetValue("build_property.OdxGenerateProviderSetup", out string? setup);
		bool providerSetup = parse is CSharpParseOptions { LanguageVersion: >= LanguageVersion.CSharp11 }
			&& !string.Equals(setup?.Trim(), "false", StringComparison.OrdinalIgnoreCase);

		// Without the namespace in InterceptorsNamespaces the compiler would fail the build (CS9137): emit nothing instead.
		bool allowed = false;
		foreach (string key in new[] { "InterceptorsNamespaces", "InterceptorsPreviewNamespaces" })
		{
			if (!parse.Features.TryGetValue(key, out string? value)) continue;
			foreach (string part in value.Split(';'))
				if (part.Trim() == GeneratedNamespace) allowed = true;
		}

		config.GlobalOptions.TryGetValue("build_property.OdxGenerateMaps", out string? generate);
		config.GlobalOptions.TryGetValue("build_property.OdxGeneratorCounters", out string? counters);
		bool off = string.Equals(generate?.Trim(), "false", StringComparison.OrdinalIgnoreCase);
		return new Options(language && allowed && !off, string.Equals(counters?.Trim(), "true", StringComparison.OrdinalIgnoreCase), providerSetup);
	}

	// Whether the generated file can name the type: one the compilation declares itself, which wins over any reference, or else exactly one that the
	// references make accessible (two would be ambiguous, CS0433).
	public static bool CanName(Compilation compilation, string type)
		=> compilation.Assembly.GetTypeByMetadataName(type) is not null
			|| compilation.GetTypesByMetadataName(type).Count(t => compilation.IsSymbolAccessibleWithin(t, compilation.Assembly)) == 1;

	// x.Map<T>(): a generic name with one type argument and no arguments. The static form CoreExtensions.Map<T>(x) is not intercepted.
	static bool IsCandidate(SyntaxNode node)
		=> node is InvocationExpressionSyntax
		{
			Expression: MemberAccessExpressionSyntax { Name: GenericNameSyntax { Identifier.ValueText: "Map", TypeArgumentList.Arguments.Count: 1 } },
			ArgumentList.Arguments.Count: 0,
		};

	static Site? Transform(GeneratorSyntaxContext ctx, CancellationToken ct)
	{
		var invocation = (InvocationExpressionSyntax)ctx.Node;
		if (ctx.SemanticModel.GetSymbolInfo(invocation, ct).Symbol is not IMethodSymbol method) return null;

		// An extension call binds to the REDUCED symbol (no receiver parameter): the definition is what it was reduced from (SG.probe A3).
		IMethodSymbol definition = method.ReducedFrom ?? method;
		if (definition.Name != "Map") return null;
		if (method.TypeArguments.Length != 1 || method.TypeArguments[0] is not INamedTypeSymbol model) return null; // A type parameter: not interceptable.

		Receiver? kind = definition.IsExtensionMethod ? ExtensionReceiver(definition) : OwnReceiver(definition);
		if (kind is null) return null;

		ModelSpec? spec = ModelReader.Read(model, ctx.SemanticModel.Compilation);
		if (spec is null) return null;

		ct.ThrowIfCancellationRequested();
		if (ctx.SemanticModel.GetInterceptableLocation(invocation, ct) is not { } location) return null;

		// The typed query's interceptor is generic and names neither type, so TParams may be a private or open type.
		(string receiverType, string returnType) = kind.Value == Receiver.TypedQuery
			? ("", "")
			: ((definition.IsExtensionMethod ? definition.Parameters[0].Type : definition.ContainingType).ToDisplayString(ModelReader.Fq), method.ReturnType.ToDisplayString(ModelReader.Fq));

		return new Site(location.Version, location.Data, kind.Value, receiverType, returnType, spec);
	}

	// CoreExtensions.Map<T>(this source), over a reader or a command.
	static Receiver? ExtensionReceiver(IMethodSymbol definition)
	{
		if (definition.Parameters.Length != 1 || ModelReader.FullName(definition.ContainingType) != "Open.Database.Extensions.CoreExtensions") return null;

		return ModelReader.FullName(definition.Parameters[0].Type) switch
		{
			"Open.Database.Extensions.IExecuteReader" => Receiver.ExecuteReader,
			"System.Data.IDbCommand" => Receiver.Command,
			"System.Data.IDataReader" => Receiver.DataReader,
			_ => null, // DataTable: its rows are not a DbDataReader; the runtime serves them.
		};
	}

	// The Map<T>() a query type declares itself: it wins over the extensions, so the call never binds to one of those.
	static Receiver? OwnReceiver(IMethodSymbol definition)
	{
		if (definition.IsStatic || definition.Parameters.Length != 0) return null;

		return ModelReader.FullName(definition.ContainingType.OriginalDefinition) switch
		{
			"Open.Database.Extensions.DbQuery" => Receiver.Query,
			"Open.Database.Extensions.DbQuery`1" => Receiver.TypedQuery,
			"Open.Database.Extensions.DbQueryCall" => Receiver.QueryCall,
			"Open.Database.Extensions.DbQueryUsing" => Receiver.QueryUsing,
			_ => null,
		};
	}
}
