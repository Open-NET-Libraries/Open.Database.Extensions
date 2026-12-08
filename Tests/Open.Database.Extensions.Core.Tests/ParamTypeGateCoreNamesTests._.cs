using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using System.Text.RegularExpressions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Design 9.2 item 15 (owner 10.11): Core names no SQL Server type. The code of Core's sources is read, not its comments:
// a comment may say what a provider package does with a type.
[ExcludeFromCodeCoverage]
public static partial class ParamTypeGateCoreNamesTests
{
	// Names that mean nothing but a SQL Server type, wherever they stand in an identifier or a string.
	const string OnlySql = "n?varchar|nchar|varbinary|uniqueidentifier|smalldatetime|smallmoney|smallint|tinyint|bigint|ntext";

	// Every name of design 4.2. The rest are also C# or English words, so they count when one is a whole string,
	// alone or before a parenthesis, as a table of type names or a declaration would hold it.
	const string AllNames
		= OnlySql + "|char|binary|decimal|numeric|money|int|bit|float|real|date|time|datetime|datetime2|datetimeoffset|xml|text|image|timestamp";

	[GeneratedRegex($@"SqlDbType|\b({OnlySql})\b", RegexOptions.IgnoreCase)]
	private static partial Regex Anywhere();

	[GeneratedRegex($@"^\s*({AllNames})\s*(\(.*)?$", RegexOptions.IgnoreCase)]
	private static partial Regex WholeString();

	// Code in a branch that this parse does not take is plain text to it.
	[GeneratedRegex($@"SqlDbType|\b({OnlySql})\b|""({AllNames})[""(]", RegexOptions.IgnoreCase)]
	private static partial Regex Disabled();

	static string CoreFolder()
	{
		for (string? dir = AppContext.BaseDirectory; dir is not null; dir = Path.GetDirectoryName(dir))
		{
			string candidate = Path.Combine(dir, "Source", "Core");
			if (File.Exists(Path.Combine(candidate, "ProviderParamType.cs"))) return candidate;
		}

		throw new InvalidOperationException("Source/Core was not found above the test's folder.");
	}

	static IEnumerable<string> Found(string code)
	{
		SyntaxNode root = CSharpSyntaxTree.ParseText(code).GetRoot();
		foreach (SyntaxToken token in root.DescendantTokens())
		{
			bool text = token.IsKind(SyntaxKind.StringLiteralToken)
				|| token.IsKind(SyntaxKind.InterpolatedStringTextToken)
				|| token.IsKind(SyntaxKind.SingleLineRawStringLiteralToken)
				|| token.IsKind(SyntaxKind.MultiLineRawStringLiteralToken)
				|| token.IsKind(SyntaxKind.Utf8StringLiteralToken);
			if (!text && !token.IsKind(SyntaxKind.IdentifierToken)) continue;

			if (Anywhere().Match(token.ValueText) is { Success: true } name) yield return name.Value;
			else if (text && WholeString().IsMatch(token.ValueText)) yield return token.ValueText;
		}

		foreach (SyntaxTrivia trivia in root.DescendantTrivia())
		{
			if (!trivia.IsKind(SyntaxKind.DisabledTextTrivia)) continue;

			foreach (Match match in Disabled().Matches(trivia.ToString()))
				yield return match.Value;
		}
	}

	[Fact]
	public static void TheCodeOfCore_NamesNoSqlServerType()
	{
		string core = CoreFolder();
		string[] files =
		[
			.. Directory.EnumerateFiles(core, "*.cs", SearchOption.AllDirectories)
				.Where(path => !Path.GetRelativePath(core, path)
					.Split(Path.DirectorySeparatorChar)
					.Any(part => part is "bin" or "obj")),
		];
		Assert.True(files.Length > 100, $"Only {files.Length} source files were found.");

		string[] found =
		[
			.. files
				.SelectMany(path => Found(File.ReadAllText(path))
					.Select(name => $"{Path.GetRelativePath(core, path)}: {name}"))
				.Distinct()
				.Order(StringComparer.Ordinal),
		];

		// Shipped before provider types, and none of them types a parameter for a provider: [Column(TypeName = "decimal(p,s)")]
		// of an output member, in standard SQL's two spellings, and the C# keyword written into a message.
		Assert.Equal(
			[
				"OutputLayout.cs: decimal",
				"OutputLayout.cs: int",
				"OutputLayout.cs: numeric",
			],
			found);
	}

	[Theory]
	[InlineData("class C { object o = System.Data.SqlDbType.Int; }")]
	[InlineData("class C { string s = \"varchar(32)\"; }")]
	[InlineData("class C { string s = \"text\"; }")]
	[InlineData("class C { string s = \"declare @a NVARCHAR(10)\"; }")]
	[InlineData("#if NEVER\r\nclass C { string s = \"datetime2\"; }\r\n#endif")]
	public static void TheCheck_SeesANameInCode(string code)
		=> Assert.NotEmpty(Found(code));

	[Fact]
	public static void TheCheck_PassesOverComments()
		=> Assert.Empty(Found("/// <summary>Such as \"SqlDbType.VarChar\".</summary>\r\nclass C { } // nvarchar"));
}
