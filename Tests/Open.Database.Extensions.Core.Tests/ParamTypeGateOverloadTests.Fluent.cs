extern alias mssql;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using ExpressiveSqlCommand = mssql::Open.Database.Extensions.ExpressiveSqlCommand;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The fluent commands, with the SqlDbType one and the DbType one, and the forms that must not compile.
public static partial class ParamTypeGateOverloadTests
{
	static void Add(string parameters, Delegate lambda)
		=> Assert.Equal($"ExpressiveCommandBase.AddParam({parameters})", Bound(lambda));

	static void AddIf(string parameters, Delegate lambda)
		=> Assert.Equal($"ExpressiveCommandBase.AddParamIf(Boolean, {parameters})", Bound(lambda));

	const string Facts = "String, Object, SqlDbType, Int32, Byte?, Byte?";
	const string DbFacts = "String, Object, DbType, Int32, Byte?, Byte?";

	[Fact]
	public static void AddParam_OnTheSqlCommand_AsBefore()
	{
		Add("String, Int32, SqlDbType", (ExpressiveSqlCommand c, int id) => c.AddParam("id", id, SqlDbType.Int));
		Add("String, Int32, SqlDbType?", (ExpressiveSqlCommand c, int id) => c.AddParam("id", id));
		Add("String, Int32, SqlDbType?", (ExpressiveSqlCommand c) => c.AddParam("id", 0));
		Add("String, Int64, SqlDbType?", (ExpressiveSqlCommand c) => c.AddParam("id", 0L));
		Add("String, Int64, SqlDbType", (ExpressiveSqlCommand c, long big) => c.AddParam("id", big, SqlDbType.BigInt));
		Add("String, String", (ExpressiveSqlCommand c, string? s) => c.AddParam("s", s));
		Add("String, String, SqlDbType", (ExpressiveSqlCommand c, string? s) => c.AddParam("s", s, SqlDbType.VarChar));
		Add("String, String, SqlDbType", (ExpressiveSqlCommand c) => c.AddParam("s", "lit", SqlDbType.VarChar));
		Add("String, String, SqlDbType", (ExpressiveSqlCommand c) => c.AddParam("s", null, SqlDbType.VarChar));
		Add("String, T?, SqlDbType?", (ExpressiveSqlCommand c, int? ni) => c.AddParam("ni", ni));
		Add("String, T?, SqlDbType", (ExpressiveSqlCommand c, int? ni) => c.AddParam("ni", ni, SqlDbType.Int));
		Add("String, Object, SqlDbType", (ExpressiveSqlCommand c, decimal m) => c.AddParam("m", m, SqlDbType.Decimal));
		Add("String, Object", (ExpressiveSqlCommand c, decimal m) => c.AddParam("m", m));
		Add("String, Object, SqlDbType", (ExpressiveSqlCommand c, object? o) => c.AddParam("o", o, SqlDbType.Variant));
		Add("String, Object, SqlDbType", (ExpressiveSqlCommand c, byte[]? b) => c.AddParam("b", b, SqlDbType.VarBinary));
		Add("String, Object, SqlDbType", (ExpressiveSqlCommand c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset));
		Add("String, Char, SqlDbType?", (ExpressiveSqlCommand c) => c.AddParam("ch", 'c'));
		Add("String, Char, SqlDbType", (ExpressiveSqlCommand c) => c.AddParam("ch", 'c', SqlDbType.Char));
		Add("String, Object", (ExpressiveSqlCommand c) => c.AddParam("v", DbType.Int32));
		Add("String, Object", (ExpressiveSqlCommand c, string via) => c.AddParam(via, DbType.AnsiString));
		Add("T, String", (ExpressiveSqlCommand c, int id) => c.AddParam(id));
	}

	[Fact]
	public static void AddParam_OnTheSqlCommand_WithSizePrecisionOrScale()
	{
		Add(Facts, (ExpressiveSqlCommand c, string? s) => c.AddParam("s", s, SqlDbType.VarChar, 32));
		Add(Facts, (ExpressiveSqlCommand c) => c.AddParam("s", "lit", SqlDbType.VarChar, 32));
		Add(Facts, (ExpressiveSqlCommand c) => c.AddParam("s", null, SqlDbType.VarChar, 32));
		Add(Facts, (ExpressiveSqlCommand c, byte[]? b) => c.AddParam("b", b, SqlDbType.VarBinary, 32));
		Add(Facts, (ExpressiveSqlCommand c, int id) => c.AddParam("id", id, SqlDbType.Int, 4));
		Add(Facts, (ExpressiveSqlCommand c) => c.AddParam("id", 0, SqlDbType.Int, 0));
		Add(Facts, (ExpressiveSqlCommand c, int? ni) => c.AddParam("ni", ni, SqlDbType.Int, 4));
		Add(Facts, (ExpressiveSqlCommand c) => c.AddParam("ch", 'c', SqlDbType.Char, 1));
		Add(Facts, (ExpressiveSqlCommand c, decimal m) => c.AddParam("m", m, SqlDbType.Decimal, 0, 18, 2));
		Add(Facts, (ExpressiveSqlCommand c, decimal m) => c.AddParam("m", m, SqlDbType.Decimal, precision: 18, scale: 2));
		Add(Facts, (ExpressiveSqlCommand c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));
		Add(Facts, (ExpressiveSqlCommand c, int id) => c.AddParam("id", id, SqlDbType.Int, scale: 3));
		Add(Facts, (ExpressiveSqlCommand c, string? s) => c.AddParam("s", s, SqlDbType.VarChar, size: 32));
	}

	[Fact]
	public static void AddParam_OnTheDbTypeCommand()
	{
		Add("String, Int32, DbType", (ExpressiveCommand d, int id) => d.AddParam("id", id, DbType.Int32));
		Add("String, String, DbType", (ExpressiveCommand d, string? s) => d.AddParam("s", s, DbType.AnsiString));
		Add("String, Int32, DbType", (ExpressiveCommand d) => d.AddParam("id", 0, 0));
		Add("String, String, DbType", (ExpressiveCommand d) => d.AddParam("s", null, DbType.AnsiString));
		Add(DbFacts, (ExpressiveCommand d, string? s) => d.AddParam("s", s, DbType.AnsiString, 32));
		Add(DbFacts, (ExpressiveCommand d, string? s) => d.AddParam("s", s, 0, 32));
	}

	[Fact]
	public static void AddParamIf_OnTheSqlCommand_AsBefore()
	{
		AddIf("String, Int32, SqlDbType", (ExpressiveSqlCommand c, int id) => c.AddParamIf(true, "id", id, SqlDbType.Int));
		AddIf("String, Int32, SqlDbType?", (ExpressiveSqlCommand c, int id) => c.AddParamIf(true, "id", id));
		AddIf("String, Int64, SqlDbType?", (ExpressiveSqlCommand c) => c.AddParamIf(true, "id", 0L));
		AddIf("String, Int64, SqlDbType", (ExpressiveSqlCommand c, long big) => c.AddParamIf(true, "id", big, SqlDbType.BigInt));
		AddIf("String, String", (ExpressiveSqlCommand c, string? s) => c.AddParamIf(true, "s", s));
		AddIf("String, String, SqlDbType", (ExpressiveSqlCommand c, string? s) => c.AddParamIf(true, "s", s, SqlDbType.VarChar));
		AddIf("String, String, SqlDbType", (ExpressiveSqlCommand c) => c.AddParamIf(true, "s", null, SqlDbType.VarChar));
		AddIf("String, T?", (ExpressiveSqlCommand c, int? ni) => c.AddParamIf(true, "ni", ni));
		AddIf("String, T?, SqlDbType", (ExpressiveSqlCommand c, int? ni) => c.AddParamIf(true, "ni", ni, SqlDbType.Int));
		AddIf("String, Object, SqlDbType", (ExpressiveSqlCommand c, decimal m) => c.AddParamIf(true, "m", m, SqlDbType.Decimal));
		AddIf("String, Object", (ExpressiveSqlCommand c, decimal m) => c.AddParamIf(true, "m", m));
		AddIf("String, Char, SqlDbType?", (ExpressiveSqlCommand c) => c.AddParamIf(true, "ch", 'c'));
		AddIf("String, Char, SqlDbType", (ExpressiveSqlCommand c) => c.AddParamIf(true, "ch", 'c', SqlDbType.Char));
		AddIf("String, Object", (ExpressiveSqlCommand c) => c.AddParamIf(true, "v", DbType.Int32));
		AddIf("T, String", (ExpressiveSqlCommand c, int id) => c.AddParamIf(true, id));
	}

	[Fact]
	public static void AddParamIf_WithSizePrecisionOrScale_AndOnTheDbTypeCommand()
	{
		AddIf(Facts, (ExpressiveSqlCommand c, string? s) => c.AddParamIf(true, "s", s, SqlDbType.VarChar, 32));
		AddIf(Facts, (ExpressiveSqlCommand c) => c.AddParamIf(true, "s", null, SqlDbType.VarChar, 32));
		AddIf(Facts, (ExpressiveSqlCommand c) => c.AddParamIf(true, "id", 0, SqlDbType.Int, 0));
		AddIf(Facts, (ExpressiveSqlCommand c, int? ni) => c.AddParamIf(true, "ni", ni, SqlDbType.Int, 4));
		AddIf(Facts, (ExpressiveSqlCommand c) => c.AddParamIf(true, "ch", 'c', SqlDbType.Char, 1));
		AddIf(Facts, (ExpressiveSqlCommand c, decimal m) => c.AddParamIf(true, "m", m, SqlDbType.Decimal, precision: 18, scale: 2));
		AddIf(Facts, (ExpressiveSqlCommand c, DateTimeOffset at) => c.AddParamIf(true, "at", at, SqlDbType.DateTimeOffset, scale: 3));
		AddIf(Facts, (ExpressiveSqlCommand c, string? s) => c.AddParamIf(true, "s", s, SqlDbType.VarChar, size: 32));

		AddIf("String, Int32, DbType", (ExpressiveCommand d) => d.AddParamIf(true, "id", 0, 0));
		AddIf("String, String, DbType", (ExpressiveCommand d, string? s) => d.AddParamIf(true, "s", s, DbType.AnsiString));
		AddIf(DbFacts, (ExpressiveCommand d, string? s) => d.AddParamIf(true, "s", s, DbType.AnsiString, 32));
	}

	// The errors of one call, compiled against the real assemblies.
	static Diagnostic[] Errors(string receiver, string call)
	{
		string code = $$"""
			#nullable enable
			using Open.Database.Extensions;
			using System.Data;

			static class C
			{
				static void M({{receiver}} c, string via)
					=> c.{{call}};
			}
			""";
		IEnumerable<MetadataReference> references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
			.Split(Path.PathSeparator)
			.Select(path => MetadataReference.CreateFromFile(path));
		CSharpCompilation compilation = CSharpCompilation.Create(
			"Form",
			[CSharpSyntaxTree.ParseText(code, cancellationToken: TestContext.Current.CancellationToken)],
			references,
			new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

		return
		[
			.. compilation.GetDiagnostics(TestContext.Current.CancellationToken)
				.Where(d => d.Severity == DiagnosticSeverity.Error),
		];
	}

	// Design 2.2: a typed null literal needs its type written.
	[Theory]
	[InlineData("null", "CS0411")]
	[InlineData("(string?)null", null)]
	public static void ATypedNullLiteral_OnTheCall_NeedsItsTypeWritten(string value, string? error)
		=> Assert.Equal(
			error is null ? [] : [error],
			Errors("DbQueryUsing", $"AddParam(\"via\", {value}, DbType.AnsiString, 32)").Select(d => d.Id));

	// These bind to a member that is obsolete as an error, so no compiled call can pin them. On a command the type is the
	// command's own, so a name and a type is still that member: the new overloads did not take the form over.
	[Theory]
	[InlineData("ExpressiveSqlCommand", "AddParam(\"out\", ParameterDirection.Output)", "AddParam(string, ParameterDirection)")]
	[InlineData("ExpressiveSqlCommand", "AddParam(\"t\", SqlDbType.Int)", "AddParam(string, SqlDbType)")]
	[InlineData("ExpressiveSqlCommand", "AddParamIf(true, \"out\", ParameterDirection.Output)", "AddParamIf(bool, string, ParameterDirection)")]
	[InlineData("ExpressiveSqlCommand", "AddParamIf(true, \"t\", SqlDbType.Int)", "AddParamIf(bool, string, SqlDbType)")]
	[InlineData("ExpressiveCommand", "AddParam(via, DbType.AnsiString)", "AddParam(string, DbType)")]
	[InlineData("ExpressiveCommand", "AddParamIf(true, via, DbType.AnsiString)", "AddParamIf(bool, string, DbType)")]
	public static void ANameWithATypeOrADirection_OnACommand_IsStillTheObsoleteMember(string receiver, string call, string member)
	{
		Diagnostic error = Assert.Single(Errors(receiver, call));

		Assert.Equal("CS0619", error.Id);
		Assert.Contains($".{member}'", error.GetMessage(System.Globalization.CultureInfo.InvariantCulture));
	}
}
