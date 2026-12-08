extern alias mssql;

using System.Data.Common;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using mssql::Open.Database.Extensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Design 9.2 item 13: which member each form of a call binds to, on the real types with the SQL Server package in scope.
// The compiler has chosen; the lambda's IL says what it chose. Nothing here is run.
[ExcludeFromCodeCoverage]
public static partial class ParamTypeGateOverloadTests
{
	// "Owner.Name(parameter types)" of the last AddParam, AddParamIf or ParamType the lambda calls.
	// A method's own type parameters are all written T, and the receiver of an extension is left out.
	static string Bound(Delegate lambda)
	{
		MethodInfo method = lambda.Method;
		MethodInfo called = ParamTypeGateIl.Read(method)
			.Where(i => i.Code == OpCodes.Call || i.Code == OpCodes.Callvirt)
			.Select(i => method.Module.ResolveMethod(i.Token))
			.OfType<MethodInfo>()
			.Last(m => m.Name is "AddParam" or "AddParamIf" or "ParamType");
		if (called.IsGenericMethod) called = called.GetGenericMethodDefinition();

		IEnumerable<ParameterInfo> parameters = called.GetParameters();
		if (called.IsDefined(typeof(ExtensionAttribute))) parameters = parameters.Skip(1);

		return $"{Name(called.DeclaringType!, false)}.{called.Name}({string.Join(", ", parameters.Select(p => Name(p.ParameterType, true)))})";
	}

	static string Name(Type type, bool arguments)
	{
		if (type.IsGenericMethodParameter) return "T";
		if (Nullable.GetUnderlyingType(type) is { } underlying) return Name(underlying, true) + "?";
		if (!type.IsGenericType) return type.Name;

		string bare = type.Name[..type.Name.IndexOf('`')];
		return arguments ? $"{bare}<{string.Join(", ", type.GetGenericArguments().Select(a => Name(a, true)))}>" : bare;
	}

	const string Text = "(String, String)";
	const string Value = "(String, T)";
	const string Typed = "(String, T, DbType, Int32, Byte?, Byte?)";
	const string SqlTyped = "(String, T, SqlDbType, Int32, Byte?, Byte?)";

	// The forms that every query-path receiver has.
	static void Pins(
		string owner,
		string valueOwner,
		Delegate text,
		Delegate number,
		Delegate nullLiteral,
		Delegate enumValue,
		Delegate variableThenType,
		Delegate typed,
		Delegate sized,
		Delegate facts,
		Delegate literalZero,
		Delegate providerValue,
		Delegate provider,
		Delegate providerSized)
	{
		Assert.Equal($"{valueOwner}.AddParam{Text}", Bound(text));
		Assert.Equal($"{valueOwner}.AddParam{Value}", Bound(number));
		Assert.Equal($"{valueOwner}.AddParam{Text}", Bound(nullLiteral));
		Assert.Equal($"{valueOwner}.AddParam{Value}", Bound(enumValue));
		// A name and a value, not a value and its type (owner 8.12).
		Assert.Equal($"{valueOwner}.AddParam{Value}", Bound(variableThenType));
		Assert.Equal($"{owner}.AddParam{Typed}", Bound(typed));
		Assert.Equal($"{owner}.AddParam{Typed}", Bound(sized));
		Assert.Equal($"{owner}.AddParam{Typed}", Bound(facts));
		Assert.Equal($"{owner}.AddParam{Typed}", Bound(literalZero));
		Assert.Equal($"{valueOwner}.AddParam{Value}", Bound(providerValue));
		Assert.Equal($"SqlParamExtensions.AddParam{SqlTyped}", Bound(provider));
		Assert.Equal($"SqlParamExtensions.AddParam{SqlTyped}", Bound(providerSized));
	}

	[Fact]
	public static void OnDbQueryUsing()
		=> Pins(
			"DbQueryUsing", "DbQueryUsing",
			(DbQueryUsing c, string via) => c.AddParam("via", via),
			(DbQueryUsing c, int id) => c.AddParam("id", id),
			(DbQueryUsing c) => c.AddParam("n", null),
			(DbQueryUsing c) => c.AddParam("t", DbType.AnsiString),
			(DbQueryUsing c, string via) => c.AddParam(via, DbType.AnsiString),
			(DbQueryUsing c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(DbQueryUsing c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(DbQueryUsing c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(DbQueryUsing c) => c.AddParam("id", 0, 0),
			(DbQueryUsing c) => c.AddParam("t", SqlDbType.VarChar),
			(DbQueryUsing c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(DbQueryUsing c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnDbQueryCall()
		=> Pins(
			"DbQueryCall", "DbQueryCall",
			(DbQueryCall c, string via) => c.AddParam("via", via),
			(DbQueryCall c, int id) => c.AddParam("id", id),
			(DbQueryCall c) => c.AddParam("n", null),
			(DbQueryCall c) => c.AddParam("t", DbType.AnsiString),
			(DbQueryCall c, string via) => c.AddParam(via, DbType.AnsiString),
			(DbQueryCall c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(DbQueryCall c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(DbQueryCall c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(DbQueryCall c) => c.AddParam("id", 0, 0),
			(DbQueryCall c) => c.AddParam("t", SqlDbType.VarChar),
			(DbQueryCall c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(DbQueryCall c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnBoundCall()
		=> Pins(
			"BoundCall", "BoundCall",
			(BoundCall<NonQueryKind> c, string via) => c.AddParam("via", via),
			(BoundCall<NonQueryKind> c, int id) => c.AddParam("id", id),
			(BoundCall<NonQueryKind> c) => c.AddParam("n", null),
			(BoundCall<NonQueryKind> c) => c.AddParam("t", DbType.AnsiString),
			(BoundCall<NonQueryKind> c, string via) => c.AddParam(via, DbType.AnsiString),
			(BoundCall<NonQueryKind> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(BoundCall<NonQueryKind> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(BoundCall<NonQueryKind> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(BoundCall<NonQueryKind> c) => c.AddParam("id", 0, 0),
			(BoundCall<NonQueryKind> c) => c.AddParam("t", SqlDbType.VarChar),
			(BoundCall<NonQueryKind> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(BoundCall<NonQueryKind> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnPendingCall()
		=> Pins(
			"PendingCall", "PendingCall",
			(PendingCall<NonQueryKind> c, string via) => c.AddParam("via", via),
			(PendingCall<NonQueryKind> c, int id) => c.AddParam("id", id),
			(PendingCall<NonQueryKind> c) => c.AddParam("n", null),
			(PendingCall<NonQueryKind> c) => c.AddParam("t", DbType.AnsiString),
			(PendingCall<NonQueryKind> c, string via) => c.AddParam(via, DbType.AnsiString),
			(PendingCall<NonQueryKind> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(PendingCall<NonQueryKind> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(PendingCall<NonQueryKind> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(PendingCall<NonQueryKind> c) => c.AddParam("id", 0, 0),
			(PendingCall<NonQueryKind> c) => c.AddParam("t", SqlDbType.VarChar),
			(PendingCall<NonQueryKind> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(PendingCall<NonQueryKind> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnDbNonQuery()
		=> Pins(
			"DbNonQuery", "DbNonQuery",
			(DbNonQuery c, string via) => c.AddParam("via", via),
			(DbNonQuery c, int id) => c.AddParam("id", id),
			(DbNonQuery c) => c.AddParam("n", null),
			(DbNonQuery c) => c.AddParam("t", DbType.AnsiString),
			(DbNonQuery c, string via) => c.AddParam(via, DbType.AnsiString),
			(DbNonQuery c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(DbNonQuery c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(DbNonQuery c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(DbNonQuery c) => c.AddParam("id", 0, 0),
			(DbNonQuery c) => c.AddParam("t", SqlDbType.VarChar),
			(DbNonQuery c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(DbNonQuery c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnScalarDbQuery()
		=> Pins(
			"ScalarDbQuery", "ScalarDbQuery",
			(ScalarDbQuery<int> c, string via) => c.AddParam("via", via),
			(ScalarDbQuery<int> c, int id) => c.AddParam("id", id),
			(ScalarDbQuery<int> c) => c.AddParam("n", null),
			(ScalarDbQuery<int> c) => c.AddParam("t", DbType.AnsiString),
			(ScalarDbQuery<int> c, string via) => c.AddParam(via, DbType.AnsiString),
			(ScalarDbQuery<int> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(ScalarDbQuery<int> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(ScalarDbQuery<int> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(ScalarDbQuery<int> c) => c.AddParam("id", 0, 0),
			(ScalarDbQuery<int> c) => c.AddParam("t", SqlDbType.VarChar),
			(ScalarDbQuery<int> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(ScalarDbQuery<int> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnMappedDbQuery()
		=> Pins(
			"MappedDbQuery", "MappedDbQuery",
			(MappedDbQuery<int> c, string via) => c.AddParam("via", via),
			(MappedDbQuery<int> c, int id) => c.AddParam("id", id),
			(MappedDbQuery<int> c) => c.AddParam("n", null),
			(MappedDbQuery<int> c) => c.AddParam("t", DbType.AnsiString),
			(MappedDbQuery<int> c, string via) => c.AddParam(via, DbType.AnsiString),
			(MappedDbQuery<int> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(MappedDbQuery<int> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(MappedDbQuery<int> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(MappedDbQuery<int> c) => c.AddParam("id", 0, 0),
			(MappedDbQuery<int> c) => c.AddParam("t", SqlDbType.VarChar),
			(MappedDbQuery<int> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(MappedDbQuery<int> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnUnboundCall()
		=> Pins(
			"UnboundCall", "UnboundCall",
			(UnboundCall<int> c, string via) => c.AddParam("via", via),
			(UnboundCall<int> c, int id) => c.AddParam("id", id),
			(UnboundCall<int> c) => c.AddParam("n", null),
			(UnboundCall<int> c) => c.AddParam("t", DbType.AnsiString),
			(UnboundCall<int> c, string via) => c.AddParam(via, DbType.AnsiString),
			(UnboundCall<int> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(UnboundCall<int> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(UnboundCall<int> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(UnboundCall<int> c) => c.AddParam("id", 0, 0),
			(UnboundCall<int> c) => c.AddParam("t", SqlDbType.VarChar),
			(UnboundCall<int> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(UnboundCall<int> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void OnOutputDbNonQuery()
		=> Pins(
			"OutputDbNonQuery", "OutputDbNonQuery",
			(OutputDbNonQuery<int> c, string via) => c.AddParam("via", via),
			(OutputDbNonQuery<int> c, int id) => c.AddParam("id", id),
			(OutputDbNonQuery<int> c) => c.AddParam("n", null),
			(OutputDbNonQuery<int> c) => c.AddParam("t", DbType.AnsiString),
			(OutputDbNonQuery<int> c, string via) => c.AddParam(via, DbType.AnsiString),
			(OutputDbNonQuery<int> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(OutputDbNonQuery<int> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(OutputDbNonQuery<int> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(OutputDbNonQuery<int> c) => c.AddParam("id", 0, 0),
			(OutputDbNonQuery<int> c) => c.AddParam("t", SqlDbType.VarChar),
			(OutputDbNonQuery<int> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(OutputDbNonQuery<int> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	// A mapped query has them as extensions of Core.
	[Fact]
	public static void OnMappedQuery()
		=> Pins(
			"MappedDbQueryExtensions", "MappedDbQueryExtensions",
			(MappedQuery<int> c, string via) => c.AddParam("via", via),
			(MappedQuery<int> c, int id) => c.AddParam("id", id),
			(MappedQuery<int> c) => c.AddParam("n", null),
			(MappedQuery<int> c) => c.AddParam("t", DbType.AnsiString),
			(MappedQuery<int> c, string via) => c.AddParam(via, DbType.AnsiString),
			(MappedQuery<int> c, string via) => c.AddParam("via", via, DbType.AnsiString),
			(MappedQuery<int> c, string? none) => c.AddParam("via", none, DbType.AnsiString, 32),
			(MappedQuery<int> c, decimal amount) => c.AddParam("amount", amount, DbType.Decimal, precision: 18, scale: 2),
			(MappedQuery<int> c) => c.AddParam("id", 0, 0),
			(MappedQuery<int> c) => c.AddParam("t", SqlDbType.VarChar),
			(MappedQuery<int> c, string via) => c.AddParam("via", via, SqlDbType.VarChar),
			(MappedQuery<int> c, DateTimeOffset at) => c.AddParam("at", at, SqlDbType.DateTimeOffset, scale: 3));

	[Fact]
	public static void TheFormsOfADerivedName_StayWhereTheyWere()
	{
		const string derived = "DbQueryUsing.AddParam(T, String)";

		Assert.Equal(derived, Bound((DbQueryUsing c, string via) => c.AddParam(via)));
		Assert.Equal(derived, Bound((DbQueryUsing c, int id) => c.AddParam(id)));
		Assert.Equal($"DbQueryUsing.AddParam{Value}", Bound((DbQueryUsing c, int? ni) => c.AddParam("ni", ni)));
		Assert.Equal($"DbQueryUsing.AddParam{Text}", Bound((DbQueryUsing c, string via) => c.AddParam(via, "x")));
	}

	[Fact]
	public static void ParamTypeOnADefinition()
	{
		const string typed = ".ParamType(String, DbType, Int32, Byte?, Byte?)";
		const string configured = ".ParamType(String, Action<DbParameter>)";
		const string provider = "SqlParamExtensions.ParamType(String, SqlDbType, Int32, Byte?, Byte?)";

		Assert.Equal("DbQuery" + typed, Bound((DbQuery d) => d.ParamType("Via", DbType.AnsiString, 32)));
		Assert.Equal("DbQuery" + typed, Bound((DbQuery d) => d.ParamType("At", DbType.DateTimeOffset, scale: 3)));
		Assert.Equal("DbQuery" + typed, Bound((DbQuery d) => d.ParamType("Amt", DbType.Decimal, 0, 18, 2)));
		Assert.Equal("DbQuery" + typed, Bound((DbQuery d) => d.ParamType("When", DbType.DateTime2)));
		Assert.Equal("DbQuery" + typed, Bound((DbQuery d) => d.ParamType("X", 0)));
		Assert.Equal("DbQuery" + configured, Bound((DbQuery d) => d.ParamType("Rows", static _ => { })));
		Assert.Equal("DbQuery" + configured, Bound((DbQuery d) => d.ParamType("Rows", Configure)));
		Assert.Equal("DbQuery" + configured, Bound((DbQuery d) => d.ParamType("X", null!)));
		Assert.Equal(provider, Bound((DbQuery d) => d.ParamType("Via", SqlDbType.VarChar, 32)));
		Assert.Equal(provider, Bound((DbQuery d) => d.ParamType("Rows", SqlDbType.Structured)));

		Assert.Equal("DbNonQuery" + typed, Bound((DbNonQuery d) => d.ParamType("Via", DbType.AnsiString, 32)));
		Assert.Equal("DbNonQuery" + typed, Bound((DbNonQuery d) => d.ParamType("X", 0)));
		Assert.Equal("DbNonQuery" + configured, Bound((DbNonQuery d) => d.ParamType("Rows", Configure)));
		Assert.Equal(provider, Bound((DbNonQuery d) => d.ParamType("Via", SqlDbType.VarChar, 32)));
	}

	static void Configure(DbParameter parameter)
	{
	}
}
