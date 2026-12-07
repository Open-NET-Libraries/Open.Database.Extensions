using System.Data;

namespace Open.Database.Extensions.Unions.Tests;

// A DbResult<T> cannot tell a value from no row or a failure when T is object, None or an exception type.
// .Try() refuses such a T at the call, with the first sentence and the fix that names what to do instead.
[ExcludeFromCodeCoverage]
public static class TypeGuardTests
{
	const string TryFix
		= "Use the value's own type (for example Scalar<int?>() where it was Scalar<object>()), or run the call without .Try().";

	static IDbConnectionFactory<StubConnection> Factory => StubConnection.Factory(new StubOptions());

	static void AssertRefused(string typeName, string fix, Action call)
	{
		NotSupportedException ex = Assert.Throws<NotSupportedException>(call);

		Assert.Equal(
			$"A DbResult<{typeName}> cannot tell a value from no row or a failure. {fix}",
			ex.Message);
	}

	[Fact]
	public static void Scalar_OfObject_IsRefusedAtTry()
	{
		BoundCall<ScalarKind<object>> call = DbQuery.Text("select 1").Scalar<object>().Using(Factory);

		AssertRefused("Object", TryFix, () => call.Try());
	}

	[Fact]
	public static void Scalar_OfNone_IsRefusedAtTry()
	{
		BoundCall<ScalarKind<None>> call = DbQuery.Text("select 1").Scalar<None>().Using(Factory);

		AssertRefused("None", TryFix, () => call.Try());
	}

	[Fact]
	public static void Scalar_OfAnExceptionType_IsRefusedAtTry()
	{
		BoundCall<ScalarKind<InvalidOperationException>> specific
			= DbQuery.Text("select 1").Scalar<InvalidOperationException>().Using(Factory);
		BoundCall<ScalarKind<Exception>> general
			= DbQuery.Text("select 1").Scalar<Exception>().Using(Factory);

		AssertRefused("InvalidOperationException", TryFix, () => specific.Try());
		AssertRefused("Exception", TryFix, () => general.Try());
	}

	[Fact]
	public static void Scalar_OfNullableOrValueTypes_IsAccepted()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		TryScalar<int?> nullable = posts.CommentCount(1).Try();
		TryScalar<int> plain = posts.CommentCountAsInt(1).Try();

		Assert.IsType<TryScalar<int?>>(nullable);
		Assert.IsType<TryScalar<int>>(plain);
	}

	[Fact]
	public static void ScalarOfObject_ViaTheBlogCommands_IsRefusedAtTry()
	{
		PostCommands posts = new(BlogDatabase.Broken);

		AssertRefused("Object", TryFix, () => posts.CommentCountAsObject(1).Try());
	}

	[Fact]
	public static void AMappedQuery_OfObject_IsRefusedAtTry()
	{
		MappedQuery<object> query = DbQuery
			.Text("select 1")
			.Map(static r => (object)r.GetInt32(0))
			.Using(Factory);

		AssertRefused("Object", TryFix, () => query.Try());
	}

	[Fact]
	public static void AMappedQuery_OfAnExceptionType_IsRefusedAtTry()
	{
		MappedQuery<InvalidOperationException> query = DbQuery
			.Text("select 1")
			.Map(static r => new InvalidOperationException())
			.Using(Factory);

		AssertRefused("InvalidOperationException", TryFix, () => query.Try());
	}

	[Fact]
	public static void AMappedQuery_OfNone_IsRefusedAtTry()
	{
		MappedQuery<None> query = DbQuery
			.Text("select 1")
			.Map(static r => new None())
			.Using(Factory);

		AssertRefused("None", TryFix, () => query.Try());
	}

	// Core refuses a named output of object or an exception type (it is a model, not a single value) when the definition is declared,
	// so TryOutput's own guard is behind it: .Try() cannot be reached with such a TOut through the public definition API.
	[Fact]
	public static void AnOutput_OfObjectOrAnExceptionType_IsRefusedByCore_BeforeTry()
	{
		Assert.Throws<InvalidOperationException>(() => DbNonQuery.Procedure("dbo.P").Output<object>("total"));
		Assert.Throws<InvalidOperationException>(() => DbNonQuery.Procedure("dbo.P").Output<Exception>("total"));
	}

	// Core refuses None as well, when the definition is declared (Output<None>() has no member, Output<None>("x") is a model), so a call of this type
	// reaches .Try() only as a default value: the guard sits before anything looks at what the call is bound to.
	[Fact]
	public static void AnOutput_OfNone_IsRefusedAtTry_EvenForADefaultCall()
	{
		BoundCall<OutputKind<None>> call = default;

		AssertRefused("None", TryFix, () => call.Try());
	}

	[Fact]
	public static void AMappedQuery_OfTheBlogModel_IsAccepted()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		Assert.IsType<TryQuery<Post>>(posts.ById(1).Try());
		Assert.IsType<TryQuery<Post>>(posts.All().Try());
	}
}
