#pragma warning disable CA2012 // The null-argument checks throw from inside a lambda before a ValueTask exists; nothing here is stored or awaited twice.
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

	// ---- a task or a result as the type of a result: Then, Try, Match ----

	const string ThenTask
		= "Then does not await a Task. Write async x => await Step(x), which Then awaits, or return a ValueTask. For a step that returns nothing, use OnSuccess.";

	const string ThenResult
		= "A result cannot hold another result. Remove the type arguments from Then; it flattens a result-returning step by itself.";

	const string HoldsTask
		= "A DbResult cannot hold a task, which nothing would await.";

	const string HoldsResult
		= "A DbResult cannot hold another DbResult.";

	const string MatchTask
		= "Match cannot return a task: Match does not await what a handler returns, so an exception inside it would be lost. Await the result first, or switch on the result and await the arm.";

	// Every Then overload, on a result, on a completed task and on a task that has not completed: the call throws, before anything is awaited.
	static async Task AssertThenRefused<U>(string message)
	{
		DbResult<int> result = new(1);
		ValueTask<DbResult<int>> completed = new(result);
		ValueTask<DbResult<int>> suspended = Modes.Later(result);
		static U Map(int _) => default!;
		static DbResult<U> Next(int _) => default;
		static ValueTask<U> MapAsync(int _) => default;
		static ValueTask<DbResult<U>> NextAsync(int _) => default;

		Func<int, U> map = Map;
		Func<int, DbResult<U>> next = Next;
		Func<int, ValueTask<U>> mapAsync = MapAsync;
		Func<int, ValueTask<DbResult<U>>> nextAsync = NextAsync;

		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => result.Then(map)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => result.Then(next)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => result.Then(mapAsync)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => result.Then(nextAsync)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => completed.Then(map)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => completed.Then(next)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => completed.Then(mapAsync)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => completed.Then(nextAsync)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => suspended.Then(map)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => suspended.Then(next)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => suspended.Then(mapAsync)).Message);
		Assert.Equal(message, Assert.Throws<NotSupportedException>(() => suspended.Then(nextAsync)).Message);

		// The receiver is left alone: it can still be awaited.
		Assert.Equal(1, (await suspended).OrThrow());
	}

	[Fact]
	public static async Task Then_RefusesATask_OnEveryOverload_WithTheFix()
	{
		await AssertThenRefused<Task>(ThenTask);
		await AssertThenRefused<Task<int>>(ThenTask);
		await AssertThenRefused<ValueTask>(ThenTask);
		await AssertThenRefused<ValueTask<int>>(ThenTask);
	}

	[Fact]
	public static async Task Then_RefusesAResult_OnEveryOverload_WithTheFix()
	{
		await AssertThenRefused<DbResult<int>>(ThenResult);
		await AssertThenRefused<DbResult<string>>(ThenResult);
	}

	[Fact]
	public static async Task Then_StillRefusesObjectNoneAndAnException_WithTheOldSentence()
	{
		const string Fix = "Return the value's own type from the delegate.";

		await AssertThenRefused<object>($"A DbResult<Object> cannot tell a value from no row or a failure. {Fix}");
		await AssertThenRefused<None>($"A DbResult<None> cannot tell a value from no row or a failure. {Fix}");
		await AssertThenRefused<InvalidOperationException>($"A DbResult<InvalidOperationException> cannot tell a value from no row or a failure. {Fix}");
	}

	[Fact]
	public static void Then_RefusesAnAsyncTaskLambda_WithTheFix()
	{
		DbResult<int> result = new(1);

		NotSupportedException ex = Assert.Throws<NotSupportedException>(
			() => result.Then(static async Task<int> (int x) =>
			{
				await Task.Yield();
				return x;
			}));

		Assert.Equal(ThenTask, ex.Message);
		Assert.DoesNotContain('`', ex.Message);
	}

	[Fact]
	public static void Then_DoesNotRefuse_AFunction_ATupleHoldingATask_OrAListOfTasks()
	{
		DbResult<int> result = new(1);

		DbResult<Func<Task>> function = result.Then(static x => (Func<Task>)(() => Task.CompletedTask));
		DbResult<(Task<int>, int)> tuple = result.Then(static x => (Task.FromResult(x), x));
		DbResult<List<Task<int>>> tasks = new DbResult<List<int>>([1, 2]).Select(static x => Task.FromResult(x));

		Assert.True(function.IsSuccess);
		Assert.True(tuple.IsSuccess);
		Assert.Equal(2, tasks.OrThrow().Count);
	}

	[Fact]
	public static void Scalar_OfATaskOrAResult_IsRefusedAtTry_WithTheFix()
	{
		BoundCall<ScalarKind<Task<int>>> task = DbQuery.Text("select 1").Scalar<Task<int>>().Using(Factory);
		BoundCall<ScalarKind<ValueTask<int>>> valueTask = DbQuery.Text("select 1").Scalar<ValueTask<int>>().Using(Factory);
		BoundCall<ScalarKind<DbResult<int>>> result = DbQuery.Text("select 1").Scalar<DbResult<int>>().Using(Factory);

		Assert.Equal($"{HoldsTask} {TryFix}", Assert.Throws<NotSupportedException>(() => task.Try()).Message);
		Assert.Equal($"{HoldsTask} {TryFix}", Assert.Throws<NotSupportedException>(() => valueTask.Try()).Message);
		Assert.Equal($"{HoldsResult} {TryFix}", Assert.Throws<NotSupportedException>(() => result.Try()).Message);
	}

	[Fact]
	public static void AMappedQuery_OfATask_IsRefusedAtTry_WithTheFix()
	{
		MappedQuery<Task<int>> query = DbQuery
			.Text("select 1")
			.Map(static r => Task.FromResult(r.GetInt32(0)))
			.Using(Factory);

		Assert.Equal($"{HoldsTask} {TryFix}", Assert.Throws<NotSupportedException>(() => query.Try()).Message);
	}

	// Match does not await what a handler returns, so a task is refused at the call on all four overloads, whatever the receiver is.
	static async Task AssertMatchRefused<TResult>()
	{
		DbResult<int> result = new(1);
		ValueTask<DbResult<int>> completed = new(result);
		ValueTask<DbResult<int>> suspended = Modes.Later(result);
		static TResult Value(int _) => default!;
		static TResult None() => default!;
		static TResult Failure(Exception _) => default!;

		Func<int, TResult> value = Value;
		Func<TResult> none = None;
		Func<Exception, TResult> failure = Failure;

		Assert.Equal(MatchTask, Assert.Throws<NotSupportedException>(() => result.Match(value, none)).Message);
		Assert.Equal(MatchTask, Assert.Throws<NotSupportedException>(() => result.Match(value, none, failure)).Message);
		Assert.Equal(MatchTask, Assert.Throws<NotSupportedException>(() => completed.Match(value, none)).Message);
		Assert.Equal(MatchTask, Assert.Throws<NotSupportedException>(() => completed.Match(value, none, failure)).Message);
		Assert.Equal(MatchTask, Assert.Throws<NotSupportedException>(() => suspended.Match(value, none)).Message);
		Assert.Equal(MatchTask, Assert.Throws<NotSupportedException>(() => suspended.Match(value, none, failure)).Message);

		Assert.Equal(1, (await suspended).OrThrow());
	}

	[Fact]
	public static async Task Match_RefusesATask_OnAllFourOverloads_ForEveryTaskShape()
	{
		await AssertMatchRefused<Task>();
		await AssertMatchRefused<Task<string>>();
		await AssertMatchRefused<ValueTask>();
		await AssertMatchRefused<ValueTask<string>>();
	}

	[Fact]
	public static async Task Match_DoesNotRefuse_ATaskTypedAsObject_OrAFunction()
	{
		DbResult<int> result = new(1);

		object task = result.Match<int, object>(static _ => Task.CompletedTask, static () => Task.CompletedTask);
		Func<Task> function = result.Match(static _ => (Func<Task>)(() => Task.CompletedTask), static () => () => Task.CompletedTask);
		object viaTask = await Modes.Later(result).Match<int, object>(static _ => Task.CompletedTask, static () => Task.CompletedTask);

		Assert.True(task is Task);
		Assert.NotNull(function);
		Assert.True(viaTask is Task);
	}
}