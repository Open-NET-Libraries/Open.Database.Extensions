#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use.
#pragma warning disable IDE0350 // The lambdas' parameter types are written where the shape under test is an explicitly typed lambda.

namespace Open.Database.Extensions.Unions.Tests;

// Pinned at compile time: which overload the call forms people write bind to, on a result and on the task of one, now that ThenDo, OnFailure and Then also take a function that returns a ValueTask.
// Each local is explicitly typed, so a call that bound to another overload would not compile.
// What must not compile is compiled in memory with Roslyn, as ShapeCompileTests does.
[ExcludeFromCodeCoverage]
public static class AsyncBindingTests
{
	sealed record Post(int Id, string Title);

	static readonly Post One = new(1, "one");

	static void LogVoid(Post post) { }

	static ValueTask LogValueTask(Post post) => ValueTask.CompletedTask;

	static ValueTask<string> TitleTask(Post post) => new(post.Title);

	static ValueTask<DbResult<string>> TitleResultTask(Post post) => new(new DbResult<string>(post.Title));

	static string Title(Post post) => post.Title;

	static DbResult<string> TitleResult(Post post) => new(post.Title);

	static void LogError(Exception ex) { }

	static ValueTask LogErrorValueTask(Exception ex) => ValueTask.CompletedTask;

	// ---- ThenDo ----

	[Fact]
	public static async Task ThenDo_OnAResult_AnAsyncShape_BindsTheAwaitedForm_AndASynchronousShape_KeepsTheAction()
	{
		DbResult<Post> r = new(One);
		List<Post> seen = [];
		HashSet<Post> set = [];
		int count = 0;

		ValueTask<DbResult<Post>> a1 = r.ThenDo(async post => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a2 = r.ThenDo(static async post => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a3 = r.ThenDo("s", static async (s, post) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a4 = r.ThenDo(async ValueTask (Post post) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a5 = r.ThenDo(LogValueTask);
		Func<Post, ValueTask> variable = LogValueTask;
		ValueTask<DbResult<Post>> a6 = r.ThenDo(variable);
		ValueTask<DbResult<Post>> a7 = r.ThenDo(static post => ValueTask.CompletedTask);

		DbResult<Post> s1 = r.ThenDo(static post => LogVoid(post));
		DbResult<Post> s2 = r.ThenDo(LogVoid);
		DbResult<Post> s3 = r.ThenDo("s", static (s, post) => LogVoid(post));
		Action<Post> action = LogVoid;
		DbResult<Post> s4 = r.ThenDo(action);
		DbResult<Post> s5 = r.ThenDo(post => seen.Add(post));
		DbResult<Post> s6 = r.ThenDo(post => set.Add(post));
		DbResult<Post> s7 = r.ThenDo(post => count++);

		// A lambda that returns a Task without awaiting it binds the Action: the task is dropped. This is the gap the docs name.
		DbResult<Post> dropped = r.ThenDo(static post => Task.FromResult(1));

		foreach (ValueTask<DbResult<Post>> awaited in new[] { a1, a2, a3, a4, a5, a6, a7 })
		{
			Assert.True((await awaited).IsSuccess);
		}

		Assert.True(new[] { s1, s2, s3, s4, s5, s6, s7, dropped }.All(static s => s.IsSuccess));
		Assert.Equal([One], seen);
		Assert.Equal(1, count);
	}

	[Fact]
	public static async Task ThenDo_OnTheTaskOfAResult_AnAsyncShape_BindsTheAwaitedForm_AndASynchronousShape_KeepsTheAction()
	{
		ValueTask<DbResult<Post>> t = new(new DbResult<Post>(One));
		List<Post> seen = [];

		ValueTask<DbResult<Post>> a1 = t.ThenDo(async post => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a2 = t.ThenDo(static async post => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a3 = t.ThenDo("s", static async (s, post) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a4 = t.ThenDo(async ValueTask (Post post) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a5 = t.ThenDo(LogValueTask);
		Func<Post, ValueTask> variable = LogValueTask;
		ValueTask<DbResult<Post>> a6 = t.ThenDo(variable);
		ValueTask<DbResult<Post>> a7 = t.ThenDo(static post => ValueTask.CompletedTask);

		ValueTask<DbResult<Post>> s1 = t.ThenDo(static post => LogVoid(post));
		ValueTask<DbResult<Post>> s2 = t.ThenDo(LogVoid);
		ValueTask<DbResult<Post>> s3 = t.ThenDo("s", static (s, post) => LogVoid(post));
		Action<Post> action = LogVoid;
		ValueTask<DbResult<Post>> s4 = t.ThenDo(action);
		ValueTask<DbResult<Post>> s5 = t.ThenDo(post => seen.Add(post));
		ValueTask<DbResult<Post>> dropped = t.ThenDo(static post => Task.FromResult(1));

		foreach (ValueTask<DbResult<Post>> task in new[] { a1, a2, a3, a4, a5, a6, a7, s1, s2, s3, s4, s5, dropped })
		{
			Assert.True((await task).IsSuccess);
		}
	}

	// ---- OnFailure ----

	[Fact]
	public static async Task OnFailure_OnBothReceivers_AnAsyncShape_BindsTheAwaitedForm_AndASynchronousShape_KeepsTheAction()
	{
		DbResult<Post> r = new(new InvalidOperationException("x"));
		ValueTask<DbResult<Post>> t = new(r);

		ValueTask<DbResult<Post>> a1 = r.OnFailure(async ex => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a2 = r.OnFailure("s", static async (s, ex) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a3 = r.OnFailure(async ValueTask (Exception ex) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a4 = r.OnFailure(LogErrorValueTask);
		ValueTask<DbResult<Post>> a5 = t.OnFailure(async ex => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a6 = t.OnFailure("s", static async (s, ex) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a7 = t.OnFailure(async ValueTask (Exception ex) => { await Task.Yield(); });
		ValueTask<DbResult<Post>> a8 = t.OnFailure(LogErrorValueTask);

		DbResult<Post> s1 = r.OnFailure(static ex => LogError(ex));
		DbResult<Post> s2 = r.OnFailure(LogError);
		DbResult<Post> s3 = r.OnFailure("s", static (s, ex) => LogError(ex));
		ValueTask<DbResult<Post>> s4 = t.OnFailure(static ex => LogError(ex));
		ValueTask<DbResult<Post>> s5 = t.OnFailure("s", static (s, ex) => LogError(ex));
		DbResult<Post> dropped = r.OnFailure(static ex => Task.FromResult(1));

		foreach (ValueTask<DbResult<Post>> task in new[] { a1, a2, a3, a4, a5, a6, a7, a8, s4, s5 })
		{
			Assert.True((await task).IsFailure);
		}

		Assert.True(new[] { s1, s2, s3, dropped }.All(static s => s.IsFailure));
	}

	// ---- Then (probe R4 T3 and R5 U4) ----

	[Fact]
	public static async Task Then_OnAResult_BindsTheFlatteningForm_WhereTheFunctionReturnsAValueTask()
	{
		DbResult<Post> r = new(One);

		DbResult<string> p1 = r.Then(post => post.Title);
		DbResult<string> p2 = r.Then(post => new DbResult<string>(post.Title));
		DbResult<string> p3 = r.Then(Title);
		DbResult<string> p4 = r.Then(TitleResult);
		DbResult<int> p5 = r.Then<Post, int>(static post => post.Id + 1);

		ValueTask<DbResult<string>> a1 = r.Then(post => new ValueTask<DbResult<string>>(new DbResult<string>(post.Title)));
		ValueTask<DbResult<string>> a2 = r.Then(post => new ValueTask<string>(post.Title));
		ValueTask<DbResult<string>> a3 = r.Then(async post => post.Title);
		ValueTask<DbResult<string>> a4 = r.Then(async post => new DbResult<string>(post.Title));
		ValueTask<DbResult<string>> a5 = r.Then(async post =>
		{
			await Task.Yield();
			return post.Title;
		});
		ValueTask<DbResult<string>> a6 = r.Then(async ValueTask<string> (Post post) => post.Title);
		ValueTask<DbResult<string>> a7 = r.Then(async ValueTask<DbResult<string>> (Post post) => new DbResult<string>(post.Title));
		ValueTask<DbResult<string>> a8 = r.Then(TitleTask);
		ValueTask<DbResult<string>> a9 = r.Then(TitleResultTask);
		ValueTask<DbResult<int>> a10 = r.Then<Post, int>(async post => post.Id + 1);
		Func<Post, ValueTask<string>> variable = TitleTask;
		ValueTask<DbResult<string>> a11 = r.Then(variable);

		Assert.Equal("one", p1.OrThrow());
		Assert.Equal("one", p2.OrThrow());
		Assert.Equal("one", p3.OrThrow());
		Assert.Equal("one", p4.OrThrow());
		Assert.Equal(2, p5.OrThrow());

		foreach (ValueTask<DbResult<string>> task in new[] { a1, a2, a3, a4, a5, a6, a7, a8, a9, a11 })
		{
			Assert.Equal("one", (await task).OrThrow());
		}

		Assert.Equal(2, (await a10).OrThrow());
	}

	[Fact]
	public static async Task Then_OnTheTaskOfAResult_BindsTheFlatteningForm_WhereTheFunctionReturnsAValueTask()
	{
		ValueTask<DbResult<Post>> t = new(new DbResult<Post>(One));

		ValueTask<DbResult<string>> p1 = t.Then(post => post.Title);
		ValueTask<DbResult<string>> p2 = t.Then(post => new DbResult<string>(post.Title));
		ValueTask<DbResult<string>> p3 = t.Then(post => new ValueTask<DbResult<string>>(new DbResult<string>(post.Title)));
		ValueTask<DbResult<string>> p4 = t.Then(Title);
		ValueTask<DbResult<string>> p5 = t.Then(TitleResult);
		ValueTask<DbResult<string>> p6 = t.Then(TitleResultTask);

		ValueTask<DbResult<string>> a1 = t.Then(post => new ValueTask<string>(post.Title));
		ValueTask<DbResult<string>> a2 = t.Then(async post => post.Title);
		ValueTask<DbResult<string>> a3 = t.Then(async post => new DbResult<string>(post.Title));
		ValueTask<DbResult<string>> a4 = t.Then(async post =>
		{
			await Task.Yield();
			return post.Title;
		});
		ValueTask<DbResult<string>> a5 = t.Then(async ValueTask<string> (Post post) => post.Title);
		ValueTask<DbResult<string>> a6 = t.Then(async ValueTask<DbResult<string>> (Post post) => new DbResult<string>(post.Title));
		ValueTask<DbResult<string>> a7 = t.Then(TitleTask);
		ValueTask<DbResult<int>> a8 = t.Then<Post, int>(async post => post.Id + 1);

		foreach (ValueTask<DbResult<string>> task in new[] { p1, p2, p3, p4, p5, p6, a1, a2, a3, a4, a5, a6, a7 })
		{
			Assert.Equal("one", (await task).OrThrow());
		}

		Assert.Equal(2, (await a8).OrThrow());
	}

	// A result-returning async lambda binds the result-returning form: the result is not nested, so guard 1 is not met.
	[Fact]
	public static async Task Then_AnAsyncLambdaThatReturnsAResult_GivesAResultOfItsValue_OnBothReceivers()
	{
		DbResult<int> r = new(1);
		ValueTask<DbResult<int>> t = new(r);

		ValueTask<DbResult<int>> onResult = r.Then(async x => new DbResult<int>(x + 1));
		ValueTask<DbResult<int>> onTask = t.Then(async x => new DbResult<int>(x + 1));

		Assert.Equal(2, (await onResult).OrThrow());
		Assert.Equal(2, (await onTask).OrThrow());
	}

	// A user's union as the result, in the shapes of probe R4 T3.
	[Fact]
	public static async Task Then_AUserUnion_BindsAsItDid()
	{
		DbResult<Post> r = new(One);
		ValueTask<DbResult<Post>> t = new(r);

		DbResult<Switch> viaLambdaType = r.Then(Switch (post) => post.Id > 0 ? new On() : new Off());
		DbResult<Switch> viaCast = r.Then(post => post.Id > 0 ? (Switch)new On() : new Off());
		ValueTask<DbResult<Switch>> onTask = t.Then(Switch (post) => post.Id > 0 ? new On() : new Off());
		ValueTask<DbResult<Switch>> onTaskAsync = t.Then(async ValueTask<Switch> (Post post) =>
		{
			await Task.Yield();
			return new On();
		});

		Assert.IsType<On>(viaLambdaType.OrThrow().Value);
		Assert.IsType<On>(viaCast.OrThrow().Value);
		Assert.IsType<On>((await onTask).OrThrow().Value);
		Assert.IsType<On>((await onTaskAsync).OrThrow().Value);
	}

	public sealed record On;

	public sealed record Off;

	public readonly union Switch(On, Off);

	// ---- what stays a compile error, and what the call with a null literal does ----

	static void AssertErrors(List<string> mismatches, string body, params string[] ids)
	{
		var found = ShapeCompileTests.Diagnose(body);
		string[] errors = [.. found.Where(static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error).Select(static d => d.Id).Distinct().Order()];

		if (!ids.Order().SequenceEqual(errors))
		{
			mismatches.Add($"{body} => expected [{string.Join(", ", ids)}], got [{string.Join(", ", errors)}]: {ShapeCompileTests.Show(found)}");
		}
	}

	[Fact]
	public static void ATaskLambda_InThenDoOrOnFailure_DoesNotCompile_OnBothReceivers()
	{
		List<string> bad = [];
		AssertErrors(bad, "static void M(DbResult<Post> r) { r.ThenDo(async Task (Post p) => { await Task.Yield(); }); }", "CS8934");
		AssertErrors(bad, "static void M(ValueTask<DbResult<Post>> t) { t.ThenDo(async Task (Post p) => { await Task.Yield(); }); }", "CS1929");
		AssertErrors(bad, "static void M(DbResult<Post> r) { r.ThenDo(\"s\", async Task (string s, Post p) => { await Task.Yield(); }); }", "CS8934");
		AssertErrors(bad, "static void M(DbResult<Post> r) { r.OnFailure(async Task (Exception e) => { await Task.Yield(); }); }", "CS8934");
		AssertErrors(bad, "static void M(ValueTask<DbResult<Post>> t) { t.OnFailure(async Task (Exception e) => { await Task.Yield(); }); }", "CS8934");
		AssertErrors(bad, "static void M(ValueTask<DbResult<Post>> t) { t.OnFailure(\"s\", async Task (string s, Exception e) => { await Task.Yield(); }); }", "CS8934");

		Assert.True(bad.Count == 0, string.Join(Environment.NewLine, bad));
	}

	[Fact]
	public static void ATaskMethodGroup_InThenDoOrOnFailure_DoesNotCompile_OnBothReceivers()
	{
		List<string> bad = [];
		AssertErrors(bad, "static Task Log(Post p) => Task.CompletedTask; static void M(DbResult<Post> r) { r.ThenDo(Log); }", "CS0407");
		AssertErrors(bad, "static Task Log(Post p) => Task.CompletedTask; static void M(ValueTask<DbResult<Post>> t) { t.ThenDo(Log); }", "CS0407");
		AssertErrors(bad, "static Task Log(Exception e) => Task.CompletedTask; static void M(DbResult<Post> r) { r.OnFailure(Log); }", "CS0407");
		AssertErrors(bad, "static Task Log(Exception e) => Task.CompletedTask; static void M(ValueTask<DbResult<Post>> t) { t.OnFailure(Log); }", "CS0407");

		Assert.True(bad.Count == 0, string.Join(Environment.NewLine, bad));
	}

	[Fact]
	public static void ThenDo_AndOnFailure_WithANullLiteral_BindAnOverload_AndWarnAboutTheNull()
	{
		foreach (string call in new[]
		{
			"r.ThenDo(null)", "t.ThenDo(null)", "r.ThenDo(\"s\", null)", "t.ThenDo(\"s\", null)",
			"r.OnFailure(null)", "t.OnFailure(null)", "r.OnFailure(\"s\", null)", "t.OnFailure(\"s\", null)",
		})
		{
			var found = ShapeCompileTests.Diagnose(
				$"static void M(DbResult<Post> r, ValueTask<DbResult<Post>> t) {{ {call}; }}");

			// Observed on the real overloads: not ambiguous (no error), the null converts with warning CS8625 only.
			Assert.True(
				found.All(static d => d.Id == "CS8625"),
				$"{call}: {ShapeCompileTests.Show(found)}");
			Assert.NotEmpty(found);
		}
	}

	[Fact]
	public static void AnAsyncLambda_InTheOtherOperators_StaysACompileError()
	{
		List<string> bad = [];
		// OnlyIf, Where, Catch, Or(factory) and a plain-receiver OrElse take a plain function only: the compiler refuses an async lambda.
		AssertErrors(bad, "static void M(DbResult<Post> r) { r.OnlyIf(async p => true); }", "CS4010");
		AssertErrors(bad, "static void M(ValueTask<DbResult<Post>> t) { t.OnlyIf(async p => true); }", "CS4010");
		AssertErrors(bad, "static void M(DbResult<List<Post>> r) { r.Where(async p => true); }", "CS4010");
		AssertErrors(bad, "static void M(DbResult<Post> r, Post fb) { r.Catch(async ex => fb); }", "CS1929");
		AssertErrors(bad, "static void M(ValueTask<DbResult<Post>> t, Post fb) { t.Catch(async ex => fb); }", "CS1929");
		AssertErrors(bad, "static void M(ValueTask<DbResult<Post>> t, Post fb) { t.Or(async () => fb); }", "CS1929");
		AssertErrors(bad, "static void M(DbResult<Post> r, Post fb) { r.Or(async () => fb); }", "CS1660");
		AssertErrors(bad, "static void M(DbResult<Post> r, Post fb) { r.OrElse(async () => new DbResult<Post>(fb)); }", "CS4010");

		Assert.True(bad.Count == 0, string.Join(Environment.NewLine, bad));
	}

	// A lambda that only throws, or answers default, fits every overload of its shape. Where a ValueTask form exists (ThenDo, OnFailure) it binds that one on the plain receiver;
	// where none does (Catch, Or, OnlyIf, plain OrElse) it must keep binding the synchronous one, so a future overload cannot break these.
	[Fact]
	public static void AThrowOnlyLambda_OnThenDoAndOnFailure_OfAPlainResult_BindsTheValueTaskForm()
	{
		var found = ShapeCompileTests.Diagnose("""
			static void M(DbResult<int> r)
			{
				ValueTask<DbResult<int>> a = r.OnFailure(ex => throw new InvalidOperationException());
				ValueTask<DbResult<int>> b = r.ThenDo(x => throw new InvalidOperationException());
				ValueTask<DbResult<int>> c = r.OnFailure(ex => { throw new InvalidOperationException(); });
			}
			""");

		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}

	[Fact]
	public static void AThrowOnlyOrDefaultBodiedLambda_OnCatchOrOnlyIfOrAndOrElse_BindsTheSynchronousForm()
	{
		var found = ShapeCompileTests.Diagnose("""
			static void M(DbResult<int> r, ValueTask<DbResult<int>> t)
			{
				int a = r.Or(() => throw new InvalidOperationException());
				int b = r.Or(() => default);
				DbResult<int> c = r.Catch(ex => throw new InvalidOperationException());
				DbResult<int> d = r.Catch(ex => default);
				DbResult<int> e = r.Catch((InvalidOperationException ex) => throw new InvalidOperationException());
				DbResult<int> f = r.Catch((InvalidOperationException ex) => default);
				DbResult<int> g = r.OnlyIf(x => throw new InvalidOperationException());
				DbResult<int> h = r.OrElse(() => throw new InvalidOperationException());
				DbResult<int> i = r.OrElse(() => default);

				ValueTask<int> j = t.Or(() => throw new InvalidOperationException());
				ValueTask<int> k = t.Or(() => default);
				ValueTask<DbResult<int>> l = t.Catch(ex => throw new InvalidOperationException());
				ValueTask<DbResult<int>> m = t.Catch(ex => default);
				ValueTask<DbResult<int>> n = t.Catch((InvalidOperationException ex) => default);
				ValueTask<DbResult<int>> o = t.OnlyIf(x => throw new InvalidOperationException());
			}
			""");

		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}
}