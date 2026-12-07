namespace Open.Database.Extensions.Unions.Tests;

// A result of a user's own union (a type declared with the union keyword): produced in the read, switched flat or nested, bound after Then, and what the compiler says about the forms.
// The forms that do not compile are pinned so a user is told the same thing every release.
[ExcludeFromCodeCoverage]
public static class UserUnionTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	public sealed record Published(int Id, string Title);

	public sealed record Draft(int Id);

	public readonly union PostState(Published, Draft);

	static MappedQuery<PostState> StateById(BlogDatabase db, int id)
		=> DbQuery.Text("select id, title, is_published from posts where id = @id")
			.Map<PostState>(static row => row.GetBoolean(2)
				? new Published(row.GetInt32(0), row.GetString(1))
				: new Draft(row.GetInt32(0)))
			.Using(db.Factory)
			.AddParam(id);

	// A flat switch: the union and the case in one pattern, so the switch is complete without a discard.
	static string Flat(DbResult<PostState> result)
		=> result switch
		{
			PostState and Published p => $"published {p.Title}",
			PostState and Draft d => $"draft {d.Id}",
			None => "none",
			Exception ex => ex.GetType().Name,
		};

	static string Nested(DbResult<PostState> result)
		=> result switch
		{
			PostState s => s switch
			{
				Published p => $"published {p.Title}",
				Draft d => $"draft {d.Id}",
			},
			None => "none",
			Exception ex => ex.GetType().Name,
		};

	// ---- Q2g: the union is made in the read ----

	[Fact]
	public static async Task Map_OfAUserUnion_WithASelector_GivesThePublishedCase_TheDraftCase_AndNone()
	{
		using BlogDatabase db = new();

		DbResult<PostState> published = await StateById(db, 1).Try().SingleAsync(Ct);
		DbResult<PostState> draft = await StateById(db, 2).Try().SingleAsync(Ct);
		DbResult<PostState> missing = await StateById(db, 77).Try().SingleAsync(Ct);

		Assert.Equal("published First post", Flat(published));
		Assert.Equal("draft 2", Flat(draft));
		Assert.Equal("none", Flat(missing));
		Assert.Equal("published First post", Nested(published));
		Assert.Equal("draft 2", Nested(draft));
		Assert.Equal("none", Nested(missing));
	}

	[Fact]
	public static async Task AFailingRead_IsTheExceptionArm_OfBothSwitches()
	{
		DbResult<PostState> failed = await DbQuery.Text("select id, title, is_published from posts where id = @id")
			.Map<PostState>(static row => new Draft(row.GetInt32(0)))
			.Using(BlogDatabase.Broken)
			.AddParam("id", 1)
			.Try().SingleAsync(Ct);

		Assert.Equal("SqliteException", Flat(failed));
		Assert.Equal("SqliteException", Nested(failed));
	}

	// ---- Q2a, Q2f: the union is made after the read, in Then ----

	[Fact]
	public static async Task Then_WithAnExplicitReturnType_AMethodGroupAndACast_BuildsTheUnion()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);

		DbResult<PostState> typed = await posts.ById(2).Try().SingleAsync(Ct).Then(PostState (Post post) => post.IsPublished ? new Published(post.Id, post.Title) : new Draft(post.Id));
		DbResult<PostState> group = await posts.ById(1).Try().SingleAsync(Ct).Then(ToState);
		DbResult<PostState> cast = await posts.ById(1).Try().SingleAsync(Ct).Then(static post => post.IsPublished ? (PostState)new Published(post.Id, post.Title) : new Draft(post.Id));

		Assert.Equal("draft 2", Flat(typed));
		Assert.Equal("published First post", Flat(group));
		Assert.Equal("published First post", Flat(cast));
	}

	static PostState ToState(Post post)
		=> post.IsPublished
			? new Published(post.Id, post.Title)
			: new Draft(post.Id);

	// ---- Q2h: Catch takes a case ----

	[Fact]
	public static async Task Catch_TakesACase_WithoutACast()
	{
		DbResult<PostState> failed = await DbQuery.Text("select id, title, is_published from posts where id = @id")
			.Map<PostState>(static row => new Draft(row.GetInt32(0)))
			.Using(BlogDatabase.Broken)
			.AddParam("id", 1)
			.Try().SingleAsync(Ct)
			.Catch(static ex => new Draft(0));

		Assert.Equal("draft 0", Flat(failed));
	}

	// ---- what the compiler says ----

	const string Declarations = """
		sealed record Published(int Id, string Title);
		sealed record Draft(int Id);
		union PostState(Published, Draft);
		""";

	static string[] Errors(string body)
		=> [.. ShapeCompileTests.Diagnose(Declarations + "\n" + body)
			.Where(static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error)
			.Select(static d => d.Id)
			.Distinct()
			.Order()];

	[Fact]
	public static void TheFlatSwitch_IsComplete_WithNoWarning()
	{
		var found = ShapeCompileTests.Diagnose(Declarations + """

			static string M(DbResult<PostState> r)
				=> r switch
				{
					PostState and Published p => p.Title,
					PostState and Draft d => d.Id.ToString(),
					None => "none",
					Exception ex => ex.Message,
				};
			""");

		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}

	[Fact]
	public static void CaseArmsDirectlyOnTheResult_DoNotCompile_CS8121()
		=> Assert.Equal(["CS8121"], Errors("""
			static string M(DbResult<PostState> r)
				=> r switch
				{
					Published p => p.Title,
					Draft d => d.Id.ToString(),
					None => "none",
					Exception ex => ex.Message,
				};
			"""));

	[Fact]
	public static void AnUntypedConditionalInThen_DoesNotCompile_CS0411_ButATypedLambdaAndAMethodGroupDo()
	{
		Assert.Equal(["CS0411"], Errors("""
			static void M(DbResult<Post> r)
			{
				var s = r.Then(static post => post.Id > 1 ? new Published(post.Id, post.Title) : new Draft(post.Id));
			}
			"""));

		Assert.Empty(Errors("""
			static PostState ToState(Post post) => post.Id > 1 ? new Published(post.Id, post.Title) : new Draft(post.Id);

			static void M(DbResult<Post> r)
			{
				DbResult<PostState> a = r.Then(PostState (Post post) => post.Id > 1 ? new Published(post.Id, post.Title) : new Draft(post.Id));
				DbResult<PostState> b = r.Then(ToState);
			}
			"""));
	}

	[Fact]
	public static void OrElse_WithABareCase_DoesNotCompile_CS0029_ButACastedCaseAndCatchDo()
	{
		Assert.Equal(["CS0029", "CS1662"], Errors("""
			static void M(DbResult<PostState> r)
			{
				var s = r.OrElse(static () => new Draft(0));
			}
			"""));

		Assert.Empty(Errors("""
			static void M(DbResult<PostState> r)
			{
				DbResult<PostState> a = r.OrElse(static () => (PostState)new Draft(0));
				DbResult<PostState> b = r.Catch(static ex => new Draft(0));
			}
			"""));
	}
}

[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class UserUnionAllocationTests
{
	static readonly DbResult<UserUnionTests.PostState> Published = new(new UserUnionTests.PostState(new UserUnionTests.Published(1, "t")));
	static readonly DbResult<UserUnionTests.PostState> Draft = new(new UserUnionTests.PostState(new UserUnionTests.Draft(2)));
	static readonly DbResult<UserUnionTests.PostState> NoneResult = new(new None());

	// Every switch form on a result of a struct union: the value arm, the nested arms and the flat arms.
	[Fact]
	public static void EverySwitchForm_OnAResultOfAUserUnion_AllocatesNothing()
	{
		foreach (DbResult<UserUnionTests.PostState> r in new[] { Published, Draft, NoneResult })
		{
			Alloc.AssertZero(() => Sink<int>.Value = r switch
			{
				UserUnionTests.PostState => 1,
				None => 2,
				Exception => 3,
			});

			Alloc.AssertZero(() => Sink<int>.Value = r switch
			{
				UserUnionTests.PostState s => s switch
				{
					UserUnionTests.Published p => p.Id,
					UserUnionTests.Draft d => d.Id,
				},
				None => 0,
				Exception => -1,
			});

			Alloc.AssertZero(() => Sink<int>.Value = r switch
			{
				UserUnionTests.PostState and UserUnionTests.Published p => p.Id,
				UserUnionTests.PostState and UserUnionTests.Draft d => d.Id,
				None => 0,
				Exception => -1,
			});

			Alloc.AssertZero(() => Sink<bool>.Value = r.TryGetValue(out UserUnionTests.PostState _));
		}
	}
}
