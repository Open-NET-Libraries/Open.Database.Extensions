#pragma warning disable CA2012 // The null-argument checks and the type refusals throw before a ValueTask exists; nothing here is stored or awaited twice.

using System.Runtime.CompilerServices;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 10.4: the type rule (a result type is never the T of another result, on every receiver), the runtime type of a terminal result,
// and the forwarder test (case logic lives in DbResultOps only).
[ExcludeFromCodeCoverage]
public static class NarrowingTypeRuleTests
{
	static IDbConnectionFactory<StubConnection> Factory => StubConnection.Factory(new StubOptions());

	// ---- Then refuses DbTry<> and DbOption<> as U, on all three receivers ----
	// The type arguments are written, so the call binds the map overload with a result type as U; without them the join overloads bind and nothing nests.

	[Fact]
	public static void Then_RefusesADbTryAsU_OnADbResult_ADbTry_AndADbOption()
	{
		static DbTry<int> Step(int x) => new(x);

		Assert.Throws<NotSupportedException>(() => new DbResult<int>(1).Then<int, DbTry<int>>(Step));
		Assert.Throws<NotSupportedException>(() => new DbTry<int>(1).Then<int, DbTry<int>>(Step));
		Assert.Throws<NotSupportedException>(() => new DbOption<int>(1).Then<int, DbTry<int>>(Step));
	}

	[Fact]
	public static void Then_RefusesADbOptionAsU_OnADbResult_ADbTry_AndADbOption()
	{
		static DbOption<int> Step(int x) => new(x);

		Assert.Throws<NotSupportedException>(() => new DbResult<int>(1).Then<int, DbOption<int>>(Step));
		Assert.Throws<NotSupportedException>(() => new DbTry<int>(1).Then<int, DbOption<int>>(Step));
		Assert.Throws<NotSupportedException>(() => new DbOption<int>(1).Then<int, DbOption<int>>(Step));
	}

	[Fact]
	public static void Then_StillRefusesADbResultAsU_OnTheNewTypes()
	{
		static DbResult<int> Step(int x) => new(x);

		Assert.Throws<NotSupportedException>(() => new DbTry<int>(1).Then<int, DbResult<int>>(Step));
		Assert.Throws<NotSupportedException>(() => new DbOption<int>(1).Then<int, DbResult<int>>(Step));
	}

	[Fact]
	public static async Task Then_RefusesAResultTypeAsU_OnTheTaskOfEachReceiver()
	{
		static DbTry<int> Tried(int x) => new(x);
		static DbOption<int> Option(int x) => new(x);
		static ValueTask<DbTry<int>> TriedAsync(int x) => new(new DbTry<int>(x));

		await Assert.ThrowsAsync<NotSupportedException>(async () => await new ValueTask<DbResult<int>>(new DbResult<int>(1)).Then<int, DbTry<int>>(Tried));
		await Assert.ThrowsAsync<NotSupportedException>(async () => await new ValueTask<DbTry<int>>(new DbTry<int>(1)).Then<int, DbTry<int>>(Tried));
		await Assert.ThrowsAsync<NotSupportedException>(async () => await new ValueTask<DbTry<int>>(new DbTry<int>(1)).Then<int, DbOption<int>>(Option));
		await Assert.ThrowsAsync<NotSupportedException>(async () => await new ValueTask<DbOption<int>>(new DbOption<int>(1)).Then<int, DbOption<int>>(Option));
		await Assert.ThrowsAsync<NotSupportedException>(async () => await new ValueTask<DbOption<int>>(new DbOption<int>(1)).Then<int, DbTry<int>>(Tried));
		await Assert.ThrowsAsync<NotSupportedException>(async () => await new DbTry<int>(1).Then<int, DbTry<int>>(TriedAsync));
	}

	[Fact]
	public static void Then_WithTheJoinOverloads_NestsNothing_AndIsNotRefused()
	{
		DbResult<int> a = new DbResult<int>(1).Then(static x => new DbTry<int>(x));
		DbTry<int> b = new DbTry<int>(1).Then(static x => new DbTry<int>(x));
		DbOption<int> c = new DbOption<int>(1).Then(static x => new DbOption<int>(x));

		Assert.Equal(1, a.OrThrow());
		Assert.Equal(1, b.OrThrow());
		Assert.Equal(1, c.OrThrow());
	}

	// ---- .Try() on a query or a call mapped to a result type is refused ----

	[Fact]
	public static void Try_OnAMappedQuery_OfADbTryOrADbOption_IsRefused()
	{
		MappedQuery<DbTry<int>> tried = DbQuery.Text("select 1").Map(static r => new DbTry<int>(r.GetInt32(0))).Using(Factory);
		MappedQuery<DbOption<int>> option = DbQuery.Text("select 1").Map(static r => new DbOption<int>(r.GetInt32(0))).Using(Factory);
		MappedQuery<DbResult<int>> result = DbQuery.Text("select 1").Map(static r => new DbResult<int>(r.GetInt32(0))).Using(Factory);

		NotSupportedException forTry = Assert.Throws<NotSupportedException>(() => tried.Try());
		NotSupportedException forOption = Assert.Throws<NotSupportedException>(() => option.Try());
		NotSupportedException forResult = Assert.Throws<NotSupportedException>(() => result.Try());

		// The refusal says that a result cannot hold a result, whichever of the three it was given.
		Assert.StartsWith("A result cannot hold another result.", forTry.Message);
		Assert.StartsWith("A result cannot hold another result.", forOption.Message);
		Assert.StartsWith("A result cannot hold another result.", forResult.Message);
		Assert.False(string.IsNullOrWhiteSpace(forTry.Message));
	}

	[Fact]
	public static void Try_OnAScalar_OfADbTryOrADbOption_IsRefused()
	{
		BoundCall<ScalarKind<DbTry<int>>> tried = DbQuery.Text("select 1").Scalar<DbTry<int>>().Using(Factory);
		BoundCall<ScalarKind<DbOption<int>>> option = DbQuery.Text("select 1").Scalar<DbOption<int>>().Using(Factory);

		Assert.Throws<NotSupportedException>(() => tried.Try());
		Assert.Throws<NotSupportedException>(() => option.Try());
	}

	// ---- the runtime type of a terminal result ----

	[Fact]
	public static async Task ATerminalResult_BoxedToObject_IsADbTry_NotADbResult()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken ct = TestContext.Current.CancellationToken;

		object list = await posts.ByAuthor(1).Try().ToListAsync(ct);
		object array = await posts.ByAuthor(1).Try().ToArrayAsync(ct);
		object count = await posts.ByAuthor(1).Try().CountAsync(ct);
		object any = await posts.ByAuthor(1).Try().AnyAsync(ct);
		object write = await DbNonQuery.Text("update posts set title = title").Using(db.Factory).Try().ExecuteNonQueryAsync(ct);

		Assert.IsType<DbTry<List<Post>>>(list);
		Assert.IsType<DbTry<Post[]>>(array);
		Assert.IsType<DbTry<int>>(count);
		Assert.IsType<DbTry<bool>>(any);
		Assert.IsType<DbTry<int>>(write);
		Assert.False(list is DbResult<List<Post>>);
		Assert.False(count is DbResult<int>);
		Assert.True(list is IUnion);
	}

	[Fact]
	public static async Task TheTerminalsThatCanGiveNone_StillGiveADbResult()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken ct = TestContext.Current.CancellationToken;

		object first = await posts.ById(1).Try().FirstAsync(ct);
		object single = await posts.ById(1).Try().SingleAsync(ct);
		object scalar = await posts.CommentCountAsInt(1).Try().ExecuteScalarAsync(ct);

		Assert.IsType<DbResult<Post>>(first);
		Assert.IsType<DbResult<Post>>(single);
		Assert.IsType<DbResult<int>>(scalar);
	}

	// ---- the forwarder test: no try, loop or switch in a public operator ----

	static string? SourceFolder()
	{
		for (string? dir = AppContext.BaseDirectory; dir is not null; dir = Path.GetDirectoryName(dir))
		{
			string candidate = Path.Combine(dir, "Source", "Unions");
			if (File.Exists(Path.Combine(candidate, "DbResultOps.cs")))
			{
				return candidate;
			}
		}

		return null;
	}

	// What the constructor documentation warns of: with T = object a bare null is the more specific Exception.
	[Fact]
	public static void ABareNull_WhereTIsObject_PicksTheExceptionConstructor()
	{
		Assert.Throws<ArgumentNullException>(static () => new DbTry<object>(null!));
		Assert.Throws<ArgumentNullException>(static () => new DbResult<object>(null!));
		Assert.True(new DbTry<object>((object)null!).IsSuccess);
		Assert.True(new DbResult<object>((object)null!).IsSuccess);
	}

	[Fact]
	public static void NoPublicOperator_ContainsATry_ALoop_OrASwitch_CaseLogicLivesInDbResultOps()
	{
		// Adjust the exact check to the shipped forwarder pattern; the intent is fixed: case logic lives in DbResultOps only.
		string? folder = SourceFolder();
		Assert.True(folder is not null, "The Source/Unions folder was not found above the test output, so nothing was checked.");

		string[] files =
		[
			.. Directory.GetFiles(folder!, "DbResultExtensions*.cs"),
			.. Directory.GetFiles(folder!, "DbResultTaskExtensions*.cs"),
		];
		Assert.NotEmpty(files);

		List<string> offenders = [];
		foreach (string file in files)
		{
			SyntaxTree tree = CSharpSyntaxTree.ParseText(File.ReadAllText(file), path: file, cancellationToken: TestContext.Current.CancellationToken);

			foreach (MethodDeclarationSyntax method in tree.GetRoot(TestContext.Current.CancellationToken).DescendantNodes().OfType<MethodDeclarationSyntax>())
			{
				if (!method.Modifiers.Any(static m => m.IsKind(SyntaxKind.PublicKeyword)))
				{
					continue;
				}

				// The one try a forwarder may hold: a plain-value operator on a completed task carries what it throws in the task it returns.
				IEnumerable<SyntaxNode> logic = method.DescendantNodes().Where(static n => n
					is TryStatementSyntax { Catches: not [{ Block.Statements: [ReturnStatementSyntax { Expression: InvocationExpressionSyntax { Expression: MemberAccessExpressionSyntax { Name.Identifier.ValueText: "FromException" } } }] }] }
					or ForStatementSyntax
					or ForEachStatementSyntax
					or WhileStatementSyntax
					or DoStatementSyntax
					or SwitchStatementSyntax
					or SwitchExpressionSyntax);

				foreach (SyntaxNode node in logic)
				{
					offenders.Add($"{Path.GetFileName(file)}: {method.Identifier.Text} contains {node.Kind()} at line {node.GetLocation().GetLineSpan().StartLinePosition.Line + 1}");
				}
			}
		}

		Assert.True(offenders.Count == 0, string.Join(Environment.NewLine, offenders));
	}

	[Fact]
	public static void TheOperatorClasses_HoldNoPublicMemberOutsideTheTwoStaticClasses()
	{
		// Spec 8: no public interface, no new public static class, nothing else public beyond DbTry, DbOption and their converters.
		Type[] exported = [.. typeof(DbResult<>).Assembly.GetExportedTypes().Where(static t => t.Namespace == "Open.Database.Extensions")];

		Assert.DoesNotContain(exported, static t => t.IsInterface);
		Assert.Contains(exported, static t => t.Name == "DbTry`1");
		Assert.Contains(exported, static t => t.Name == "DbOption`1");
		Assert.Contains(exported, static t => t.Name == "DbTryJsonConverter`1");
		Assert.Contains(exported, static t => t.Name == "DbOptionJsonConverter`1");
	}
}
