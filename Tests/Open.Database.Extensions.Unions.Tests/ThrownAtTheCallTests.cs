using System.Data;
using Microsoft.Data.Sqlite;

namespace Open.Database.Extensions.Unions.Tests;

// What a terminal throws before a task exists (A3.10): a misuse is thrown with Core's own message, not turned into a failure case;
// anything else that reaches the caller from the provider at the call is the failure case.
// The terminal's token already canceled is a cancellation, never a case.
[ExcludeFromCodeCoverage]
public static class ThrownAtTheCallTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	sealed record Created(int PostId);

	const string DefaultQuery
		= "This query is a default value; it was not created by Map<T>(). Create the query with Map<T>(), then call .Try() on it.";

	const string DefaultCommand
		= "This TryCommand was not made by .Try(); a default value cannot be used. Call .Try() on the command.";

	// The message of an exception that a call throws, at the call or when its task is awaited.
	static async Task<string> ThrownBy(Func<Task> call)
	{
		InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(call);
		return ex.Message;
	}

#pragma warning disable CA2012 // Each call below throws before it returns a ValueTask.

	// ---- a default value ----

	[Fact]
	public static async Task ADefaultBoundNonQuery_ThrowsCoresException_AtTheCall()
	{
		BoundCall<NonQueryKind> call = default;

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => call.Try().ExecuteNonQueryAsync(Ct));
		string core = await ThrownBy(async () => await call.ExecuteNonQueryAsync(Ct));

		Assert.Equal(core, thrown.Message);
	}

	[Fact]
	public static async Task ADefaultBoundScalar_ThrowsCoresException_AtTheCall()
	{
		BoundCall<ScalarKind<int>> call = default;

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => call.Try().ExecuteScalarAsync(Ct));
		string core = await ThrownBy(async () => await call.ExecuteScalarAsync(Ct));

		Assert.Equal(core, thrown.Message);
	}

	[Fact]
	public static async Task ADefaultBoundOutput_ThrowsCoresException_AtTheCall()
	{
		BoundCall<OutputKind<int>> call = default;

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => call.Try().ExecuteOutputAsync(Ct));
		string core = await ThrownBy(async () => await call.ExecuteOutputAsync(Ct));

		Assert.Equal(core, thrown.Message);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_OnADefaultBoundCall_ThrowsCoresException_AtTheCall()
	{
		BoundCall<NonQueryKind> call = default;

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => call.Try().ExecuteReturnAsync<int>(Ct));
		string core = await ThrownBy(async () => await call.ExecuteReturnAsync<int>(Ct));

		Assert.Equal(core, thrown.Message);
	}

	[Fact]
	public static void ADefaultQuery_ThrowsAtTheCall_OnEveryTerminal()
	{
		MappedQuery<Post> query = default;

		// Either .Try() or the terminal refuses it; none of them gives a case.
		Assert.All(
			new Func<ValueTask>[]
			{
				() => query.Try().FirstAsync(Ct).AsTaskValue(),
				() => query.Try().SingleAsync(Ct).AsTaskValue(),
				() => query.Try().ToListAsync(Ct).AsTaskValue(),
				() => query.Try().ToArrayAsync(Ct).AsTaskValue(),
				() => query.Try().ToImmutableArrayAsync(Ct).AsTaskValue(),
				() => query.Try().ToHashSetAsync(Ct).AsTaskValue(),
				() => query.Try().ToDictionaryAsync(static p => p.Id, Ct).AsTaskValue(),
				() => query.Try().AnyAsync(Ct).AsTaskValue(),
				() => query.Try().CountAsync(Ct).AsTaskValue(),
			},
			call => Assert.Throws<InvalidOperationException>(() => call()));
	}

	[Fact]
	public static void ADefaultTryQuery_ThrowsAtTheCall_OnEveryTerminal()
	{
		TryQuery<Post> query = default;

		Assert.All(
			new Func<ValueTask>[]
			{
				() => query.FirstAsync(Ct).AsTaskValue(),
				() => query.SingleAsync(Ct).AsTaskValue(),
				() => query.ToListAsync(Ct).AsTaskValue(),
				() => query.ToArrayAsync(Ct).AsTaskValue(),
				() => query.ToImmutableArrayAsync(Ct).AsTaskValue(),
				() => query.ToHashSetAsync(Ct).AsTaskValue(),
				() => query.ToDictionaryAsync(static p => p.Id, Ct).AsTaskValue(),
				() => query.ToDictionaryAsync(static p => p.Id, static p => p.Title, Ct).AsTaskValue(),
				() => query.AnyAsync(Ct).AsTaskValue(),
				() => query.CountAsync(Ct).AsTaskValue(),
			},
			call => Assert.Equal(DefaultQuery, Assert.Throws<InvalidOperationException>(() => call()).Message));
	}

	[Fact]
	public static void ADefaultTryCommand_ThrowsAtTheCall()
	{
		TryCommand command = default;

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => command.ExecuteNonQueryAsync(Ct));

		Assert.Equal(DefaultCommand, thrown.Message);
	}

	[Fact]
	public static void ANullExpressiveCommand_IsRefusedAtTry()
	{
		ArgumentNullException ex = Assert.Throws<ArgumentNullException>(
			() => TryExtensions.Try((ExpressiveDbCommand)null!));

		Assert.Equal("command", ex.ParamName);
		Assert.Contains("expressive command", ex.Message);
	}

	// ---- ExecuteReturnAsync<T>: a model, and a capture of the return code ----

	static BoundCall<NonQueryKind> Write(BlogDatabase db)
		=> DbNonQuery
			.Text("delete from posts where id = @id")
			.Using(db.Factory)
			.AddParam("id", 1);

	[Fact]
	public static async Task ExecuteReturnAsync_WithAModel_ThrowsCoresException_AtTheCall()
	{
		using BlogDatabase db = new();
		BoundCall<NonQueryKind> call = Write(db);

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => call.Try().ExecuteReturnAsync<Created>(Ct));
		string core = await ThrownBy(async () => await call.ExecuteReturnAsync<Created>(Ct));

		Assert.Equal(core, thrown.Message);
		Assert.Contains("The return code is one integer", thrown.Message);
	}

	[Fact]
	public static async Task ExecuteReturnAsync_WithACaptureOfTheReturnCode_ThrowsCoresException_AtTheCall()
	{
		using BlogDatabase db = new();
		// A capture is used once, so each call below has its own.
		BoundCall<NonQueryKind> forTry = Write(db).CaptureReturn(out DbCapture<int> _);
		BoundCall<NonQueryKind> forCore = Write(db).CaptureReturn(out DbCapture<int> _);

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(
			() => forTry.Try().ExecuteReturnAsync<int>(Ct));
		string core = await ThrownBy(async () => await forCore.ExecuteReturnAsync<int>(Ct));

		Assert.Equal(core, thrown.Message);
	}

	[Theory]
	[InlineData(typeof(object), "Object")]
	[InlineData(typeof(None), "None")]
	[InlineData(typeof(InvalidOperationException), "InvalidOperationException")]
	[InlineData(typeof(Exception), "Exception")]
	public static void ExecuteReturnAsync_WithATypeThatCollides_ThrowsWithItsFix(
		Type type,
		string name)
	{
		using BlogDatabase db = new();
		TryNonQuery stage = Write(db).Try();
		var method = typeof(TryNonQuery)
			.GetMethod(nameof(TryNonQuery.ExecuteReturnAsync))!
			.MakeGenericMethod(type);

		System.Reflection.TargetInvocationException wrapper = Assert.Throws<System.Reflection.TargetInvocationException>(
			() => method.Invoke(stage, [Ct]));

		NotSupportedException ex = Assert.IsType<NotSupportedException>(wrapper.InnerException);
		Assert.Equal(
			$"A DbResult<{name}> cannot tell a value from no row or a failure. Ask for the return code's own type (for example int).",
			ex.Message);
	}

#pragma warning restore CA2012

	// ---- the provider throws from the call itself: a failure case ----

	static readonly InvalidOperationException ProviderError = new("The provider refused the call.");

	public static TheoryData<bool> WhereTheProviderThrows
		=> new(true, false);

	static MappedQuery<Post> FaultyQuery(bool atCreateCommand)
		=> DbQuery
			.Text("select 1")
			.Map<Post>()
			.Using(StubConnection.Factory(new() { Error = ProviderError, ThrowAtCreateCommand = atCreateCommand }));

	[Theory]
	[MemberData(nameof(WhereTheProviderThrows))]
	public static async Task AProviderThatThrowsAtTheCall_GivesTheFailure_OnEveryRowsTerminal(bool atCreateCommand)
	{
		TryQuery<Post> query = FaultyQuery(atCreateCommand).Try();

		DbResult<Post> first = await query.FirstAsync(Ct);
		DbResult<Post> single = await query.SingleAsync(Ct);
		DbResult<List<Post>> list = await query.ToListAsync(Ct);
		DbResult<Post[]> array = await query.ToArrayAsync(Ct);
		DbResult<ImmutableArray<Post>> immutable = await query.ToImmutableArrayAsync(Ct);
		DbResult<HashSet<Post>> set = await query.ToHashSetAsync(Ct);
		DbResult<Dictionary<int, Post>> map = await query.ToDictionaryAsync(static p => p.Id, Ct);
		DbResult<bool> any = await query.AnyAsync(Ct);
		DbResult<int> count = await query.CountAsync(Ct);

		Assert.Same(ProviderError, first.Error);
		Assert.Same(ProviderError, single.Error);
		Assert.Same(ProviderError, list.Error);
		Assert.Same(ProviderError, array.Error);
		Assert.Same(ProviderError, immutable.Error);
		Assert.Same(ProviderError, set.Error);
		Assert.Same(ProviderError, map.Error);
		Assert.Same(ProviderError, any.Error);
		Assert.Same(ProviderError, count.Error);
	}

	[Theory]
	[MemberData(nameof(WhereTheProviderThrows))]
	public static async Task AProviderThatThrowsAtTheCall_GivesTheFailure_OnTheScalarAndTheWrite(bool atCreateCommand)
	{
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(
			new() { Error = ProviderError, ThrowAtCreateCommand = atCreateCommand });

		DbResult<int> scalar = await DbQuery
			.Text("select 1")
			.Scalar<int>()
			.Using(factory)
			.Try()
			.ExecuteScalarAsync(Ct);
		DbResult<int> write = await DbNonQuery
			.Text("update x set y = 1")
			.Using(factory)
			.Try()
			.ExecuteNonQueryAsync(Ct);

		Assert.Same(ProviderError, scalar.Error);
		Assert.Same(ProviderError, write.Error);
	}

	[Fact]
	public static async Task AProviderThatThrowsAtTheCall_GivesTheFailure_OnAnExpressiveCommand()
	{
		using var connection = new StubConnection(new() { Error = ProviderError });
		var command = new ExpressiveDbCommand(connection, CommandType.Text, "update x set y = 1");

		DbResult<int> write = await command.Try().ExecuteNonQueryAsync(Ct);

		Assert.Same(ProviderError, write.Error);
	}

	// ---- the terminal's token is already canceled: a cancellation, never a case ----

	static CancellationToken Canceled()
	{
		using CancellationTokenSource source = new();
		source.Cancel();
		return source.Token;
	}

	[Theory]
	[MemberData(nameof(TerminalTests.Starts), MemberType = typeof(TerminalTests))]
	public static async Task ACanceledToken_ThrowsOnEveryRowsTerminal(Start start)
	{
		using Rig rig = new(start, Scenario.Two);
		TryQuery<Post> query = rig.Query;
		CancellationToken token = Canceled();

		await ThrowsCancellation(async () => await query.FirstAsync(token));
		await ThrowsCancellation(async () => await query.SingleAsync(token));
		await ThrowsCancellation(async () => await query.ToListAsync(token));
		await ThrowsCancellation(async () => await query.ToArrayAsync(token));
		await ThrowsCancellation(async () => await query.ToImmutableArrayAsync(token));
		await ThrowsCancellation(async () => await query.ToHashSetAsync(token));
		await ThrowsCancellation(async () => await query.ToDictionaryAsync(static p => p.Id, token));
		await ThrowsCancellation(async () => await query.AnyAsync(token));
		await ThrowsCancellation(async () => await query.CountAsync(token));
	}

	[Fact]
	public static async Task ACanceledToken_ThrowsOnTheScalarTheWriteAndTheExpressiveCommand()
	{
		using BlogDatabase db = new();
		PostCommands posts = new(db.Factory);
		CancellationToken token = Canceled();

		await ThrowsCancellation(async () => await posts.CommentCount(1).Try().ExecuteScalarAsync(token));
		await ThrowsCancellation(async () => await posts.Delete(1).Try().ExecuteNonQueryAsync(token));
		await ThrowsCancellation(async () => await posts.Delete(1).Try().ExecuteReturnAsync<int>(token));

		using SqliteConnection connection = db.Open();
		var command = new ExpressiveDbCommand(
			connection, CommandType.Text, "update posts set title = title");
		await ThrowsCancellation(async () => await command.Try().ExecuteNonQueryAsync(token));
	}

	[Fact]
	public static async Task ACanceledToken_ThrowsEvenWhenTheProviderWouldThrowSomethingElse()
	{
		TryQuery<Post> query = FaultyQuery(atCreateCommand: true).Try();
		CancellationToken token = Canceled();

		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await query.FirstAsync(token));

		Assert.True(ex.CancellationToken.IsCancellationRequested);
	}

	static async Task ThrowsCancellation(Func<Task> call)
	{
		OperationCanceledException ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(call);

		Assert.True(
			ex.CancellationToken.IsCancellationRequested,
			"The cancellation carries the canceled token.");
	}
}

internal static class ValueTaskExtensions
{
	/// <summary>Drops the result of a task, so calls of different result types go in one list.</summary>
	public static ValueTask AsTaskValue<T>(this ValueTask<T> task)
		=> new(task.AsTask());
}
