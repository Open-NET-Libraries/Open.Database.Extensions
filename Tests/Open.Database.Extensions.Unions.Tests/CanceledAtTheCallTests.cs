using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Unions.Tests;

/// <summary>
/// Every terminal of the package, each called with a token that is already canceled.
/// The terminal throws at the call (before it returns a task, so before anything is awaited) and opens no connection.
/// </summary>
[ExcludeFromCodeCoverage]
public sealed class CanceledCalls : IDisposable
{
	public sealed record Item(int Id);

	public sealed record Outputs(int Total, int Pages);

	readonly DbConnection _ofTheCommand;
	int _created;

	/// <param name="create">Makes a connection. Not opened by this class.</param>
	/// <param name="token">The token every terminal is given.</param>
	public CanceledCalls(Func<DbConnection> create, CancellationToken token)
	{
		IDbConnectionFactory<DbConnection> factory = DbConnectionFactory.Create(
			() =>
			{
				Interlocked.Increment(ref _created);
				return create();
			});
		_ofTheCommand = create();

		TryQuery<Item> query = DbQuery
			.Text("select 1 as Id")
			.Map<Item>()
			.Using(factory)
			.Try();

		Calls =
		[
			new("FirstAsync", () => query.FirstAsync(token).AsTaskValue()),
			new("SingleAsync", () => query.SingleAsync(token).AsTaskValue()),
			new("ToListAsync", () => query.ToListAsync(token).AsTaskValue()),
			new("ToArrayAsync", () => query.ToArrayAsync(token).AsTaskValue()),
			new("ToImmutableArrayAsync", () => query.ToImmutableArrayAsync(token).AsTaskValue()),
			new("ToHashSetAsync()", () => query.ToHashSetAsync(token).AsTaskValue()),
			new("ToHashSetAsync(comparer)", () => query.ToHashSetAsync(null, token).AsTaskValue()),
			new("ToDictionaryAsync(key)", () => query.ToDictionaryAsync(static i => i.Id, token).AsTaskValue()),
			new("ToDictionaryAsync(key, comparer)", () => query.ToDictionaryAsync(static i => i.Id, (IEqualityComparer<int>?)null, token).AsTaskValue()),
			new("ToDictionaryAsync(key, value)", () => query.ToDictionaryAsync(static i => i.Id, static i => i.Id, token).AsTaskValue()),
			new("ToDictionaryAsync(key, value, comparer)", () => query.ToDictionaryAsync(static i => i.Id, static i => i.Id, null, token).AsTaskValue()),
			new("AnyAsync", () => query.AnyAsync(token).AsTaskValue()),
			new("CountAsync", () => query.CountAsync(token).AsTaskValue()),
			new(
				"ExecuteScalarAsync",
				() => DbQuery.Text("select 1").Scalar<int>().Using(factory).Try().ExecuteScalarAsync(token).AsTaskValue()),
			new(
				"ExecuteNonQueryAsync",
				() => DbNonQuery.Text("update x set y = 1").Using(factory).Try().ExecuteNonQueryAsync(token).AsTaskValue()),
			new(
				"ExecuteReturnAsync<int>",
				() => DbNonQuery.Procedure("dbo.P").Using(factory).Try().ExecuteReturnAsync<int>(token).AsTaskValue()),
			new(
				"ExecuteOutputAsync",
				() => DbNonQuery.Procedure("dbo.P").Output<Outputs>().Using(factory).Try().ExecuteOutputAsync(token).AsTaskValue()),
			new(
				"TryCommand.ExecuteNonQueryAsync",
				() => new ExpressiveDbCommand(_ofTheCommand, CommandType.Text, "update x set y = 1").Try().ExecuteNonQueryAsync(token).AsTaskValue()),
		];
	}

	public IReadOnlyList<KeyValuePair<string, Func<ValueTask>>> Calls { get; }

	/// <summary>The number of connections the factory made since the calls were built.</summary>
	public int Created => Volatile.Read(ref _created);

	public void Dispose() => _ofTheCommand.Dispose();

	/// <summary>
	/// Asserts that every terminal throws an <see cref="OperationCanceledException"/> that carries <paramref name="token"/> from the call expression itself, and that no connection is made.
	/// </summary>
	public void AssertEveryTerminalThrowsAtTheCall(CancellationToken token)
	{
		Assert.NotEmpty(Calls);

		foreach (KeyValuePair<string, Func<ValueTask>> call in Calls)
		{
			// A synchronous Assert.Throws: a terminal that returned a faulted task would not throw here.
#pragma warning disable CA2012 // The call is expected to throw before it returns a ValueTask.
			Exception? thrown = Record.Exception(() => { _ = call.Value(); });
#pragma warning restore CA2012

			Assert.True(thrown is not null, $"{call.Key} returned a task; it must throw at the call.");
			OperationCanceledException ex = Assert.IsType<OperationCanceledException>(thrown);
			Assert.Equal(token, ex.CancellationToken);
		}

		Assert.Equal(0, Created);
	}
}

// The terminal's own token already canceled throws at the call, whatever the call would have done (owner rule: the terminal's own token always throws).
[ExcludeFromCodeCoverage]
public static class CanceledAtTheCallTests
{
	static CancellationToken Canceled()
	{
		using CancellationTokenSource source = new();
		source.Cancel();
		return source.Token;
	}

	[Fact]
	public static void ACanceledToken_ThrowsAtTheCall_OnEveryTerminal_AndOpensNoConnection()
	{
		CancellationToken token = Canceled();
		using CanceledCalls calls = new(
			static () => new StubConnection(new StubOptions()),
			token);

		calls.AssertEveryTerminalThrowsAtTheCall(token);
	}

	[Fact]
	public static void ACanceledToken_ThrowsAtTheCall_EvenWhenTheProviderWouldThrowSomethingElse()
	{
		CancellationToken token = Canceled();
		using CanceledCalls calls = new(
			static () => new StubConnection(
				new StubOptions { Error = new InvalidOperationException("The provider refused the call.") }),
			token);

		calls.AssertEveryTerminalThrowsAtTheCall(token);
	}
}
