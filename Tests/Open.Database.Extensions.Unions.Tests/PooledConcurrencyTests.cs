namespace Open.Database.Extensions.Unions.Tests;

// Many chains at once, each with a number of its own: a state machine that is shared by two calls would give one the number of the other.
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class PooledConcurrencyTests
{
	const int Workers = 64;
	const int ChainsEach = 2_000;

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static readonly CancellationToken Canceled = new(canceled: true);

	// A step that suspends, then gives its input back.
	static async ValueTask<int> Later(int value)
	{
		await Task.Yield();
		return value;
	}

	[Fact(Timeout = 120_000)]
	public static async Task EveryChainGetsItsOwnResult()
		=> await Task.WhenAll(Enumerable
			.Range(0, Workers)
			.Select(static worker => Task.Run(() => Work(worker), Ct)));

	static async Task Work(int worker)
	{
		for (int i = 0; i < ChainsEach; i++)
		{
			int id = (worker * ChainsEach) + i + 1;
			Task chain = (id % 4) switch
			{
				0 => SyncSteps(id),
				1 => SuspendingSteps(id),
				2 => OptionChain(id),
				_ => ItemChain(id),
			};
			await chain.ConfigureAwait(false);
		}
	}

	// The source of a chain: it completes after the chain is built, as a value, as a failure (every 7th) or canceled (every 11th).
	static ValueTask<TShape> Source<TShape>(
		int id,
		Func<int, TShape> value)
	{
		var source = new TaskCompletionSource<TShape>(TaskCreationOptions.RunContinuationsAsynchronously);
		ThreadPool.QueueUserWorkItem(_ =>
		{
			if (id % 11 == 0)
			{
				source.SetException(new OperationCanceledException($"{id}", Canceled));
			}
			else if (id % 7 == 0)
			{
				source.SetException(new InvalidOperationException($"{id}"));
			}
			else
			{
				source.SetResult(value(id));
			}
		});

		return new(source.Task);
	}

	// A chain that was canceled or that failed carries its own number too.
	static async Task Expect<T>(int id, Func<ValueTask<T>> chain, Action<T> check)
	{
		T result;
		try
		{
			result = await chain().ConfigureAwait(false);
		}
		catch (OperationCanceledException ex) when (id % 11 == 0)
		{
			Assert.Equal($"{id}", ex.Message);
			return;
		}

		Assert.True(id % 11 != 0, $"Chain {id} should have been canceled.");
		check(result);
	}

	static void Check<T>(int id, DbResult<T> result, T expected)
	{
		if (id % 7 == 0)
		{
			Assert.Equal($"{id}", result.Error?.Message);
		}
		else
		{
			Assert.True(result.IsSuccess, $"Chain {id}: {result}");
			Assert.Equal(expected, result.OrThrow());
		}
	}

	// Four operators on the task of a DbResult, each with a function that completes at once.
	static Task SyncSteps(int id)
		=> Expect(
			id,
			() => Source<DbResult<int>>(id, static v => new(v))
				.Then(static x => x * 2L)
				.OnlyIf(static x => x > 0)
				.OnSuccess(static _ => { })
				.Then(static x => $"{x + 1}"),
			result => Check(id, result, $"{(id * 2L) + 1}"));

	// Four operators on the task of a DbTry, each with a function that suspends.
	static Task SuspendingSteps(int id)
		=> Expect(
			id,
			() => Source<DbTry<int>>(id, static v => new(v))
				.Then(static x => Later(x + 1))
				.OnSuccess(static async _ => await Task.Yield())
				.Then(static async x => new DbTry<long>(await Later(x).ConfigureAwait(false) * 3L))
				.Then(static x => x - 1),
			result => Check(id, result, ((id + 1) * 3L) - 1));

	// The operators of a DbOption, which await their input directly, and a collapse at the end.
	static Task OptionChain(int id)
		=> Expect(
			id,
			async () =>
			{
				try
				{
					return await Source<DbResult<int>>(id, static v => new(v))
						.Catch(static ex => -int.Parse(ex.Message, System.Globalization.CultureInfo.InvariantCulture))
						.OnlyIf(static x => x % 5 != 0)
						.Then(static x => Later(x))
						.OnSuccess(static async _ => await Task.Yield())
						.Or(0)
						.ConfigureAwait(false);
				}
				catch (InvalidOperationException ex)
				{
					throw new InvalidOperationException($"Chain {id}.", ex);
				}
			},
			result => Assert.Equal(
				id % 7 == 0
					? (id % 5 == 0 ? 0 : -id)
					: (id % 5 == 0 ? 0 : id),
				result));

	// The operators on each item, then an operator on a plain result with a function that suspends.
	static Task ItemChain(int id)
		=> Expect(
			id,
			async () =>
			{
				DbResult<int[]> items = await Source<DbResult<int[]>>(id, static v => new([v, v + 1, v + 2]))
					.SelectAsync(static x => Later(x))
					.WhereAsync(static async x => (await Later(x).ConfigureAwait(false)) % 2 == 0)
					.Select(static x => x * 10)
					.ConfigureAwait(false);

				return await items
					.OnSuccess(static async _ => await Task.Yield())
					.ConfigureAwait(false);
			},
			result =>
			{
				if (id % 7 == 0)
				{
					Assert.Equal($"{id}", result.Error?.Message);
				}
				else
				{
					int[] expected = [.. new[] { id, id + 1, id + 2 }.Where(static x => x % 2 == 0).Select(static x => x * 10)];
					Assert.Equal(expected, result.OrThrow());
				}
			});

	// The reads of the synthetic provider suspend, so the terminal's pooled task is the input of the chain.
	[Fact(Timeout = 120_000)]
	public static async Task EveryChainOverASuspendedReadGetsItsOwnRows()
		=> await Task.WhenAll(Enumerable
			.Range(0, Workers)
			.Select(static worker => Task.Run(async () =>
			{
				MappedQuery<SynPost> query = Synthetic.Rows(5, suspends: true, refillMicroseconds: 5);
				for (int i = 0; i < 50; i++)
				{
					int id = (worker * 100) + i;
					DbResult<(int, int)> result = await query
						.Try()
						.ToListAsync(Ct)
						.Then(rows => (id, rows.Count))
						.OnSuccess(static async _ => await Task.Yield())
						.Then(static x => ValueTask.FromResult(x))
						.ConfigureAwait(false);

					Assert.Equal((id, 5), result.OrThrow());
				}
			}, Ct)));
}
