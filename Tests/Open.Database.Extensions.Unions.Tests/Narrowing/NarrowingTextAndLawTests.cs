using System.Text.Json;

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// What a DbTry and a DbOption say about themselves in words, that neither can be written as JSON,
// and the laws a user relies on when chaining Then, on each type and on the task of it, in every state.
[ExcludeFromCodeCoverage]
public static class NarrowingTextAndLawTests
{
	static readonly InvalidOperationException Boom = new("password=hunter2");
	static readonly InvalidOperationException FromF = new("f");
	static readonly InvalidOperationException FromG = new("g");

	const string FoundNull = "a found NULL (a value that is null). Add a null arm, or declare the type nullable.";

	// ---- words ----

	[Fact]
	public static void ADbTry_SaysWhichCaseItHolds_AndNeverTheValueOrTheMessage()
	{
		Assert.Equal("DbTry<Post>: a value", new DbTry<Post>(new Post(1, 2, "secret title", true)).ToString());
		Assert.Equal($"DbTry<String>: {FoundNull}", new DbTry<string>((string)null!).ToString());
		Assert.Equal("DbTry<Int32>: a failure (InvalidOperationException)", new DbTry<int>(Boom).ToString());
		Assert.Equal("DbTry<List<Int32>>: a value", new DbTry<List<int>>([]).ToString());
	}

	[Fact]
	public static void ADbOption_SaysWhichCaseItHolds_AndNeverTheValue()
	{
		Assert.Equal("DbOption<Post>: a value", new DbOption<Post>(new Post(1, 2, "secret title", true)).ToString());
		Assert.Equal($"DbOption<String>: {FoundNull}", new DbOption<string>((string)null!).ToString());
		Assert.Equal("DbOption<Int32>: no row", new DbOption<int>(new None()).ToString());
		Assert.Equal("DbOption<List<Int32>>: a value", new DbOption<List<int>>([]).ToString());
	}

	// ---- JSON ----

	[Fact]
	public static void ADbTry_CannotBeWrittenOrReadAsJson_AndTheMessageSaysWhatToDo()
	{
		const string message = "A DbTry cannot be written as JSON. Switch on it, or collapse it (Catch, OrThrow, Match), before returning it.";

		foreach (DbTry<int> state in new[] { new DbTry<int>(1), new DbTry<int>(Boom), default })
		{
			Assert.StartsWith(message, Assert.Throws<NotSupportedException>(() => JsonSerializer.Serialize(state)).Message);
		}

		Assert.StartsWith(message, Assert.Throws<NotSupportedException>(static () => JsonSerializer.Deserialize<DbTry<int>>("1")).Message);
	}

	[Fact]
	public static void ADbOption_CannotBeWrittenOrReadAsJson_AndTheMessageSaysWhatToDo()
	{
		const string message = "A DbOption cannot be written as JSON. Switch on it, or collapse it (OrDefault, Or, OrThrow, Match), before returning it.";

		foreach (DbOption<int> state in new[] { new DbOption<int>(1), new DbOption<int>(new None()), default })
		{
			Assert.StartsWith(message, Assert.Throws<NotSupportedException>(() => JsonSerializer.Serialize(state)).Message);
		}

		Assert.StartsWith(message, Assert.Throws<NotSupportedException>(static () => JsonSerializer.Deserialize<DbOption<int>>("1")).Message);
	}

	// ---- the Then laws, on a DbTry ----

	// Three values (so a function can answer each case), a failure, never assigned.
	static DbTry<int>[] Tries
		=> [new(1), new(4), new(5), new(Boom), default];

	static DbTry<int> TryF(int x)
		=> x == 4
			? new DbTry<int>(FromF)
			: new DbTry<int>(x + 1);

	static DbTry<int> TryG(int x)
		=> x % 2 == 0
			? new DbTry<int>(x * 2)
			: new DbTry<int>(FromG);

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnADbTry_Then_HasBothIdentities_AndIsAssociative(Mode mode)
	{
		foreach (DbTry<int> state in Tries)
		{
			DbTry<int> wrapped = await Rx.Run(mode, state, static r => r.Then(static x => new DbTry<int>(x)), static t => t.Then(static x => new DbTry<int>(x)));
			DbTry<int> mapped = await Rx.Run(mode, state, static r => r.Then(static x => x), static t => t.Then(static x => x));
			DbTry<int> oneByOne = await Rx.Run(mode, state, static r => r.Then(TryF).Then(TryG), static t => t.Then(TryF).Then(TryG));
			DbTry<int> nested = await Rx.Run(mode, state, static r => r.Then(static x => TryF(x).Then(TryG)), static t => t.Then(static x => TryF(x).Then(TryG)));

			Assert.True(wrapped == state, $"result-returning identity, {state}");
			Assert.True(mapped == state, $"plain identity, {state}");
			Assert.True(oneByOne == nested, $"associativity, {state}");
		}

		foreach (int x in new[] { 1, 4, 5 })
		{
			DbTry<int> applied = await Rx.Run(mode, new DbTry<int>(x), static r => r.Then(TryF), static t => t.Then(TryF));

			Assert.True(applied == TryF(x), $"left identity, {x}");
		}
	}

	// ---- the Then laws, on a DbOption ----

	// Three values (so a function can answer each case), no row, never assigned.
	static DbOption<int>[] Options
		=> [new(1), new(4), new(5), new(new None()), default];

	static DbOption<int> OptionF(int x)
		=> x == 1
			? new DbOption<int>(new None())
			: new DbOption<int>(x + 1);

	static DbOption<int> OptionG(int x)
		=> x % 2 == 0
			? new DbOption<int>(x * 2)
			: new DbOption<int>(new None());

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnADbOption_Then_HasBothIdentities_AndIsAssociative(Mode mode)
	{
		foreach (DbOption<int> state in Options)
		{
			DbOption<int> wrapped = await Rx.Run(mode, state, static r => r.Then(static x => new DbOption<int>(x)), static t => t.Then(static x => new DbOption<int>(x)));
			DbOption<int> mapped = await Rx.Run(mode, state, static r => r.Then(static x => x), static t => t.Then(static x => x));
			DbOption<int> oneByOne = await Rx.Run(mode, state, static r => r.Then(OptionF).Then(OptionG), static t => t.Then(OptionF).Then(OptionG));
			DbOption<int> nested = await Rx.Run(mode, state, static r => r.Then(static x => OptionF(x).Then(OptionG)), static t => t.Then(static x => OptionF(x).Then(OptionG)));

			Assert.True(wrapped == state, $"result-returning identity, {state}");
			Assert.True(mapped == state, $"plain identity, {state}");
			Assert.True(oneByOne == nested, $"associativity, {state}");
		}

		foreach (int x in new[] { 1, 4, 5 })
		{
			DbOption<int> applied = await Rx.Run(mode, new DbOption<int>(x), static r => r.Then(OptionF), static t => t.Then(OptionF));

			Assert.True(applied == OptionF(x), $"left identity, {x}");
		}
	}
}
