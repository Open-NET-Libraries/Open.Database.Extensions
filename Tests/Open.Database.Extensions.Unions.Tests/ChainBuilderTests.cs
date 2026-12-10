using System.Reflection;
using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests;

// A chain operator must not take the pooling builder. A pooled source runs the next operator inline with no stack guard,
// so completing a long chain overflows the stack; the default builder, backed by a Task, guards it.
// Only the terminals of TryRun pool: one of them starts a chain, so they do not stack.
[ExcludeFromCodeCoverage]
public static class ChainBuilderTests
{
	const BindingFlags Declared
		= BindingFlags.DeclaredOnly | BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;

	// The type of the terminals, by name: the tests do not see the internals of Unions.
	const string Terminals = "TryRun";

	// Fewer than the chain operators there are, so the assertion below is never over nothing.
	const int MinimumAsyncMethods = 100;

	[Fact]
	public static void ChainOperators_UseNoMethodBuilderOfTheirOwn()
	{
		// Every type, nested and compiler-generated ones included, so local functions and lambdas count too.
		MethodInfo[] methods = typeof(DbResult<>).Assembly
			.GetTypes()
			.Where(type => type.Name != Terminals)
			.SelectMany(type => type.GetMethods(Declared))
			.Where(method => method.IsDefined(typeof(AsyncStateMachineAttribute), false))
			.ToArray();

		Assert.True(
			methods.Length >= MinimumAsyncMethods,
			$"Found {methods.Length} async methods, expected at least {MinimumAsyncMethods}. Fix the search, or lower the count if methods were removed.");

		string[] pooled = methods
			.Where(method => method.IsDefined(typeof(AsyncMethodBuilderAttribute), false))
			.Select(method => $"{method.DeclaringType!.Name}.{method.Name}")
			.ToArray();

		Assert.True(
			pooled.Length == 0,
			$"Remove [AsyncMethodBuilder] from: {string.Join(", ", pooled)}. A long chain overflows the stack with the pooling builder.");
	}
}
