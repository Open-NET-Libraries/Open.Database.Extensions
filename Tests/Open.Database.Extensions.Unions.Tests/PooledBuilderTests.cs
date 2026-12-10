using System.Reflection;
using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests;

// An operator added without the pooling builder allocates a state machine on every call that waits, and no other test says so.
[ExcludeFromCodeCoverage]
public static class PooledBuilderTests
{
	const BindingFlags Declared
		= BindingFlags.DeclaredOnly | BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;

	// The operators and the two paths of the terminals, so the assertion below is never over nothing.
	const int KnownAsyncMethods = 120;

	[Fact]
	public static void EveryAsyncMethod_UsesThePoolingBuilder()
	{
		MethodInfo[] methods = typeof(DbResult<>).Assembly
			.GetTypes()
			.SelectMany(type => type.GetMethods(Declared))
			.Where(method => method.IsDefined(typeof(AsyncStateMachineAttribute), false))
			.ToArray();

		Assert.True(
			methods.Length >= KnownAsyncMethods,
			$"Found {methods.Length} async methods, expected at least {KnownAsyncMethods}. Fix the search, or lower the count if methods were removed.");

		string[] unpooled = methods
			.Where(method => method.GetCustomAttribute<AsyncMethodBuilderAttribute>()?.BuilderType
				!= typeof(PoolingAsyncValueTaskMethodBuilder<>))
			.Select(method => $"{method.DeclaringType!.Name}.{method.Name}")
			.ToArray();

		Assert.True(
			unpooled.Length == 0,
			$"Add [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))] to: {string.Join(", ", unpooled)}");
	}
}
