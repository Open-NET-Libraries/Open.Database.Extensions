using System.Reflection;
using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests;

// An async ValueTask method added without the pooling builder allocates a state machine on every call that waits, and no other test says so.
[ExcludeFromCodeCoverage]
public static class PooledBuilderTests
{
	const BindingFlags Declared
		= BindingFlags.DeclaredOnly | BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;

	// The operators and the two paths of the terminals, so the assertion below is never over nothing.
	const int KnownAsyncMethods = 120;

	[Fact]
	public static void EveryAsyncValueTaskMethod_UsesThePoolingBuilder()
	{
		// Every type, nested and compiler-generated ones included, so local functions and lambdas count too.
		MethodInfo[] methods = typeof(DbResult<>).Assembly
			.GetTypes()
			.SelectMany(type => type.GetMethods(Declared))
			.Where(method => method.IsDefined(typeof(AsyncStateMachineAttribute), false)
				&& PoolingBuilderFor(method.ReturnType) is not null)
			.ToArray();

		Assert.True(
			methods.Length >= KnownAsyncMethods,
			$"Found {methods.Length} async ValueTask methods, expected at least {KnownAsyncMethods}. Fix the search, or lower the count if methods were removed.");

		string[] unpooled = methods
			.Where(method => method.GetCustomAttribute<AsyncMethodBuilderAttribute>()?.BuilderType
				!= PoolingBuilderFor(method.ReturnType))
			.Select(method => $"[AsyncMethodBuilder(typeof({PoolingBuilderNameFor(method.ReturnType)}))] on {method.DeclaringType!.Name}.{method.Name}")
			.ToArray();

		Assert.True(
			unpooled.Length == 0,
			$"Add the attribute: {string.Join("; ", unpooled)}");
	}

	// The builder an async method of this return type takes; null for a return type that is not a ValueTask.
	static Type? PoolingBuilderFor(Type returnType)
	{
		if (returnType == typeof(ValueTask))
			return typeof(PoolingAsyncValueTaskMethodBuilder);

		return returnType.IsGenericType && returnType.GetGenericTypeDefinition() == typeof(ValueTask<>)
			? typeof(PoolingAsyncValueTaskMethodBuilder<>)
			: null;
	}

	static string PoolingBuilderNameFor(Type returnType)
		=> returnType.IsGenericType
			? $"{nameof(PoolingAsyncValueTaskMethodBuilder)}<>"
			: nameof(PoolingAsyncValueTaskMethodBuilder);
}
