namespace Open.Database.Extensions.Tests;

#nullable enable

// The calls of a definition have only async terminals; the fake providers of these tests complete synchronously.
[ExcludeFromCodeCoverage]
internal static class ParamTypeRuleRun
{
	public static int Run(this BoundCall<NonQueryKind> call)
		=> call.ExecuteNonQueryAsync().AsTask().GetAwaiter().GetResult();

	public static int Run(this BoundCall<ScalarKind<int>> call)
		=> call.ExecuteScalarAsync().AsTask().GetAwaiter().GetResult();
}
