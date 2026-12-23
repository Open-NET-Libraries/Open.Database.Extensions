using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

/// <summary>
/// What adding parameters to a command costs when its SQL text is put together at run time, compared with the same text as a literal measured in the same run.
/// The run-time string is made before the measured calls, so it is not counted. Nothing is executed.
/// </summary>
[Collection("Heap measurements")]
[ExcludeFromCodeCoverage]
public static class RunTimeTextAllocationTests
{
	static readonly object Value = 5;

	static long BytesPerCall(string sql, int parameters)
	{
		DbConnection connection = new DerivedParameterNameTests.OpenDbConnection(new DerivedParameterNameTests.RecordingDbCommand());
		return DerivedNameCostTests.BytesPerCall(() =>
		{
			var command = new ExpressiveDbCommand(connection, CommandType.Text, sql);
			for (int i = 0; i < parameters; i++) command.AddParam("@a", Value);
			GC.KeepAlive(command);
		});
	}

	[Theory]
	[InlineData("SELECT @a", 1)]
	[InlineData("SELECT @a, @b", 2)]
	[InlineData("SELECT @a, @b, @c", 3)]
	[InlineData("SELECT @a, @b, @c, @d", 4)]
	public static void RunTimeTextCostsNoMoreThanALiteral(string sql, int parameters)
	{
		// An attribute's string is not interned, so the baseline is interned here, as a literal in code is.
		string literal = string.Intern(sql);
		Assert.NotNull(TextNameCache.Get(literal));
		string built = new(literal.AsSpan());
		Assert.Null(TextNameCache.Get(built));

		long expected = BytesPerCall(literal, parameters);
		long actual = BytesPerCall(built, parameters);
		Assert.True(actual <= expected, $"{parameters} parameter(s): run-time text {actual} B per call, literal {expected} B.");
	}

	// Past four markers the list grows as any list does: the count stops there, so that local variables in a batch never make the list larger than the default.
	[Theory]
	[InlineData("SELECT 1", 0)]
	[InlineData("SELECT @a", 1)]
	[InlineData("SELECT @a, @a", 2)]
	[InlineData("DECLARE @a int, @b int, @c int, @d int, @e int, @f int", 4)]
	public static void RunTimeTextSizesTheListByItsMarkersUpToFour(string sql, int capacity)
	{
		var command = new ExpressiveDbCommand(
			new DerivedParameterNameTests.OpenDbConnection(new DerivedParameterNameTests.RecordingDbCommand()),
			CommandType.Text, new string(sql.AsSpan()));

		Assert.Equal(capacity, command.Params.Capacity);
	}
}
