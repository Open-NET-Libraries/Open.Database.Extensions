namespace Open.Database.Extensions.Tests;

#nullable enable

// The name of a parameter may be null only when it is the return value; the
// typed-value overload follows the same rule as AddParameterType.
[ExcludeFromCodeCoverage]
public static class AddParameterReturnTests
{
	static IDbCommand NewCommand(out IDbDataParameter parameter)
	{
		var command = Substitute.For<IDbCommand>();
		parameter = Substitute.For<IDbDataParameter>();
		command.CreateParameter().Returns(parameter);
		command.Parameters.Returns(Substitute.For<IDataParameterCollection>());
		return command;
	}

	[Fact]
	public static void AddParameterType_NullName_IsAllowedForReturnValue()
	{
		IDbCommand command = NewCommand(out _);

		IDbDataParameter added = command.AddParameterType(
			null,
			DbType.Int32,
			ParameterDirection.ReturnValue);

		Assert.NotNull(added);
	}

	[Fact]
	public static void AddParameter_NullName_IsAllowedForReturnValue()
	{
		IDbCommand command = NewCommand(out IDbDataParameter parameter);

		IDbDataParameter added = command.AddParameter(
			null!,
			0,
			DbType.Int32,
			ParameterDirection.ReturnValue);

		Assert.Same(parameter, added);
		Assert.Equal(ParameterDirection.ReturnValue, added.Direction);
	}

	[Fact]
	public static void AddParameter_NullName_IsRefusedForInput()
	{
		IDbCommand command = NewCommand(out _);

		var ex = Assert.Throws<ArgumentNullException>(
			() => command.AddParameter(null!, 0, DbType.Int32));

		Assert.Equal("name", ex.ParamName);
	}
}
