using System.Reflection;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The four shapes that would otherwise bind silently to a value overload (sending the enum as the value) are compile errors; reflection can still reach them.
[ExcludeFromCodeCoverage]
public static class ChainTrapOverloadTests
{
	static MethodInfo Find(string name, params Type[] parameters)
		=> typeof(ExpressiveCommand).GetMethod(name, parameters)
		?? throw new InvalidOperationException($"{name} with {parameters.Length} parameters was not found.");

	// The theory takes an index: a Type[] is not serializable, so a case holding one cannot be enumerated individually.
	static readonly (string Name, Type[] Parameters, object?[] Arguments)[] Shapes =
	[
		("AddParam", [typeof(string), typeof(ParameterDirection)], ["o", ParameterDirection.Output]),
		("AddParamIf", [typeof(bool), typeof(string), typeof(ParameterDirection)], [true, "o", ParameterDirection.Output]),
		("AddParam", [typeof(string), typeof(DbType)], ["x", DbType.Int32]),
		("AddParamIf", [typeof(bool), typeof(string), typeof(DbType)], [true, "x", DbType.Int32]),
	];

	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	[InlineData(2)]
	[InlineData(3)]
	public static void TheShape_IsAnObsoleteError_AndThrowsWhenInvoked(int shape)
	{
		(string name, Type[] parameters, object?[] arguments) = Shapes[shape];
		MethodInfo method = Find(name, parameters);

		ObsoleteAttribute obsolete = Assert.IsType<ObsoleteAttribute>(Assert.Single(method.GetCustomAttributes(typeof(ObsoleteAttribute), false)));
		Assert.True(obsolete.IsError);
		Assert.NotEmpty(obsolete.Message!);

		var command = new ExpressiveCommand(Substitute.For<IDbConnection>(), CommandType.Text, "select 1");
		var thrown = Assert.Throws<TargetInvocationException>(() => method.Invoke(command, arguments));
		Assert.IsType<NotSupportedException>(thrown.InnerException);
		Assert.Equal(obsolete.Message, thrown.InnerException!.Message);
	}
}
