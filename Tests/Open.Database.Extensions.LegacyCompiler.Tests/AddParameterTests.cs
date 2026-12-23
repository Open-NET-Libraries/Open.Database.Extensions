using System;
using System.Data;
using System.Linq.Expressions;
using Xunit;

namespace Open.Database.Extensions.LegacyCompiler.Tests
{
	// Which AddParameter overload an older compiler binds, read from the expression tree: no command is needed.
	public static class AddParameterTests
	{
		static Type ValueType(Expression<Func<IDbCommand, IDbDataParameter>> call)
			=> ((MethodCallExpression)call.Body).Method.GetParameters()[2].ParameterType;

		[Fact]
		public static void AChar_BindsTheCharOverload()
		{
			const char c = 'c';

			Assert.Equal(typeof(char), ValueType(cmd => cmd.AddParameter("@a", c)));
			Assert.Equal(typeof(char), ValueType(cmd => cmd.AddParameter("@a", 'c')));
		}

		[Fact]
		public static void OtherArguments_KeepTheirOverload()
		{
			const int i = 5;
			const short s = 6;
			const byte b = 7;
			const string text = "a";
			char? nullable = 'c';

			Assert.Equal(typeof(int), ValueType(cmd => cmd.AddParameter("@a", i)));
			Assert.Equal(typeof(int), ValueType(cmd => cmd.AddParameter("@a", 0)));
			Assert.Equal(typeof(short), ValueType(cmd => cmd.AddParameter("@a", s)));
			Assert.Equal(typeof(byte), ValueType(cmd => cmd.AddParameter("@a", b)));
			Assert.Equal(typeof(float), ValueType(cmd => cmd.AddParameter("@a", 1.5f)));
			Assert.Equal(typeof(double), ValueType(cmd => cmd.AddParameter("@a", 1.5d)));
			Assert.Equal(typeof(long), ValueType(cmd => cmd.AddParameter("@a", 5u)));
			Assert.Equal(typeof(ulong), ValueType(cmd => cmd.AddParameter("@a", 5ul)));
			Assert.Equal(typeof(string), ValueType(cmd => cmd.AddParameter("@a", text)));
			Assert.Equal(typeof(object), ValueType(cmd => cmd.AddParameter("@a", nullable)));
		}
	}
}
