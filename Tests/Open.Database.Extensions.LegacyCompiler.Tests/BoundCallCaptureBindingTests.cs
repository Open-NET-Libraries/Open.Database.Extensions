using System;
using System.Data;
using System.Data.Common;
using Xunit;

namespace Open.Database.Extensions.LegacyCompiler.Tests
{
	// The captures on a bound write and a bound scalar are extension methods of
	// those kinds, and the type of the value comes only from a typed out
	// declaration. They compile and build their calls at every language version
	// of this project (C# 7.3, 9, 12 and 13), with the name taken from the
	// variable or passed last. Nothing here runs a query.
	public static class BoundCallCaptureBindingTests
	{
		sealed class NoConnection : DbConnection
		{
			public override string ConnectionString { get; set; }
			public override string Database => "";
			public override string DataSource => "";
			public override string ServerVersion => "";
			public override ConnectionState State => ConnectionState.Closed;
			public override void ChangeDatabase(string databaseName) => throw new NotSupportedException();
			public override void Close() { }
			public override void Open() => throw new NotSupportedException();
			protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
			protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
		}

		[Fact]
		public static void ATypedOutDeclaration_OnAWriteAndOnAScalar_Compiles()
		{
			var connection = new NoConnection();
			DbNonQuery write = DbNonQuery.Procedure("dbo.P");
			ScalarDbQuery<int> scalar = DbQuery.Procedure("dbo.P").Scalar<int>();
			// An existing local is the case under test, so it is not inlined.
#pragma warning disable IDE0018
			DbCapture<int> existing;
#pragma warning restore IDE0018

			BoundCall<NonQueryKind> a = write.Using(connection)
				.CaptureOutput(out DbCapture<int> total)
				.CaptureOutput(out existing)
				.CaptureReturn(out DbCapture<int> code);
			BoundCall<ScalarKind<int>> b = scalar.Using(connection)
				.CaptureOutput(out DbCapture<int> scalarTotal)
				.CaptureReturn(out DbCapture<int> scalarCode);

			Typed<DbCapture<int>>(total);
			Typed<DbCapture<int>>(existing);
			Typed<DbCapture<int>>(code);
			Typed<DbCapture<int>>(scalarTotal);
			Typed<DbCapture<int>>(scalarCode);
			Assert.NotEqual(write.Using(connection), a);
			Assert.NotEqual(scalar.Using(connection), b);
		}

		[Fact]
		public static void TheDecimalForms_OnAWriteAndOnAScalar_TakeOutVar()
		{
			var connection = new NoConnection();
			DbNonQuery write = DbNonQuery.Procedure("dbo.P");
			ScalarDbQuery<int> scalar = DbQuery.Procedure("dbo.P").Scalar<int>();

			BoundCall<NonQueryKind> a = write.Using(connection)
				.CaptureOutput(out var amount, 18, 2)
				.CaptureOutputDecimal(out var fee, 18, 2);
			BoundCall<ScalarKind<int>> b = scalar.Using(connection)
				.CaptureOutput(out var scalarAmount, 18, 2)
				.CaptureOutputDecimal(out var scalarFee, 18, 2);

			Typed<DbCapture<decimal>>(amount);
			Typed<DbCapture<decimal?>>(fee);
			Typed<DbCapture<decimal>>(scalarAmount);
			Typed<DbCapture<decimal?>>(scalarFee);
			Assert.NotEqual(write.Using(connection), a);
			Assert.NotEqual(scalar.Using(connection), b);
		}

		[Fact]
		public static void TheNamePassedLast_IsAccepted_OnEveryVersion()
		{
			var connection = new NoConnection();
			DbNonQuery write = DbNonQuery.Procedure("dbo.P");

			BoundCall<NonQueryKind> a = write.Using(connection)
				.CaptureOutput(out DbCapture<int> whatever, "total")
				.CaptureOutput(out DbCapture<decimal> amount, 18, 2, "amount");

			Typed<DbCapture<int>>(whatever);
			Typed<DbCapture<decimal>>(amount);
			Assert.NotEqual(write.Using(connection), a);
		}

		[Fact]
		public static void ADeclaredCaptureOnAWriteWithTheTypeArgument_Compiles()
		{
			var connection = new NoConnection();
			DbNonQuery write = DbNonQuery.Procedure("dbo.P");

			BoundCall<NonQueryKind> a = write.Using(connection)
				.CaptureOutput<int>(out var total, "total")
				.CaptureReturn<int>(out var code);

			Typed<DbCapture<int>>(total);
			Typed<DbCapture<int>>(code);
			Assert.NotEqual(write.Using(connection), a);
		}

		// Compiles only when the value is a T: pins the type that a capture's
		// out declaration gets.
		static void Typed<T>(T value) => _ = value;
	}
}
