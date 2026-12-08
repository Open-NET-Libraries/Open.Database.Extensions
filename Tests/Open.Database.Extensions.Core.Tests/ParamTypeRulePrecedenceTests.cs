extern alias mssql;

using mssql::Open.Database.Extensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Fact by fact: the type, the size, and precision with scale each come from the first of the call and the definition that states it
// (the CLR value when nobody does). A procedure's declaration is not part of these.
[ExcludeFromCodeCoverage]
public static class ParamTypeRulePrecedenceTests
{
	const string Sql = "update t set a = @v";

	static readonly DbNonQuery Plain = DbNonQuery.Text(Sql);

	static ParamTypeRuleParameter Send<TValue>(
		DbNonQuery definition,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
	{
		using var c = new ParamTypeRuleConnection();
		definition.Using(c).AddParam("v", value, type, size, precision, scale).Run();
		return c.Recorded("v");
	}

	static ParamTypeRuleParameter Send<TValue>(DbNonQuery definition, TValue value)
	{
		using var c = new ParamTypeRuleConnection();
		definition.Using(c).AddParam("v", value).Run();
		return c.Recorded("v");
	}

	static void Facts(ParamTypeRuleParameter p, DbType? type, int? size, byte? precision = null, byte? scale = null)
	{
		Assert.Equal(type, p.GivenType);
		Assert.Equal(size, p.GivenSize);
		Assert.Equal(precision, p.GivenPrecision);
		Assert.Equal(scale, p.GivenScale);
	}

	// ---- nobody states anything ----

	[Fact]
	public static void NothingStated_TheValueDecides_AndNothingIsWritten()
	{
		Facts(Send(Plain, "abc"), null, null);
		Facts(Send(Plain, 1.5m), null, null);
		Facts(Send(Plain, new byte[] { 1 }), null, null);
		// A NULL carries no type, so it takes the argument's, and no size.
		Facts(Send(Plain, (string?)null), DbType.String, null);
		Facts(Send(Plain, (int?)null), DbType.Int32, null);
		Facts(Send(Plain, (object?)null), null, null);
	}

	[Fact]
	public static void AStatedType_WinsOverTheValues_AlsoForANull()
	{
		Facts(Send(Plain, (string?)null, DbType.AnsiString, 8), DbType.AnsiString, 8);
		Facts(Send(Plain, 5, DbType.Int64), DbType.Int64, null);
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, 8), (string?)null), DbType.AnsiString, 8);
		Facts(Send(Plain.ParamType("v", DbType.Int16), 5), DbType.Int16, null);
	}

	// ---- the type ----

	[Fact]
	public static void TheCallsType_WinsOverTheDefinitions()
		=> Facts(Send(Plain.ParamType("v", DbType.Int16), 5, DbType.Int64), DbType.Int64, null);

	[Fact]
	public static void TheCall_DoesNotEraseTheDefinitionForTheNextCall()
	{
		DbNonQuery definition = Plain.ParamType("v", DbType.AnsiString, 32);
		Facts(Send(definition, "abc", DbType.String, 50), DbType.String, 50);
		Facts(Send(definition, "abc"), DbType.AnsiString, 32);
	}

	[Theory]
	[InlineData("v")]
	[InlineData("V")]
	[InlineData("@v")]
	[InlineData("@V")]
	public static void ADeclaredName_MatchesWithoutTheAtAndWithoutCase(string declared)
		=> Facts(Send(Plain.ParamType(declared, DbType.AnsiString, 32), "abc"), DbType.AnsiString, 32);

	// ---- the size, across the two sources ----

	[Theory]
	[InlineData(DbType.AnsiString, DbType.AnsiString)]
	[InlineData(DbType.AnsiString, DbType.String)]
	[InlineData(DbType.String, DbType.AnsiStringFixedLength)]
	[InlineData(DbType.StringFixedLength, DbType.AnsiString)]
	public static void ACallWithoutASize_TakesTheDefinitionsOfTheSameTextFamily_AndItIsAStatedSize(DbType declared, DbType called)
	{
		DbNonQuery definition = Plain.ParamType("v", declared, 4);
		Facts(Send(definition, "abcd", called), called, 4);

		// Checked when the query is built, not on the AddParam line, since the size is the definition's.
		using var c = new ParamTypeRuleConnection();
		var call = definition.Using(c).AddParam("v", "abcde", called);
		ParamException ex = Assert.Throws<ParamException>(() => call.Run());
		// On a text command the name is the marker as the text declares it, with its @.
		Assert.Equal(ParamTypeMessages.LongerThanDeclaredSize("@v", Sql, 5, 4, false), ex.Message);
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static void ACallWithoutASize_TakesTheDefinitionsOfTheSameBinaryType()
		=> Facts(Send(Plain.ParamType("v", DbType.Binary, 4), new byte[] { 1 }, DbType.Binary), DbType.Binary, 4);

	[Fact]
	public static void ACallOfTheSameTypeOutsideTheFamilies_TakesTheDefinitionsSize()
		=> Facts(Send(Plain.ParamType("v", DbType.Xml, -1), "<a/>", DbType.Xml), DbType.Xml, -1);

	[Fact]
	public static void ACallOfAnotherFamily_TakesNothingFromTheDefinition()
	{
		var bytes = new byte[60];
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, 32), bytes, DbType.Binary), DbType.Binary, null);
		Facts(Send(Plain.ParamType("v", DbType.Binary, 4), "abcdefgh", DbType.String), DbType.String, null);
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, 4), 5, DbType.Int32), DbType.Int32, null);
	}

	[Theory]
	[InlineData(50)]
	[InlineData(8)]
	[InlineData(-1)]
	public static void ACallsSize_IsKeptWhateverTheDefinitionSays(int size)
		=> Facts(Send(Plain.ParamType("v", DbType.AnsiString, 32), "abcdefgh", DbType.AnsiString, size), DbType.AnsiString, size);

	[Fact]
	public static void ACallsLargerSize_LetsThroughWhatTheDefinitionsWouldRefuse()
		=> Facts(Send(Plain.ParamType("v", DbType.AnsiString, 4), "abcdefgh", DbType.AnsiString, 50), DbType.AnsiString, 50);

	[Fact]
	public static void MaxOnTheDefinition_ServesACallThatLeavesTheSizeOut_AndNeverThrows()
	{
		string longText = new('x', 10_000);
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, -1), longText, DbType.String), DbType.String, -1);
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, -1), longText), DbType.AnsiString, -1);
		Facts(Send(Plain, longText, DbType.String, -1), DbType.String, -1);
	}

	[Fact]
	public static void SizeZero_IsNotStated()
	{
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, 0), "abc"), DbType.AnsiString, null);
		Facts(Send(Plain, "abc", DbType.AnsiString, 0), DbType.AnsiString, null);
		Facts(Send(Plain.ParamType("v", DbType.AnsiString, 32), "abc", DbType.AnsiString, 0), DbType.AnsiString, 32);
	}

	// ---- precision and scale are one fact ----

	[Fact]
	public static void ACallWithNeither_TakesBothFromTheDefinition()
	{
		DbNonQuery definition = Plain.ParamType("v", DbType.Decimal, precision: 10, scale: 2);
		Facts(Send(definition, 1m), DbType.Decimal, null, 10, 2);
		Facts(Send(definition, 1m, DbType.Decimal), DbType.Decimal, null, 10, 2);
		Facts(Send(definition, 1m, DbType.VarNumeric), DbType.VarNumeric, null, 10, 2);
	}

	[Fact]
	public static void ACallWithOneOfThem_HasStatedThePair_TheOtherStaysUnset()
	{
		DbNonQuery definition = Plain.ParamType("v", DbType.Decimal, precision: 10, scale: 2);
		Facts(Send(definition, 1m, DbType.Decimal, precision: 18), DbType.Decimal, null, 18, null);
		Facts(Send(definition, 1m, DbType.Decimal, scale: 4), DbType.Decimal, null, null, 4);
		Facts(Send(definition, 1m, DbType.Decimal, precision: 18, scale: 4), DbType.Decimal, null, 18, 4);
	}

	[Fact]
	public static void ADefinitionWithOneOfThem_GivesTheCallThatOneOnly()
	{
		Facts(Send(Plain.ParamType("v", DbType.Decimal, precision: 10), 1m, DbType.Decimal), DbType.Decimal, null, 10, null);
		Facts(Send(Plain.ParamType("v", DbType.Decimal, scale: 3), 1m, DbType.Decimal), DbType.Decimal, null, null, 3);
	}

	[Fact]
	public static void ACallOfAnotherFamily_TakesNoPrecisionOrScale()
	{
		DbNonQuery definition = Plain.ParamType("v", DbType.Decimal, precision: 10, scale: 2);
		Facts(Send(definition, 1, DbType.Int32), DbType.Int32, null);
		Facts(Send(definition, 1m, DbType.Currency), DbType.Currency, null);
	}

	[Fact]
	public static void AStatedScaleOfZero_IsWrittenAsZero()
	{
		Facts(Send(Plain, 1m, DbType.Decimal, precision: 10, scale: 0), DbType.Decimal, null, 10, 0);
		Facts(Send(Plain.ParamType("v", DbType.Decimal, scale: 0), 1m), DbType.Decimal, null, null, 0);
		// Zero is a statement: the definition's scale does not replace it.
		Facts(Send(Plain.ParamType("v", DbType.Decimal, precision: 10, scale: 2), 1m, DbType.Decimal, scale: 0), DbType.Decimal, null, null, 0);
	}

	[Fact]
	public static void TheSameDateTimeOffsetType_TakesTheDefinitionsScale()
		=> Facts(
			Send(Plain.ParamType("v", DbType.DateTimeOffset, scale: 3), DateTimeOffset.UnixEpoch, DbType.DateTimeOffset),
			DbType.DateTimeOffset, null, null, 3);

	// ---- SqlDbType against DbType: families and "the same type" are judged on the DbType (design 4.3b) ----

	[Fact]
	public static void ASqlDbTypeDefinition_GivesItsSizeToADbTypeCallOfTheSameFamily()
		=> Facts(Send(Plain.ParamType("v", SqlDbType.VarChar, 32), "abc", DbType.String), DbType.String, 32);

	[Fact]
	public static void ASqlDbTypeCall_TakesTheSizeOfADbTypeDefinitionOfTheSameFamily()
	{
		using var c = new ParamTypeRuleConnection();
		Plain.ParamType("v", DbType.String, 32).Using(c).AddParam("v", "abc", SqlDbType.VarChar).Run();
		Facts(c.Recorded("v"), DbType.AnsiString, 32);
	}

	[Fact]
	public static void ASqlDbTypeDefinition_GivesItsScaleToADbTypeCallOfTheSameType()
		=> Facts(
			Send(Plain.ParamType("v", SqlDbType.DateTimeOffset, scale: 3), DateTimeOffset.UnixEpoch, DbType.DateTimeOffset),
			DbType.DateTimeOffset, null, null, 3);

	[Fact]
	public static void ASqlDbTypeCall_TakesTheScaleOfADbTypeDefinitionOfTheSameType()
	{
		using var c = new ParamTypeRuleConnection();
		Plain.ParamType("v", DbType.DateTimeOffset, scale: 3).Using(c)
			.AddParam("v", DateTimeOffset.UnixEpoch, SqlDbType.DateTimeOffset)
			.Run();
		Facts(c.Recorded("v"), DbType.DateTimeOffset, null, null, 3);
	}

	// ---- the delegate has the last word ----

	[Fact]
	public static void TheDelegate_RunsAfterTheTypeAndSize_AndIsNotChecked()
	{
		var seen = new List<(DbType Type, int Size)>();
		// Declared before the type: the order of declaration does not matter.
		DbNonQuery definition = Plain
			.ParamType("v", p =>
			{
				seen.Add((p.DbType, p.Size));
				p.Size = 1;
			})
			.ParamType("v", DbType.AnsiString, 8);

		ParamTypeRuleParameter sent = Send(definition, "abcde");

		Assert.Equal([(DbType.AnsiString, 8)], seen);
		Assert.Equal(1, sent.GivenSize);
		Assert.Equal("abcde", sent.Value);

		Send(definition, "abcde", DbType.String, 20);
		Assert.Equal((DbType.String, 20), seen[^1]);
	}

	[Fact]
	public static void Delegates_AllRunInTheOrderDeclared_AndAloneLeaveTheValueToDecide()
	{
		DbNonQuery definition = Plain
			.ParamType("v", p => p.Size = 5)
			.ParamType("@v", p => p.Size += 2);

		Facts(Send(definition, "a long value"), null, 7);
	}

	[Fact]
	public static void ATooLongValue_ThrowsBeforeTheDelegateRuns()
	{
		int ran = 0;
		DbNonQuery definition = Plain.ParamType("v", DbType.AnsiString, 2).ParamType("v", _ => ran++);

		Assert.Throws<ParamException>(() => Send(definition, "abc"));
		Assert.Equal(0, ran);
	}

	[Fact]
	public static void ADeclarationForAParameterTheCallDoesNotSend_IsNotApplied()
	{
		int ran = 0;
		DbNonQuery definition = DbNonQuery.Text("update t set a = @v, b = @other")
			.ParamType("other", DbType.AnsiString, 1)
			.ParamType("other", _ => ran++);
		using var c = new ParamTypeRuleConnection();

		definition.Using(c).AddParam("v", "abc").Run();

		Assert.Single(c.Parameters);
		Facts(c.Recorded("v"), null, null);
		Assert.Equal(0, ran);
	}
}
