extern alias mssql;

using System.Data.Common;
using mssql::Open.Database.Extensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The checks and their messages: a stated size against a value, by the value's runtime type, on every way of adding a value,
// and what is refused when a type is declared.
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleCheckTests
{
	const string Sql = "update t set a = @v";

	const string Secret = "hunter2-secret";

	static readonly DbNonQuery Plain = DbNonQuery.Text(Sql);

	static readonly DbNonQuery Sized = Plain.ParamType("v", DbType.AnsiString, 4);

	static readonly DbNonQuery Binary = Plain.ParamType("v", DbType.Binary, 4);

	public sealed record ObjectMember(object V);

	public sealed record StringMember(string V);

	public readonly record struct Typed(string V);

	public readonly record struct TypedObject(object V);

	public static TheoryData<string> Kinds => ["string", "char[]", "byte[]"];

	static object Value(string kind, int length)
		=> kind switch
		{
			"string" => new string('x', length),
			"char[]" => new string('x', length).ToCharArray(),
			_ => new byte[length],
		};

	static DbNonQuery For(string kind)
		=> kind == "byte[]" ? Binary : Sized;

	// Every way a value reaches a definition's declaration, the value typed as object where the way allows it.
	static IEnumerable<(string Way, Action<ParamTypeRuleConnection> Run)> Ways(DbNonQuery definition, object value)
	{
		yield return ("named", c => definition.Using(c).AddParam("v", value).Run());
		yield return ("derived", c =>
		{
			object v = value;
			definition.Using(c).AddParam(v).Run();
		});
		yield return ("AddParams(object), anonymous", c =>
		{
			object model = new { v = value };
			definition.Using(c).AddParams(model).Run();
		});
		yield return ("AddParams(object), member typed object", c =>
		{
			object model = new ObjectMember(value);
			definition.Using(c).AddParams(model).Run();
		});
		yield return ("AddParams(TParams)", c => DbQueryOf(definition).Params<TypedObject>().Using(c).AddParams(new TypedObject(value)).Map<int>(r => r.GetInt32(0)).ToList());
	}

	// The same declarations on a DbQuery, which is what takes Params<TParams>().
	static DbQuery DbQueryOf(DbNonQuery definition)
		=> definition == Binary
			? DbQuery.Text(Sql).ParamType("v", DbType.Binary, 4)
			: DbQuery.Text(Sql).ParamType("v", DbType.AnsiString, 4);

	// ---- 6.2: a size the definition states ----

	[Theory]
	[MemberData(nameof(Kinds))]
	public static void ALongerValue_ThrowsOnEveryWayOfAddingIt_BeforeAnythingIsSent(string kind)
	{
		bool binary = kind == "byte[]";
		foreach ((string way, Action<ParamTypeRuleConnection> run) in Ways(For(kind), Value(kind, 7)))
		{
			using var c = new ParamTypeRuleConnection();

			ParamException ex = Assert.Throws<ParamException>(() => run(c));

			Assert.True(c.Executed == 0, way);
			Assert.Equal("v", ex.ParameterName.TrimStart('@'), ignoreCase: true);
			Assert.Equal(4, ex.Size);
			Assert.Equal(7, ex.Length);
			Assert.Equal(ParamTypeMessages.LongerThanDeclaredSize(ex.ParameterName, Sql, 7, 4, binary), ex.Message);
		}
	}

	[Theory]
	[MemberData(nameof(Kinds))]
	public static void AValueOfExactlyTheSize_IsSent_OnEveryWay(string kind)
	{
		foreach ((string way, Action<ParamTypeRuleConnection> run) in Ways(For(kind), Value(kind, 4)))
		{
			using var c = new ParamTypeRuleConnection();

			run(c);

			Assert.True(c.Executed == 1, way);
			Assert.Equal(4, c.Recorded("v").GivenSize);
		}
	}

	[Fact]
	public static void ATypedStringMember_IsCheckedAndTyped_ThroughBothKindsOfAddParams()
	{
		using var c = new ParamTypeRuleConnection();
		object boxed = new StringMember("abcde");
		DbQuery<Typed> typed = DbQuery.Text(Sql).ParamType("v", DbType.AnsiString, 4).Params<Typed>();

		Assert.Throws<ParamException>(() => Sized.Using(c).AddParams(boxed).Run());
		Assert.Throws<ParamException>(() => typed.Using(c).AddParams(new Typed("abcde")).Map<int>(r => r.GetInt32(0)).ToList());
		Assert.Equal(0, c.Executed);

		Sized.Using(c).AddParams(new StringMember("ab")).Run();
		Assert.Equal(DbType.AnsiString, c.Recorded("v").GivenType);
		Assert.Equal(4, c.Recorded("v").GivenSize);

		typed.Using(c).AddParams(new Typed("ab")).Map<int>(r => r.GetInt32(0)).ToList();
		Assert.Equal(DbType.AnsiString, c.Recorded("v").GivenType);
		Assert.Equal(4, c.Recorded("v").GivenSize);
	}

	[Fact]
	public static void ASqlDbTypeDeclaration_ReachesAddParams()
	{
		DbNonQuery definition = Plain.ParamType("v", SqlDbType.VarChar, 4);
		using var c = new ParamTypeRuleConnection();
		object model = new ObjectMember("abcde");

		Assert.Throws<ParamException>(() => definition.Using(c).AddParams(model).Run());

		definition.Using(c).AddParams(new StringMember("ab")).Run();
		Assert.Equal(DbType.AnsiString, c.Recorded("v").GivenType);
		Assert.Equal(4, c.Recorded("v").GivenSize);
	}

	[Fact]
	public static void MaxAndNotStated_NeverThrow_OnEveryWay()
	{
		foreach (int size in new[] { -1, 0 })
		{
			DbNonQuery definition = Plain.ParamType("v", DbType.AnsiString, size);
			using var c = new ParamTypeRuleConnection();
			object model = new ObjectMember(new string('x', 9_000));

			definition.Using(c).AddParams(model).Run();

			Assert.Equal(size == 0 ? null : size, c.Recorded("v").GivenSize);
		}
	}

	[Fact]
	public static void OnlyStringsCharArraysAndByteArraysAreMeasured()
	{
		using var stream = new MemoryStream(new byte[64]);
		object[] unmeasured =
		[
			123456789.123456m, DateTime.UnixEpoch, 123456789, 'x',
			"abcdefgh".AsMemory(), new ArraySegment<byte>(new byte[64]), stream,
		];

		foreach (object value in unmeasured)
		{
			using var c = new ParamTypeRuleConnection();

			Plain.ParamType("v", DbType.AnsiString, 1).Using(c).AddParam("v", value).Run();
			Assert.Equal(value, c.Recorded("v").Value);

			Plain.Using(c).AddParam("v", value, DbType.AnsiString, 1).Run();
			Assert.Equal(value, c.Recorded("v").Value);
		}

		Assert.Equal(0, stream.Position);
	}

	// ---- 6.1: a size the call states ----

	[Theory]
	[MemberData(nameof(Kinds))]
	public static void ALongerValue_ThrowsOnTheAddParamLine_AlsoAsObject(string kind)
	{
		bool binary = kind == "byte[]";
		DbType type = binary ? DbType.Binary : DbType.AnsiString;
		object asObject = Value(kind, 7);
		using var c = new ParamTypeRuleConnection();

		ParamException ex = Assert.Throws<ParamException>(() => Plain.Using(c).AddParam("v", asObject, type, 4));

		Assert.Equal("v", ex.ParameterName);
		Assert.Equal(4, ex.Size);
		Assert.Equal(7, ex.Length);
		Assert.Equal(ParamTypeMessages.LongerThanCallSize("v", 7, 4, binary), ex.Message);
		Assert.Null(c.Last);

		// Equal length passes, and max takes anything.
		Plain.Using(c).AddParam("v", Value(kind, 4), type, 4).Run();
		Plain.Using(c).AddParam("v", Value(kind, 9_000), type, -1).Run();
		Assert.Equal(2, c.Executed);
	}

	[Fact]
	public static void TheCallsSizeIsChecked_EvenWhenTheDefinitionAllowsMore()
	{
		DbNonQuery definition = Plain.ParamType("v", DbType.AnsiString, -1);
		using var c = new ParamTypeRuleConnection();

		Assert.Throws<ParamException>(() => definition.Using(c).AddParam("v", "abcde", DbType.AnsiString, 4));
	}

	// ---- what the messages say ----

	[Fact]
	public static void TheTwoTooLongMessages_SayWhatIsWrongAndWhatToDo_AndNeverTheValue()
	{
		using var c = new ParamTypeRuleConnection();

		string onCall = Assert.Throws<ParamException>(() => Plain.Using(c).AddParam("v", Secret, DbType.AnsiString, 4)).Message;
		string onDefinition = Assert.Throws<ParamException>(() => Sized.Using(c).AddParam("v", Secret).Run()).Message;

		Assert.Equal(
			$"The value for parameter 'v' has {Secret.Length} characters, but this AddParam gives it the size 4. "
			+ "Send at most 4 characters, or give the size the column or procedure parameter really has.",
			onCall);
		Assert.DoesNotContain(Secret, onDefinition);
		Assert.Contains("ParamType(", onDefinition);
		Assert.Contains($"of '{Sql}'", onDefinition);
		Assert.Contains("change the size in ParamType", onDefinition);

		string binary = Assert.Throws<ParamException>(() => Binary.Using(c).AddParam("v", new byte[9]).Run()).Message;
		Assert.Contains("9 bytes", binary);
		Assert.Contains("at most 4 bytes", binary);
	}

	[Fact]
	public static void AParamException_IsAnInvalidOperationException_WithNoSizeUnlessGiven()
	{
		var ex = new ParamException("message", "name");

		Assert.IsType<InvalidOperationException>(ex, exactMatch: false);
		Assert.Equal("message", ex.Message);
		Assert.Equal("name", ex.ParameterName);
		Assert.Null(ex.Size);
		Assert.Null(ex.Length);
	}

	// ---- 6.4: a name the text does not declare ----

	[Fact]
	public static void ANameTheTextDoesNotDeclare_ThrowsAtTheParamType()
	{
		const string two = "update t set a = @Via where at = @At";
		string expected = ParamTypeMessages.NotInText("Vai", ["@Via", "@At"]);
		Action[] declare =
		[
			() => DbQuery.Text(two).ParamType("Vai", DbType.String),
			() => DbQuery.Text(two).ParamType("Vai", static _ => { }),
			() => DbQuery.Text(two).ParamType("Vai", SqlDbType.VarChar),
			() => DbNonQuery.Text(two).ParamType("Vai", DbType.String),
			() => DbNonQuery.Text(two).ParamType("Vai", static _ => { }),
			() => DbNonQuery.Text(two).ParamType("Vai", SqlDbType.VarChar),
		];

		foreach (Action action in declare)
		{
			ArgumentException ex = Assert.Throws<ArgumentException>("name", action);
			Assert.StartsWith(expected, ex.Message);
		}

		Assert.Contains("It declares: @Via, @At. Use one of those names.", expected);
	}

	[Fact]
	public static void ATextWithNoMarkers_AndAProcedure_CannotTellAtDeclaration()
	{
		Assert.NotNull(DbQuery.Text("select ?").ParamType("anything", DbType.String));
		Assert.NotNull(DbQuery.Procedure("dbo.P").ParamType("anything", DbType.String));
		Assert.NotNull(DbNonQuery.Procedure("dbo.P").ParamType("anything", SqlDbType.VarChar));
	}

	// ---- 6.5: a second type for one name ----

	[Theory]
	[InlineData("v")]
	[InlineData("@V")]
	public static void ASecondType_ThrowsAtTheSecondParamType(string again)
	{
		DbQuery query = DbQuery.Text(Sql).ParamType("v", DbType.String);
		Action[] declare =
		[
			() => query.ParamType(again, DbType.String),
			() => query.ParamType(again, SqlDbType.NVarChar),
			() => query.ParamType("v", static _ => { }).ParamType(again, DbType.AnsiString),
			() => Plain.ParamType("v", SqlDbType.VarChar).ParamType(again, DbType.AnsiString),
		];

		foreach (Action action in declare)
		{
			ArgumentException ex = Assert.Throws<ArgumentException>("name", action);
			Assert.StartsWith(ParamTypeMessages.DeclaredTwice(again), ex.Message);
		}
	}

	// ---- 6.8: a size below -1 ----

	[Theory]
	[InlineData(-2)]
	[InlineData(int.MinValue)]
	public static void ASizeBelowMinusOne_ThrowsAtTheDeclarationOrTheAddParam(int size)
	{
		using var c = new ParamTypeRuleConnection();
		Action[] state =
		[
			() => DbQuery.Text(Sql).ParamType("v", DbType.String, size),
			() => Plain.ParamType("v", DbType.String, size),
			() => DbQuery.Text(Sql).ParamType("v", SqlDbType.VarChar, size),
			() => Plain.ParamType("v", SqlDbType.VarChar, size),
			() => Plain.AddParam("v", "a", DbType.String, size),
			() => Plain.Using(c).AddParam("v", "a", DbType.String, size),
			() => Plain.AddParam("v", "a", SqlDbType.VarChar, size),
			() => Plain.Using(c).AddParam("v", "a", SqlDbType.VarChar, size),
		];

		foreach (Action action in state)
		{
			ArgumentOutOfRangeException ex = Assert.Throws<ArgumentOutOfRangeException>(nameof(size), action);
			Assert.StartsWith(ParamTypeMessages.SizeBelowMax, ex.Message);
		}

		Assert.Equal(
			"A size below -1 is not a size. Give a positive size, -1 for max, or leave it out.",
			ParamTypeMessages.SizeBelowMax);
	}

	// ---- arguments ----

	[Fact]
	public static void ParamType_ChecksItsArguments()
	{
		DbQuery query = DbQuery.Text(Sql);

		Assert.Throws<ArgumentNullException>("name", () => query.ParamType(null!, DbType.String));
		Assert.Throws<ArgumentException>("name", () => query.ParamType(" ", DbType.String));
		Assert.Throws<ArgumentException>("name", () => query.ParamType("", static _ => { }));
		Assert.Throws<ArgumentNullException>("name", () => Plain.ParamType(null!, SqlDbType.VarChar));
		Assert.Throws<ArgumentNullException>("configure", () => query.ParamType("v", null!));
		Assert.Throws<ArgumentNullException>("configure", () => Plain.ParamType("v", null!));
		Assert.Throws<ArgumentNullException>("definition", () => ((DbQuery)null!).ParamType("v", SqlDbType.VarChar));
		Assert.Throws<ArgumentNullException>("definition", () => ((DbNonQuery)null!).ParamType("v", SqlDbType.VarChar));
	}

	[Fact]
	public static void ATypedAddParam_ChecksItsName()
	{
		Assert.Throws<ArgumentNullException>("name", () => Plain.AddParam(null!, "a", DbType.String));
		Assert.Throws<ArgumentException>("name", () => Plain.AddParam(" ", "a", DbType.String));
		Assert.Throws<ArgumentNullException>("name", () => Plain.AddParam(null!, "a", SqlDbType.VarChar));
		Assert.Throws<ArgumentNullException>("call", () => ((DbNonQuery)null!).AddParam("v", "a", SqlDbType.VarChar));
	}

	// ---- the definition ----

	[Fact]
	public static void ParamType_ReturnsANewDefinition_AndLeavesTheFirstAlone()
	{
		DbQuery first = DbQuery.Text(Sql);
		DbQuery second = first.ParamType("v", DbType.AnsiString, 4);

		Assert.NotSame(first, second);
		Assert.NotEqual(first, second);
		Assert.Equal(first, DbQuery.Text(Sql));
	}

	[Fact]
	public static void Declarations_ArePartOfEqualityAndHash()
	{
		static DbQuery Make(DbType type, int size, byte? precision = null, byte? scale = null)
			=> DbQuery.Text("select @a, @b").ParamType("a", type, size, precision, scale);

		DbQuery one = Make(DbType.Decimal, 0, 10, 2);

		Assert.Equal(one, Make(DbType.Decimal, 0, 10, 2));
		Assert.Equal(one.GetHashCode(), Make(DbType.Decimal, 0, 10, 2).GetHashCode());
		Assert.NotEqual(one, Make(DbType.Decimal, 0, 10, 3));
		Assert.NotEqual(one, Make(DbType.Decimal, 0, 10));
		Assert.NotEqual(Make(DbType.Decimal, 0, 10), Make(DbType.Decimal, 0, 10, 0));
		Assert.NotEqual(Make(DbType.String, 4), Make(DbType.String, 5));
		Assert.NotEqual(Make(DbType.String, 4), Make(DbType.AnsiString, 4));
	}

	[Fact]
	public static void TheOrderAndSpellingOfNames_DoNotMatterToEquality()
	{
		DbQuery text = DbQuery.Text("select @a, @b");
		DbQuery ab = text.ParamType("a", DbType.Int32).ParamType("b", DbType.Int64);
		DbQuery ba = text.ParamType("@B", DbType.Int64).ParamType("A", DbType.Int32);

		Assert.Equal(ab, ba);
		Assert.Equal(ab.GetHashCode(), ba.GetHashCode());
	}

	static readonly Action<DbParameter> SetOne = static p => p.Size = 1;

	static readonly Action<DbParameter> SetTwo = static p => p.Size = 2;

	[Fact]
	public static void Delegates_CompareByReference()
	{
		DbQuery text = DbQuery.Text(Sql);

		Assert.Equal(text.ParamType("v", SetOne), text.ParamType("v", SetOne));
		Assert.Equal(text.ParamType("v", SetOne).GetHashCode(), text.ParamType("v", SetOne).GetHashCode());
		Assert.NotEqual(text.ParamType("v", SetOne), text.ParamType("v", SetTwo));
		Assert.NotEqual(text.ParamType("v", SetOne), text);
	}

	[Fact]
	public static void ThePairsATypedCallLeaves_AreNotPartOfTheDefinition()
	{
		DbQuery used = DbQuery.Text(Sql);
		DbQuery fresh = DbQuery.Text(Sql);
		int hash = used.GetHashCode();
		using var c = new ParamTypeRuleConnection();

		used.Using(c).AddParam("v", "a", DbType.AnsiString, 8);

		Assert.Equal(1, used.Pairs.Length);
		Assert.Equal(fresh, used);
		Assert.Equal(hash, used.GetHashCode());
	}

	// A name of the text is held as the set's entry, and the type is part of the hash as it is of equality.
	[Fact]
	public static void TwoTypesOnOneNameOfAText_HashApart()
	{
		DbQuery text = DbQuery.Text(Sql);
		using var c = new ParamTypeRuleConnection();

		int Hash(DbType type)
			=> text
				.Using(c)
				.AddParam("v", "a", type)
				.Params
				.EntriesHash();

		Assert.Equal(Hash(DbType.String), Hash(DbType.String));
		Assert.NotEqual(Hash(DbType.String), Hash(DbType.AnsiString));
	}

	[Fact]
	public static void OneNameWithTwoSizes_GivesEachCallItsOwn()
	{
		using var c = new ParamTypeRuleConnection();
		foreach (int size in new[] { 8, 32, 8, 32 })
		{
			Plain.Using(c).AddParam("v", "abc", DbType.AnsiString, size).Run();
			Assert.Equal(size, c.Recorded("v").GivenSize);
		}
	}

	[Fact]
	public static void PastThePairsADefinitionKeeps_ACallStillGetsItsOwnType()
	{
		DbNonQuery definition = DbNonQuery.Text(Sql);
		using var c = new ParamTypeRuleConnection();
		for (int size = 1; size <= DbQuery.MaxPairs + 3; size++)
		{
			definition.Using(c).AddParam("v", "a", DbType.AnsiString, size).Run();
			Assert.Equal(size, c.Recorded("v").GivenSize);
		}
	}
}
