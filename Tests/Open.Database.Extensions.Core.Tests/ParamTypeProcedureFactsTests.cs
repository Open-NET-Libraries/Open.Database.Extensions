#nullable enable

namespace Open.Database.Extensions.Tests;

// What a stored procedure's declaration gives a parameter: only to an input, only by family when nothing is stated,
// only what was not stated otherwise, and only to a call that needed the procedure's names.
[Collection(ParamTypeProcedureCollection.Name)]
[ExcludeFromCodeCoverage]
public static class ParamTypeProcedureFactsTests
{
	static string Proc()
		=> ParameterNameHarness.NewProcedure();

	static FactSent Data(FactServer server, DbQuery definition, object? data)
	{
		_ = FactCalls.Send(server, definition, u => u.AddParams(new { data }));
		return server.Sent("data");
	}

	// ---- only an input --------------------------------------------------------

	[Theory]
	[InlineData("IN", true)]
	[InlineData("INOUT", false)]
	[InlineData("OUT", false)]
	[InlineData("in", false)]
	[InlineData("IN ", false)]
	[InlineData(null, false)]
	public static void OnlyTheModeExactlyIn_GivesTheFacts(string? mode, bool given)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20) with { Mode = mode });

		FactSent sent = Data(server, DbQuery.Procedure(Proc()), "abc");

		Assert.Equal(given ? DbType.AnsiString : null, sent.Type);
		Assert.Equal(given ? 20 : 0, sent.Size);
	}

	[Fact]
	public static void AModeThatIsNotIn_FillsNothingIntoAStatedType()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20) with { Mode = "INOUT" });

		FactSent sent = Data(server, FactCalls.Query(Proc(), new("data", DbType.String)), "abc");

		Assert.Equal(DbType.String, sent.Type);
		Assert.Equal(0, sent.Size);
	}

	[Fact]
	public static void ATableWithoutTheModeColumn_GivesNothing()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20)) { HasModeColumn = false };

		FactSent sent = Data(server, DbQuery.Procedure(Proc()), "abc");

		Assert.Null(sent.Type);
		Assert.Equal(0, sent.Size);
	}

	// ---- nothing stated: by family --------------------------------------------

	public static TheoryData<object, DbType, bool> Families()
		=> new()
		{
			{ "ab", DbType.AnsiString, true },
			{ "ab", DbType.AnsiStringFixedLength, true },
			{ "ab", DbType.String, true },
			{ "ab", DbType.StringFixedLength, true },
			{ 'a', DbType.String, true },
			{ "ab", DbType.Binary, false },
			{ "ab", DbType.Int32, false },
			{ "ab", DbType.Xml, false },
			{ new byte[] { 1 }, DbType.Binary, true },
			{ new byte[] { 1 }, DbType.String, false },
			{ 1.5m, DbType.Decimal, true },
			{ 1.5m, DbType.Currency, true },
			{ 1.5m, DbType.Double, false },
			{ new DateTime(2020, 1, 2), DbType.DateTime, true },
			{ new DateTime(2020, 1, 2), DbType.DateTime2, true },
			{ new DateTime(2020, 1, 2), DbType.Date, true },
			{ new DateTime(2020, 1, 2), DbType.DateTimeOffset, false },
			{ DateTimeOffset.UnixEpoch, DbType.DateTimeOffset, true },
			{ DateTimeOffset.UnixEpoch, DbType.DateTime2, false },
			{ TimeSpan.FromHours(1), DbType.Time, true },
			{ TimeSpan.FromHours(1), DbType.DateTime, false },
			{ 1, DbType.Int32, true },
			{ 1, DbType.Int64, false },
			{ 1, DbType.String, false },
			{ 1L, DbType.Int64, true },
			{ (short)1, DbType.Int16, true },
			{ (byte)1, DbType.Byte, true },
			{ true, DbType.Boolean, true },
			{ 1.5d, DbType.Double, true },
			{ 1.5f, DbType.Single, true },
			{ Guid.Empty, DbType.Guid, true },
		};

	[Theory]
	[MemberData(nameof(Families), DisableDiscoveryEnumeration = true)]
	public static void AValueTakesTheDeclaredType_OnlyOfItsFamily(object value, DbType declared, bool given)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", declared));

		FactSent sent = Data(server, DbQuery.Procedure(Proc()), value);

		Assert.Equal(given ? declared : null, sent.Type);
		Assert.Equal(value, sent.Value);
	}

	public readonly record struct Args(string? Data);

	// The derived argument, an AddParams object and a typed AddParams object take the same facts (spec 6.4a).
	[Theory]
	[InlineData("abc")]
	[InlineData(null)]
	public static async Task EveryWayOfAddingAValue_TakesTheProceduresFacts(string? data)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));
		string procedure = Proc();
		FactConnection connection = server.Connect();

		_ = await DbNonQuery
			.Procedure(procedure)
			.Using(connection)
			.AddParam(data)
			.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
		FactSent derived = server.Sent("data");
		_ = await DbNonQuery
			.Procedure(procedure)
			.Using(connection)
			.AddParams((object)new Args(data))
			.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
		FactSent untyped = server.Sent("data");
		_ = await DbNonQuery
			.Procedure(procedure)
			.Params<Args>()
			.Using(connection)
			.AddParams(new Args(data))
			.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
		FactSent typed = server.Sent("data");

		foreach (FactSent sent in new[] { derived, untyped, typed })
		{
			Assert.Equal(DbType.AnsiString, sent.Type);
			Assert.Equal(20, sent.Size);
		}

		Assert.Equal(1, server.Reads);
	}

	// A null has no type of its own: the argument's declared type picks the family. An object or a DBNull has none.
	[Fact]
	public static void ANull_IsJudgedByTheArgumentsType_AndAnObjectSaysNothing()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));
		string procedure = Proc();

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = (string?)null }));
		FactSent typed = server.Sent("data");
		Assert.Equal(DbType.AnsiString, typed.Type);
		Assert.Equal(20, typed.Size);
		Assert.Equal(DBNull.Value, typed.Value);

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = (object?)null }));
		FactSent untyped = server.Sent("data");
		Assert.Null(untyped.Type);
		Assert.Equal(0, untyped.Size);

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = DBNull.Value }));
		FactSent dbNull = server.Sent("data");
		Assert.Null(dbNull.Type);
		Assert.Equal(0, dbNull.Size);

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = (int?)null }));
		FactSent otherFamily = server.Sent("data");
		Assert.Equal(DbType.Int32, otherFamily.Type);
		Assert.Equal(0, otherFamily.Size);
	}

	[Fact]
	public static void ARowTheProviderDeclines_IsLeftToTheValue_AndTheOthersAreAnswered()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(new FactRow("@data", "sql_variant"), FactRow.Of("@other", DbType.String, 7));

		_ = FactCalls.Send(server, DbQuery.Procedure(Proc()), u => u.AddParams(new { data = "abc", other = "def" }));

		Assert.Null(server.Sent("data").Type);
		Assert.Equal(DbType.String, server.Sent("other").Type);
		Assert.Equal(7, server.Sent("other").Size);
	}

	// ---- who is asked ---------------------------------------------------------

	[Fact]
	public static void WithoutAProvider_NothingIsFilled_AndASizelessParamTypeStaysSizeless()
	{
		using var provider = new ProviderScope(null);
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));

		FactSent plain = Data(server, DbQuery.Procedure(Proc()), "abc");
		Assert.Null(plain.Type);
		Assert.Equal(0, plain.Size);

		FactSent declared = Data(server, FactCalls.Query(Proc(), new("data", DbType.String)), "abc");
		Assert.Equal(DbType.String, declared.Type);
		Assert.Equal(0, declared.Size);
	}

	[Theory]
	[InlineData(true)]
	[InlineData(false)]
	public static void AProviderSpeaksForItsConnectionClassAndTheOnesDerivedFromIt(bool derived)
	{
		// The provider speaks for the derived class: the base class stands for a connection that wraps it.
		using var provider = new ProviderScope(new FactProvider(derived ? typeof(FactConnection) : typeof(DerivedFactConnection)));
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));
		FactConnection connection = derived ? new DerivedFactConnection(server) : server.Connect();

		_ = FactCalls.Send(server, DbQuery.Procedure(Proc()), u => u.AddParams(new { data = "abc" }), connection);

		Assert.Equal(derived ? 20 : 0, server.Sent("data").Size);
	}

	[Fact]
	public static void ACallThatWritesEveryName_TakesNothing_EvenWhenTheSetIsKept()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));
		string procedure = Proc();
		FactConnection connection = server.Connect();

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParams(new { data = "abc" }), connection);
		Assert.Equal(20, server.Sent("data").Size);

		_ = FactCalls.Send(server, DbQuery.Procedure(procedure), u => u.AddParam("data", "abc"), connection);
		Assert.Null(server.Sent("data").Type);
		Assert.Equal(0, server.Sent("data").Size);

		_ = FactCalls.Send(server, FactCalls.Query(procedure, new("data", DbType.String)), u => u.AddParam("data", "abc"), connection);
		Assert.Equal(DbType.String, server.Sent("data").Type);
		Assert.Equal(0, server.Sent("data").Size);
	}

	// ---- two procedures of one name -------------------------------------------

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task TwoSchemasUnderAnUnqualifiedName_GiveNoFacts_AndAQualifiedNameGivesItsOwn(bool async)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(
			FactRow.Of("@data", DbType.AnsiString, 20),
			FactRow.Of("@data", DbType.String, 40) with { Schema = "other" });
		string name = Proc()["dbo.".Length..];
		FactPath path = async ? FactPath.AsyncRows : FactPath.SyncRows;
		FactConnection connection = server.Connect();

		await FactCalls.Run(path, connection, name, new { data = "abc" });
		Assert.Null(server.Sent("data").Type);
		Assert.Equal(0, server.Sent("data").Size);

		await FactCalls.Run(path, connection, "dbo." + name, new { data = "abc" });
		Assert.Equal(DbType.AnsiString, server.Sent("data").Type);
		Assert.Equal(20, server.Sent("data").Size);

		await FactCalls.Run(path, connection, "other." + name, new { data = "abc" });
		Assert.Equal(DbType.String, server.Sent("data").Type);
		Assert.Equal(40, server.Sent("data").Size);
	}

	// ---- precedence: what is stated wins, the procedure fills the rest --------

	[Theory]
	[InlineData(DbType.String, 0, DbType.AnsiString, 50, 50)] // one family: filled
	[InlineData(DbType.AnsiString, 0, DbType.AnsiString, 50, 50)]
	[InlineData(DbType.String, 10, DbType.AnsiString, 50, 10)] // stated: never replaced
	[InlineData(DbType.String, -1, DbType.AnsiString, 50, -1)]
	[InlineData(DbType.String, 0, DbType.AnsiString, -1, -1)] // the procedure's max
	[InlineData(DbType.Binary, 0, DbType.AnsiString, 50, 0)] // across families: not filled
	[InlineData(DbType.Int32, 0, DbType.String, 50, 0)]
	[InlineData(DbType.String, 0, DbType.Binary, 50, 0)]
	public static void ADeclaredTypeIsKept_AndTheProcedureFillsOnlyTheSizeOfItsFamily(
		DbType declared, int size, DbType procedureType, int procedureSize, int expected)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", procedureType, procedureSize));

		FactSent sent = Data(server, FactCalls.Query(Proc(), new("data", declared, size)), "abc");

		Assert.Equal(declared, sent.Type);
		Assert.Equal(expected, sent.Size);
	}

	[Fact]
	public static void AStatedMax_IsNotFilledOver_AndNeverThrows()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.String, 2));

		FactSent sent = Data(server, FactCalls.Query(Proc(), new("data", DbType.String, -1)), new string('x', 100));

		Assert.Equal(-1, sent.Size);
		Assert.Equal(1, server.Reads);
	}

	// The derived second argument makes the call need the names, so the typed one is answered too.
	[Theory]
	[InlineData(0, 50)]
	[InlineData(10, 10)]
	[InlineData(-1, -1)]
	public static void ATypeStatedOnTheCall_Wins_AndTheProcedureFillsAMissingSize(int size, int expected)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 50), FactRow.Of("@other", DbType.Int32));
		const int other = 1;

		_ = FactCalls.Send(server, DbQuery.Procedure(Proc()), u => u.AddParam("data", "abc", DbType.String, size).AddParam(other));

		Assert.Equal(DbType.String, server.Sent("data").Type);
		Assert.Equal(expected, server.Sent("data").Size);
		Assert.Equal(DbType.Int32, server.Sent("other").Type);
	}

	// ParamType(AnsiString, 32), the call says Binary, the procedure says binary(50): the 32 belongs to a text type.
	[Fact]
	public static void AParamTypeSizeOfAnotherFamily_IsNotUsed_AndTheProcedureIsAsked()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.Binary, 50), FactRow.Of("@other", DbType.Int32));
		DbQuery definition = FactCalls.Query(Proc(), new("data", DbType.AnsiString, 32));
		const int other = 1;

		_ = FactCalls.Send(server, definition, u => u.AddParam("data", new byte[40], DbType.Binary).AddParam(other));
		Assert.Equal(DbType.Binary, server.Sent("data").Type);
		Assert.Equal(50, server.Sent("data").Size);
		Assert.Equal(1, server.Reads);

		// 60 bytes: a procedure's size, so the procedure is read again before the throw.
		var ex = Assert.Throws<ParamException>(
			() => FactCalls.Send(server, definition, u => u.AddParam("data", new byte[60], DbType.Binary).AddParam(other)));
		Assert.Equal(50, ex.Size);
		Assert.Equal(60, ex.Length);
		Assert.Contains("read from the database just now", ex.Message);
		Assert.Equal(2, server.Reads);
	}

	public static TheoryData<DbType, int?, int?> Decimals()
		=> new()
		{
			// ParamType's type, precision and scale: what is stated is sent, and nothing else
			{ DbType.Decimal, null, null },
			{ DbType.Decimal, 12, null },
			{ DbType.Decimal, null, 4 },
			{ DbType.Decimal, 12, 4 },
			{ DbType.Double, null, null },
		};

	[Theory]
	[MemberData(nameof(Decimals))]
	public static void AStatedDecimal_TakesNoPrecisionOrScaleFromTheProcedure(DbType declared, int? precision, int? scale)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.Decimal) with { Precision = 10, Scale = 2 });
		DbQuery definition = DbQuery
			.Procedure(Proc())
			.ParamType("data", declared, precision: (byte?)precision, scale: (byte?)scale);

		FactSent sent = Data(server, definition, 1.5m);

		Assert.Equal(declared, sent.Type);
		Assert.Equal((byte?)precision, sent.Precision);
		Assert.Equal((byte?)scale, sent.Scale);
	}

	[Fact]
	public static void TheDelegateRunsAfterTheProceduresFacts()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));
		int seen = 0;
		DbQuery definition = DbQuery
			.Procedure(Proc())
			.ParamType("data", p =>
			{
				seen = p.Size;
				p.Size = 1;
			});

		FactSent sent = Data(server, definition, "abc");

		Assert.Equal(20, seen);
		Assert.Equal(1, sent.Size);
		Assert.Equal(DbType.AnsiString, sent.Type);
	}

	// ---- a set kept without types ----------------------------------------------

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	public static async Task AReadForTheTypesThatFails_IsMadeAgainByTheNextCall(FactPath path)
	{
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 20));
		FactConnection connection = server.Connect();
		string procedure = Proc();
		using (new ProviderScope(null))
		{
			await FactCalls.Run(path, connection, procedure, new { data = "abc" });
		}

		using var provider = new ProviderScope(new FactProvider());
		server.OnRead = static (_, _) => throw new FactFailure();
		await FactCalls.Run(path, connection, procedure, new { data = "abc" });
		Assert.Null(server.Sent("data").Type);

		server.OnRead = null;
		for (int i = 0; i < 3; i++) await FactCalls.Run(path, connection, procedure, new { data = "abc" });

		Assert.Equal(DbType.AnsiString, server.Sent("data").Type);
		Assert.Equal(20, server.Sent("data").Size);
		Assert.Equal(3, server.Reads);
	}

	// ---- output calls ---------------------------------------------------------

	[Fact]
	public static async Task AnOutputCall_TakesTheFactsForItsInputs_WithOneRead()
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(
			FactRow.Of("@data", DbType.AnsiString, 20),
			FactRow.Of("@mode", DbType.AnsiString, 30) with { Mode = "INOUT" },
			FactRow.Total);
		string procedure = Proc();
		FactConnection connection = server.Connect();

		for (int i = 0; i < 3; i++)
		{
			await FactCalls.Run(FactPath.Output, connection, procedure, new { data = "abc", mode = "def" });
		}

		Assert.Equal(DbType.AnsiString, server.Sent("data").Type);
		Assert.Equal(20, server.Sent("data").Size);
		Assert.Null(server.Sent("mode").Type);
		Assert.Equal(0, server.Sent("mode").Size);
		Assert.Equal(ParameterDirection.Output, server.Sent("total").Direction);
		Assert.Equal(1, server.Reads);
	}
}
