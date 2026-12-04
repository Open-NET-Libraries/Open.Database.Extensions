using Open.Database.Extensions.Benchmarks;
using System.ComponentModel.DataAnnotations.Schema;
using System.Data.Common;

#nullable enable

namespace Open.Database.Extensions.Tests;

// ExecuteOutputAsync<TOut>() and its named form on a provider that records the parameters it is given and fills the outputs
// as the test says: how each parameter is sent, what merges, what throws before anything runs, and what never arrived.
// The names are not known here (the provider has no schema collection), so members go under their own names.
[ExcludeFromCodeCoverage]
public static class OutputParameterTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	// ---- the models --------------------------------------------------------------

	public sealed record NewPost(int Id, DateTime CreatedUtc);

	// The member that fails to convert comes first in declaration and parameter order, the undelivered one second.
	public sealed record CreatedThenId(DateTime CreatedUtc, int Id);

	public sealed record PostTexts(string Title, byte[] Thumbnail, char Grade);

	public sealed record OrderTotal([property: Column(TypeName = "decimal(10,2)")] decimal Total);

	public sealed record OrderTotalNumeric([property: Column(TypeName = " Numeric ( 18 , 4 ) ")] decimal? Total);

	public sealed record NoScale(decimal Total);

	public sealed record BadScale([property: Column(TypeName = "decimal(10,12)")] decimal Total);

	public sealed record Touched(int Count, int ReturnValue);

	public sealed record ModelReturn(NewPost ReturnValue);

	public sealed class TwoReturns
	{
		public int ReturnValue { get; set; }

		public int RETURNVALUE { get; set; }
	}

	public sealed record Cursor(long Position);

	public sealed record Ordered([property: Column(Order = 2)] int Total, int Count);

	public sealed record Gapped(
		[property: Column(Order = 0)] int First,
		[property: Column(Order = 2)] int Third);

	public sealed record Renamed([property: Column("@post_count")] int Count);

	public sealed record Twice(int Total, [property: Column("total")] int Sum);

	public sealed record DateAndTime(DateOnly Day, TimeOnly Clock, DateOnly? MaybeDay, TimeOnly? MaybeClock);

	public sealed record WithChars(char[] Code);

	public sealed class NoMembers
	{
		public static int Id => 1;
	}

	public sealed class NotMappedOnly
	{
		[NotMapped]
		public int Id { get; set; }

		public int Count { get; set; }
	}

	public sealed class Counted
	{
		public int PostCount { get; set; }
	}

	// A text command declares parameters; it is not a procedure.
	[Fact]
	public static async Task AModelMember_FittingTwoParametersOfATextCommand_SaysItDeclares()
	{
		var c = new OutputConnection();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await c
				.Command("set @post_count = 1; set @postcount_ = 2;")
				.ExecuteOutputAsync<Counted>(Token));

		Assert.Contains("Counted.PostCount matches both", ex.Message);
		Assert.DoesNotContain(ParameterNameMessages.ProcedureDeclares, ex.Message);
		Assert.Contains(
			$"{ParameterNameMessages.ItDeclares}: @post_count, @postcount_.",
			ex.Message);
	}

	[Fact]
	public static async Task ANamedOutput_FittingTwoParametersOfATextCommand_SaysItDeclares()
	{
		var c = new OutputConnection();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await c
				.Command("set @post_count = 1; set @postcount_ = 2;")
				.ExecuteOutputAsync<int>("PostCount", Token));

		Assert.Contains("matches both", ex.Message);
		Assert.DoesNotContain(ParameterNameMessages.ProcedureDeclares, ex.Message);
		Assert.Contains(
			$"{ParameterNameMessages.ItDeclares}: @post_count, @postcount_.",
			ex.Message);
	}

	// ---- the provider ------------------------------------------------------------

	// Hands out commands that record their parameters and, when executed, let the test fill the outputs.
	sealed class OutputConnection(Action<OutputCommand>? onExecute = null) : DbConnection
	{
		public OutputCommand? Last { get; private set; }

		public int Executed { get; set; }

		[AllowNull]
		public override string ConnectionString { get; set; } = "output";
		public override string Database => "output";
		public override string DataSource { get; } = NameServer.Unique();
		public override string ServerVersion => "1.0";
		public override ConnectionState State => ConnectionState.Open;
		public override void ChangeDatabase(string databaseName) { }
		public override void Close() { }
		public override void Open() { }
		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
		protected override DbCommand CreateDbCommand() => Last = new OutputCommand(this, onExecute);
	}

	sealed class OutputCommand(OutputConnection connection, Action<OutputCommand>? onExecute) : DbCommand
	{
		readonly BenchParameterCollection _parameters = [];

		public IReadOnlyList<DbParameter> All => [.. _parameters.Cast<DbParameter>()];

		public DbParameter Named(string name) => All.Single(p => p.ParameterName == name);

		[AllowNull]
		public override string CommandText { get; set; } = "";
		public override int CommandTimeout { get; set; }
		public override CommandType CommandType { get; set; }
		public override bool DesignTimeVisible { get; set; }
		public override UpdateRowSource UpdatedRowSource { get; set; }
		protected override DbConnection? DbConnection { get => connection; set { } }
		protected override DbParameterCollection DbParameterCollection => _parameters;
		protected override DbTransaction? DbTransaction { get; set; }
		public override void Cancel() { }
		public override void Prepare() { }
		public override object? ExecuteScalar() => throw new NotSupportedException();
		protected override DbParameter CreateDbParameter() => new OutputParameter();
		protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => throw new NotSupportedException();

		public override int ExecuteNonQuery()
		{
			connection.Executed++;
			onExecute?.Invoke(this);
			return 1;
		}
	}

	// A parameter that keeps what it is given (DbParameter's own Precision and Scale keep nothing), Input by default as a provider's is.
	sealed class OutputParameter : DbParameter
	{
		public override DbType DbType { get; set; }
		public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
		public override bool IsNullable { get; set; }
		[AllowNull]
		public override string ParameterName { get; set; } = "";
		public override int Size { get; set; }
		public override byte Precision { get; set; }
		public override byte Scale { get; set; }
		[AllowNull]
		public override string SourceColumn { get; set; } = "";
		public override bool SourceColumnNullMapping { get; set; }
		public override object? Value { get; set; }
		public override void ResetDbType() { }
	}

	// Sets every output (and return-value) parameter from the values given by name; the return value under "".
	static Action<OutputCommand> Fill(params (string Name, object? Value)[] values)
		=> command =>
		{
			foreach (DbParameter p in command.All)
			{
				if (p.Direction == ParameterDirection.Input) continue;

				string key = p.Direction == ParameterDirection.ReturnValue ? "" : p.ParameterName;
				foreach ((string name, object? value) in values)
				{
					if (name == key) p.Value = value;
				}
			}
		};

	// ---- how each parameter is sent ----------------------------------------------

	[Fact]
	public static async Task AnOutputOnlyCall_SendsEachMemberAsAnOutput_AndReadsTheModel()
	{
		var created = new DateTime(2026, 12, 1, 12, 34, 56).AddTicks(1234567);
		var c = new OutputConnection(Fill(("Id", 7), ("CreatedUtc", created)));

		NewPost post = await c
			.StoredProcedure("dbo.AddPost")
			.ExecuteOutputAsync<NewPost>(Token);

		Assert.Equal(new NewPost(7, created), post);
		OutputCommand command = c.Last!;
		Assert.Equal(2, command.All.Count);
		Assert.All(command.All, static p => Assert.Equal(ParameterDirection.Output, p.Direction));
		Assert.Equal(DbType.Int32, command.Named("Id").DbType);

		// A DateTime goes as DateTime2 (DateTime cuts a datetime2 to three decimals and fails before 1753).
		Assert.Equal(DbType.DateTime2, command.Named("CreatedUtc").DbType);
	}

	[Fact]
	public static async Task StringsAndBinary_TakeSizeMinusOne_AndACharSizeOne()
	{
		var c = new OutputConnection(Fill(("Title", "t"), ("Thumbnail", new byte[] { 1, 2 }), ("Grade", "A")));

		PostTexts texts = await c
			.StoredProcedure("dbo.PostTexts")
			.ExecuteOutputAsync<PostTexts>(Token);

		Assert.Equal("t", texts.Title);
		Assert.Equal([1, 2], texts.Thumbnail);
		Assert.Equal('A', texts.Grade);
		OutputCommand command = c.Last!;
		Assert.Equal((DbType.String, -1), (command.Named("Title").DbType, command.Named("Title").Size));
		Assert.Equal((DbType.Binary, -1), (command.Named("Thumbnail").DbType, command.Named("Thumbnail").Size));
		Assert.Equal((DbType.StringFixedLength, 1), (command.Named("Grade").DbType, command.Named("Grade").Size));
	}

	[Fact]
	public static async Task ADecimal_TakesThePrecisionAndScaleItsTypeNameDeclares()
	{
		var c = new OutputConnection(Fill(("Total", 1234.56m)));

		Assert.Equal(1234.56m, (await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputAsync<OrderTotal>(Token)).Total);
		DbParameter total = c.Last!.Named("Total");
		Assert.Equal((DbType.Decimal, (byte)10, (byte)2), (total.DbType, total.Precision, total.Scale));

		Assert.Equal(1234.56m, (await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputAsync<OrderTotalNumeric>(Token)).Total);
		total = c.Last!.Named("Total");
		Assert.Equal(((byte)18, (byte)4), (total.Precision, total.Scale));
	}

	// ---- merging with an input -----------------------------------------------------

	[Fact]
	public static async Task AMemberWhoseParameterGotAValue_IsSentAsInputOutput_UnderTheNameAsWritten()
	{
		var c = new OutputConnection(command =>
		{
			DbParameter p = command.Named("@position");
			p.Value = (long)p.Value! + 10;
		});

		Cursor cursor = await c
			.StoredProcedure("dbo.Advance")
			.AddParam("@position", 5L)
			.ExecuteOutputAsync<Cursor>(Token);

		Assert.Equal(15, cursor.Position);
		DbParameter position = Assert.Single(c.Last!.All);
		Assert.Equal(ParameterDirection.InputOutput, position.Direction);
		Assert.Equal(DbType.Int64, position.DbType);
	}

	[Fact]
	public static async Task AnInputOutput_KeepsTheTypeTheCallerGave()
	{
		var c = new OutputConnection();

		await c
			.StoredProcedure("dbo.Advance")
			.AddParam("position", 5, DbType.Int32)
			.ExecuteOutputAsync<Cursor>(Token);

		DbParameter position = Assert.Single(c.Last!.All);
		Assert.Equal((ParameterDirection.InputOutput, DbType.Int32), (position.Direction, position.DbType));
	}

	[Fact]
	public static async Task AnInputOutput_FromADerivedName_Merges()
	{
		var c = new OutputConnection();
		const long position = 5;

		Cursor cursor = await c
			.StoredProcedure("dbo.Advance")
			.AddParam(position)
			.ExecuteOutputAsync<Cursor>(Token);

		// Never delivered, an InputOutput keeps the value sent: it cannot be told apart (documented).
		Assert.Equal(5, cursor.Position);
		Assert.Equal(ParameterDirection.InputOutput, Assert.Single(c.Last!.All).Direction);
	}

	[Fact]
	public static async Task AnInputOfAnotherName_StaysAnInput()
	{
		var c = new OutputConnection(Fill(("Position", 9L)));

		Cursor cursor = await c
			.StoredProcedure("dbo.Advance")
			.AddParam("step", 5)
			.ExecuteOutputAsync<Cursor>(Token);

		Assert.Equal(9, cursor.Position);
		Assert.Equal(ParameterDirection.Input, c.Last!.Named("step").Direction);
		Assert.Equal(ParameterDirection.Output, c.Last!.Named("Position").Direction);
	}

	// ---- names, order, the return code -------------------------------------------------

	[Fact]
	public static async Task AColumnName_IsTheParameterName()
	{
		var c = new OutputConnection(Fill(("@post_count", 3)));

		Assert.Equal(3, (await c.StoredProcedure("dbo.Count").ExecuteOutputAsync<Renamed>(Token)).Count);
		Assert.Equal("@post_count", Assert.Single(c.Last!.All).ParameterName);
	}

	[Fact]
	public static async Task AMemberWithAnOrdinal_IsRead()
	{
		var c = new OutputConnection(Fill(("Total", 9), ("Count", 2)));

		Assert.Equal(new Ordered(9, 2), await c.StoredProcedure("dbo.Count").ExecuteOutputAsync<Ordered>(Token));
	}

	// A pin, not a fix: orders 0 and 2 leave ordinal 1 with no member. The
	// output model reads as a row model does: the gap is not read, and the
	// map accepts the null label of the gap.
	[Fact]
	public static async Task AGapInTheOrdinals_BehavesAsInARowModel()
	{
		var c = new OutputConnection(Fill(("First", 1), ("Third", 3)));

		Assert.Equal(
			new Gapped(1, 3),
			await c.StoredProcedure("dbo.Count").ExecuteOutputAsync<Gapped>(Token));

		var row = new FakeExecuteReader(() => TypedReader.Create(
			[("First", typeof(int)), ("Between", typeof(int)), ("Third", typeof(int))],
			[1, 2, 3]));
		Assert.Equal(new Gapped(1, 3), Assert.Single(row.Map<Gapped>().ToList()));

		Func<object?[], Gapped> fromCells = RowMap<Gapped>.Default
			.ArrayMapper(["First", null!, "Third"]);
		Assert.Equal(new Gapped(1, 3), fromCells([1, null, 3]));
	}

	[Fact]
	public static async Task AReturnValueMember_ReadsTheReturnCode()
	{
		var c = new OutputConnection(Fill(("Count", 4), ("", 3)));

		Assert.Equal(new Touched(4, 3), await c.StoredProcedure("dbo.Touch").ExecuteOutputAsync<Touched>(Token));
		Assert.Contains(c.Last!.All, static p => p.Direction == ParameterDirection.ReturnValue);
	}

	[Fact]
	public static async Task TwoMembers_ThatResolveToOneParameter_Throw()
	{
		var c = new OutputConnection();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await c.StoredProcedure("dbo.Count").ExecuteOutputAsync<Twice>(Token));
		Assert.Contains("Twice.Total and Twice.Sum both resolve to the output parameter 'Total' of dbo.Count", ex.Message);
		Assert.Contains("Name each member's parameter with [Column(\"name\")]", ex.Message);
		Assert.Equal(0, c.Executed);
	}

	// ---- not delivered ---------------------------------------------------------------

	// A pure Output that is still CLR null when the call returns never arrived (as when a later statement's error is swallowed
	// while the response is read): never read as NULL.
	[Fact]
	public static async Task AnOutputThatNeverArrived_Throws_NeverReadsAsNull()
	{
		var c = new OutputConnection();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<NewPost>(Token));
		Assert.Contains("NewPost.Id has no value after dbo.AddPost ran: the output parameter 'Id' was not delivered", ex.Message);
		Assert.Contains(OutputRun.ReadToTheEnd, ex.Message);

		ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<int?>("Id", Token));
		Assert.Contains("The output parameter 'Id' has no value after dbo.AddPost ran", ex.Message);

		// A return code that never arrived is the same.
		c = new OutputConnection(Fill(("Count", 4)));
		ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await c.StoredProcedure("dbo.Touch").ExecuteOutputAsync<Touched>(Token));
		Assert.Contains("Touched.ReturnValue has no value after dbo.Touch ran: the return code was not delivered", ex.Message);

		// On a text command the message names the command text.
		c = new OutputConnection();
		ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await c.Command("set @Count = 1").ExecuteOutputAsync<NotMappedOnly>(Token));
		Assert.Contains($"NotMappedOnly.Count has no value after {OutputBinding.TextCommandName} ran", ex.Message);
	}

	// "Not delivered" is decided before any value is converted: the model is never half built from what did arrive.
	[Fact]
	public static async Task NotDelivered_WinsOverAConversionFailure()
	{
		// CreatedUtc, first in order, arrives as something a DateTime cannot read; Id, second, never arrives (CLR null).
		// Had the conversion run in member order, it would have thrown first.
		var c = new OutputConnection(Fill(("CreatedUtc", "not a date")));

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<CreatedThenId>(Token));
		Assert.Contains("CreatedThenId.Id has no value after dbo.AddPost ran: the output parameter 'Id' was not delivered", ex.Message);
	}

	// DateOnly goes as Date and TimeOnly as Time, nullable forms too, and is read back by RowMap's conversion.
	[Fact]
	public static async Task DateOnlyAndTimeOnly_AreSentAsDateAndTime_AndReadByTheRowConversion()
	{
		var c = new OutputConnection(Fill(("Day", new DateTime(2026, 12, 1)), ("Clock", new TimeSpan(12, 34, 56).Add(TimeSpan.FromTicks(1234567))), ("MaybeDay", DBNull.Value), ("MaybeClock", DBNull.Value)));

		DateAndTime model = await c.StoredProcedure("p").ExecuteOutputAsync<DateAndTime>(Token);

		Assert.Equal(new DateAndTime(new DateOnly(2026, 12, 1), new TimeOnly(12, 34, 56).Add(TimeSpan.FromTicks(1234567)), null, null), model);
		OutputCommand command = c.Last!;
		Assert.Equal(DbType.Date, command.Named("Day").DbType);
		Assert.Equal(DbType.Time, command.Named("Clock").DbType);
		Assert.Equal(DbType.Date, command.Named("MaybeDay").DbType);
		Assert.Equal(DbType.Time, command.Named("MaybeClock").DbType);

		c = new OutputConnection(Fill(("day", new DateTime(2026, 12, 1))));
		Assert.Equal(new DateOnly(2026, 12, 1), await c.StoredProcedure("p").ExecuteOutputAsync<DateOnly>("day", Token));
		Assert.Equal(DbType.Date, c.Last!.Named("day").DbType);
		c = new OutputConnection(Fill(("clock", new TimeSpan(1, 2, 3))));
		Assert.Equal(new TimeOnly(1, 2, 3), await c.StoredProcedure("p").ExecuteOutputAsync<TimeOnly?>("clock", Token));
		Assert.Equal(DbType.Time, c.Last!.Named("clock").DbType);
	}

	// The documented remedy for a legacy datetime: through SqlDateTime, the value of datetime2 an output gives (.0033333, .0066667)
	// is the value a row read gives (.003, .007).
	[Theory]
	[InlineData(0, 0)]
	[InlineData(33333, 3)]
	[InlineData(66667, 7)]
	[InlineData(9966667, 997)]
	public static void ASqlDateTime_GivesTheValueARowReadGives(int fractionTicks, int rowMilliseconds)
	{
		var output = new DateTime(2026, 12, 1, 12, 34, 56).AddTicks(fractionTicks);
		var row = new DateTime(2026, 12, 1, 12, 34, 56).AddMilliseconds(rowMilliseconds);

		Assert.Equal(row, new System.Data.SqlTypes.SqlDateTime(output).Value);
	}

	// The hint names a call that works for the type that reached it.
	[Fact]
	public static void APrecisionOnAModelType_PointsToTheModelForm_NotToTheNamedForm()
	{
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<NewPost>("id", 19, 4, Token).AsTask(),
			"Only a decimal output takes a precision and scale; NewPost needs none",
			"NewPost is a model; call ExecuteOutputAsync<NewPost>() without a name");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<nint>("code", 19, 4, Token).AsTask(),
			"IntPtr has no database type for an output");
	}
	[Fact]
	public static async Task NullIsNull_InANullableMember_AndAnErrorInANonNullableOne()
	{
		var c = new OutputConnection(Fill(("Id", DBNull.Value), ("CreatedUtc", DateTime.MinValue)));

		await Assert.ThrowsAsync<ValueMappingException>(async () => await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<NewPost>(Token));
		Assert.Null(await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<int?>("Id", Token));
		await Assert.ThrowsAsync<ValueMappingException>(async () => await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<int>("Id", Token));
	}

	// ---- what throws before anything runs ----------------------------------------------

	// Each message names the member, parameter or type, says what is wrong, and gives the fix: the phrases are asserted.
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	static void ThrowsAtTheCall<TException>(Func<OutputConnection, Task> call, params string[] phrases)
		where TException : Exception
	{
		var c = new OutputConnection();
		var ex = Assert.Throws<TException>(() => { _ = call(c); });
		foreach (string phrase in phrases) Assert.Contains(phrase, ex.Message);
		Assert.Null(c.Last);
	}

	[Fact]
	public static void AModelThatCannotBeRead_ThrowsAtTheCall()
	{
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<NoScale>(Token).AsTask(),
			"NoScale.Total is a decimal output without a declared precision and scale",
			"round its value to a whole number",
			"Add [Column(TypeName = \"decimal(p,s)\")] to NoScale.Total");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<BadScale>(Token).AsTask(),
			"BadScale.Total declares [Column(TypeName = \"decimal(10,12)\")], which is not decimal(p,s)",
			"Change it to the parameter's declared type");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<int>(Token).AsTask(),
			"ExecuteOutputAsync<Int32>() reads a model of output parameters, but Int32 is a single value",
			"Call ExecuteOutputAsync<Int32>(name)");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<string>(Token).AsTask(),
			"String is a single value",
			"Call ExecuteOutputAsync<String>(name)");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<NoMembers>(Token).AsTask(),
			"NoMembers has no member to read an output parameter into",
			"Give it a public settable property or a constructor parameter");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<WithChars>(Token).AsTask(),
			"WithChars.Code is Char[], which has no database type");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<TwoReturns>(Token).AsTask(),
			"TwoReturns.ReturnValue and TwoReturns.RETURNVALUE both read the return code",
			"Remove one, or give it [Column(\"name\")]");

		// The error is kept: a second call throws the same.
		ThrowsAtTheCall<InvalidOperationException>(c => c.StoredProcedure("p").ExecuteOutputAsync<NoScale>(Token).AsTask(), "NoScale.Total is a decimal");
	}

	[Fact]
	public static async Task ANotMappedMember_IsNotAnOutput()
	{
		var c = new OutputConnection(Fill(("Count", 2)));

		Assert.Equal(2, (await c.StoredProcedure("p").ExecuteOutputAsync<NotMappedOnly>(Token)).Count);
		Assert.Equal("Count", Assert.Single(c.Last!.All).ParameterName);
	}

	[Fact]
	public static void AReturnValueMember_OnATextCommand_ThrowsAtTheCall()
		=> ThrowsAtTheCall<InvalidOperationException>(
			c => c.Command("exec dbo.Touch @Count output").ExecuteOutputAsync<Touched>(Token).AsTask(),
			"Touched.ReturnValue reads a stored procedure's return code, but the command is not a stored procedure (it is Text)",
			"Set CommandType.StoredProcedure to call a procedure");

	[Fact]
	public static void TheNamedForm_TakesOneValueOfAType_ThatNeedsNoDeclaration()
	{
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<NewPost>("id", Token).AsTask(),
			"ExecuteOutputAsync<NewPost>(\"id\") reads one value, but NewPost is a model",
			"Call ExecuteOutputAsync<NewPost>() without a name");

		// A decimal needs its precision and scale: without them, the call throws and gives the two forms that take them.
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<decimal>("total", Token).AsTask(),
			"The output parameter 'total' is read as Decimal",
			"A decimal output needs its precision and scale, or the server rounds it to a whole number. Use ExecuteOutputAsync<decimal>(\"total\", 19, 4) or ExecuteOutputDecimalAsync(\"total\", 19, 4) with the column's precision and scale.");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<decimal?>("total", Token).AsTask(),
			"The output parameter 'total' is read as Decimal",
			"ExecuteOutputDecimalAsync(\"total\", 19, 4)");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<nint>("code", Token).AsTask(),
			"The output parameter 'code' is read as IntPtr, which has no database type",
			"Read it as a type that has one");
	}

	// The name is checked first in every named form: a model type with a null name binds to the named form.
	[Fact]
	public static void TheNamedForms_RequireAName_First()
	{
		const string required = "A parameter name is required, for example ExecuteOutputAsync<int>(\"total\").";
		ThrowsAtTheCall<ArgumentNullException>(c => c.StoredProcedure("p").ExecuteOutputAsync<int>(null!, Token).AsTask(), required);
		ThrowsAtTheCall<ArgumentNullException>(c => c.StoredProcedure("p").ExecuteOutputAsync<NewPost>(null!, Token).AsTask(), required);
		ThrowsAtTheCall<ArgumentException>(c => c.StoredProcedure("p").ExecuteOutputAsync<int>(" ", Token).AsTask(), required);
		ThrowsAtTheCall<ArgumentException>(c => c.StoredProcedure("p").ExecuteOutputAsync<int>("@", Token).AsTask(), required);
		ThrowsAtTheCall<ArgumentNullException>(c => c.StoredProcedure("p").ExecuteOutputAsync<decimal>(null!, 19, 4, Token).AsTask(), required);
		ThrowsAtTheCall<ArgumentException>(c => c.StoredProcedure("p").ExecuteOutputDecimalAsync("@", 19, 4, Token).AsTask(), required);
	}

	// A model cannot hold the return code: ExecuteReturnAsync<T> and a ReturnValue member of a model type throw at the call.
	[Fact]
	public static void TheReturnCode_IsOneInteger()
	{
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteReturnAsync<NewPost>(Token).AsTask(),
			"The return code is one integer, so NewPost cannot hold it. Use int (or int?, long, an enum), or a ReturnValue member on the output model.");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<ModelReturn>(Token).AsTask(),
			"ModelReturn.ReturnValue reads the return code, which is one integer, so NewPost cannot hold it. Change ModelReturn.ReturnValue to int");
	}

	[Fact]
	public static void ACanceledToken_ThrowsBeforeAnythingRuns()
	{
		using var canceled = new CancellationTokenSource();
		canceled.Cancel();
		ThrowsAtTheCall<OperationCanceledException>(c => c.StoredProcedure("p").ExecuteOutputAsync<NewPost>(canceled.Token).AsTask());
		ThrowsAtTheCall<OperationCanceledException>(c => c.StoredProcedure("p").UseCancellationToken(canceled.Token).ExecuteOutputAsync<int>("id").AsTask());
	}

	[Fact]
	public static async Task TheNamedForm_SendsTheNameAsGiven_AndConverts()
	{
		var c = new OutputConnection(Fill(("@id", 7)));

		Assert.Equal(7L, await c.StoredProcedure("dbo.AddPost").ExecuteOutputAsync<long>("@id", Token));
		DbParameter id = Assert.Single(c.Last!.All);
		Assert.Equal((ParameterDirection.Output, DbType.Int64), (id.Direction, id.DbType));

		// A value added under the same name makes it InputOutput.
		c = new OutputConnection();
		Assert.Equal(5, await c.StoredProcedure("dbo.AddPost").AddParam("id", 5).ExecuteOutputAsync<int>("@id", Token));
		Assert.Equal(ParameterDirection.InputOutput, Assert.Single(c.Last!.All).Direction);
	}

	// The decimal forms send the precision and scale they are given. ExecuteOutputDecimalAsync returns decimal?;
	// ExecuteOutputAsync<T> lets T decide NULL: null in a decimal?, an error in a decimal.
	[Fact]
	public static async Task TheDecimalForms_SendThePrecisionAndScale_AndTDecidesNull()
	{
		var c = new OutputConnection(Fill(("total", 12.3456m)));

		Assert.Equal(12.3456m, await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputAsync<decimal>("total", 19, 4, Token));
		DbParameter total = Assert.Single(c.Last!.All);
		Assert.Equal((ParameterDirection.Output, DbType.Decimal, (byte)19, (byte)4), (total.Direction, total.DbType, total.Precision, total.Scale));
		Assert.Equal(12.3456m, await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputDecimalAsync("total", 19, 4, Token));
		Assert.Equal(12.3456m, await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputAsync<decimal?>("total", 19, 4, Token));

		c = new OutputConnection(Fill(("total", DBNull.Value)));
		Assert.Null(await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputDecimalAsync("total", 38, 0, Token));
		Assert.Null(await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputAsync<decimal?>("total", 38, 0, Token));
		var ex = await Assert.ThrowsAsync<ValueMappingException>(async () => await c.StoredProcedure("dbo.OrderTotal").ExecuteOutputAsync<decimal>("total", 38, 0, Token));
		Assert.Contains("The decimal output parameter 'total' is NULL, which a decimal cannot hold", ex.Message);
		Assert.Contains("Read it as decimal?", ex.Message);

		// A value added under the same name makes it InputOutput.
		c = new OutputConnection();
		Assert.Equal(1.5m, await c.StoredProcedure("dbo.OrderTotal").AddParam("total", 1.5m).ExecuteOutputDecimalAsync("@total", 10, 2, Token));
		total = Assert.Single(c.Last!.All);
		Assert.Equal((ParameterDirection.InputOutput, (byte)10, (byte)2), (total.Direction, total.Precision, total.Scale));
	}

	[Fact]
	public static void TheDecimalForms_RefuseAPrecisionOrScaleOutOfRange_OrAnotherType_AtTheCall()
	{
		ThrowsAtTheCall<ArgumentOutOfRangeException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<decimal>("total", 0, 0, Token).AsTask(),
			"The precision of the decimal output parameter 'total' is 0, but it must be from 1 to 38",
			"For decimal(19,4), pass ExecuteOutputAsync<decimal>(\"total\", 19, 4)");
		ThrowsAtTheCall<ArgumentOutOfRangeException>(
			c => c.StoredProcedure("p").ExecuteOutputDecimalAsync("total", 39, 2, Token).AsTask(),
			"is 39, but it must be from 1 to 38");
		ThrowsAtTheCall<ArgumentOutOfRangeException>(
			c => c.StoredProcedure("p").ExecuteOutputDecimalAsync("total", 10, 12, Token).AsTask(),
			"The scale of the decimal output parameter 'total' is 12, more than its precision of 10",
			"For decimal(19,4), pass ExecuteOutputAsync<decimal>(\"total\", 19, 4)");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<int>("count", 19, 4, Token).AsTask(),
			"Only a decimal output takes a precision and scale; Int32 needs none. Use ExecuteOutputAsync<Int32>(\"count\").");
		ThrowsAtTheCall<InvalidOperationException>(
			c => c.StoredProcedure("p").ExecuteOutputAsync<DateTime>("created", 19, 4, Token).AsTask(),
			"Only a decimal output takes a precision and scale; DateTime needs none");
	}

	// SQLite refuses any direction but Input on the setter (P10): its own exception, while the call is built.
	[Fact]
	public static async Task SQLite_RefusesAnOutput_WithItsOwnError()
	{
		await using var c = new Microsoft.Data.Sqlite.SqliteConnection("Data Source=:memory:");
		await c.OpenAsync(Token);

		await Assert.ThrowsAsync<ArgumentException>(async () => await c.Command("select @Count").ExecuteOutputAsync<NotMappedOnly>(Token));
	}

	// One command can run on several threads at once: each call has its own output parameters.
	[Fact]
	public static async Task ConcurrentCalls_OnOneCommand_EachReadTheirOwn()
	{
		int next = 0;
		var c = new OutputConnection(command => command.Named("Id").Value = Interlocked.Increment(ref next));
		var factory = new DbConnectionFactory<OutputConnection>(() => c);
		ExpressiveDbCommand command = factory.StoredProcedure("dbo.Next");

		int[] ids = await Task.WhenAll(Enumerable.Range(0, 64).Select(_ => Task.Run(async () => await command.ExecuteOutputAsync<int>("Id", Token), Token)));

		Assert.Equal(Enumerable.Range(1, 64), ids.Order());
	}
}
