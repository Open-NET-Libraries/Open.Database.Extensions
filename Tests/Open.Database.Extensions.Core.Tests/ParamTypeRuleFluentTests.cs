extern alias mssql;

using Microsoft.Data.SqlClient;
using Expressive = mssql::Open.Database.Extensions.ExpressiveSqlCommand;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The typed AddParam, AddParamIf and Param of the fluent commands: ExpressiveCommand (IDbCommand), ExpressiveDbCommand and
// ExpressiveSqlCommand.
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleFluentTests
{
	sealed class Factory : IDbConnectionFactory
	{
		public IDbConnection Create() => throw new NotSupportedException();
	}

	static ExpressiveCommand NewCommand()
		=> new(new Factory(), CommandType.Text, "select 1");

	// A parameter that is an IDbDataParameter and not a DbParameter (design 9.2 item 14).
	sealed class BareParameter : IDbDataParameter
	{
		public DbType DbType { get; set; }
		public ParameterDirection Direction { get; set; }
		public bool IsNullable => true;
		[AllowNull]
		public string ParameterName { get; set; } = "";
		[AllowNull]
		public string SourceColumn { get; set; } = "";
		public DataRowVersion SourceVersion { get; set; }
		public object? Value { get; set; }
		public byte Precision { get; set; }
		public byte Scale { get; set; }
		public int Size { get; set; }
	}

	sealed class BareProbe : ExpressiveCommand
	{
		public BareProbe() : base(new Factory(), CommandType.Text, "select 1") { }

		public List<BareParameter> Build()
		{
			var made = new List<BareParameter>();
			IDbCommand command = Substitute.For<IDbCommand>();
			command.CreateParameter().Returns(_ =>
			{
				var parameter = new BareParameter();
				made.Add(parameter);
				return parameter;
			});
			AddParams(command);
			return made;
		}
	}

	sealed class SqlProbe(SqlConnection connection) : Expressive(connection, CommandType.Text, "select 1")
	{
		public SqlParameter[] Build()
		{
			using var command = new SqlCommand();
			AddParams(command);
			return [.. command.Parameters.Cast<SqlParameter>()];
		}
	}

	static SqlConnection Unopened()
		=> new("Server=.;Integrated Security=true;Encrypt=False");

	static void Facts(IDbDataParameter p, int size, byte precision, byte scale)
	{
		Assert.Equal(size, p.Size);
		Assert.Equal(precision, p.Precision);
		Assert.Equal(scale, p.Scale);
	}

	[Fact]
	public static void ExpressiveCommand_SetsAllFourOnAParameterThatIsNotADbParameter()
	{
		var probe = new BareProbe();
		probe.AddParam("s", "abc", DbType.AnsiString, 32)
			.AddParam("d", 1m, DbType.Decimal, precision: 18, scale: 4)
			.AddParam("m", "abc", DbType.String, -1)
			.AddParam("n", null, DbType.AnsiString, 8);

		List<BareParameter> sent = probe.Build();

		Assert.Equal(DbType.AnsiString, sent[0].DbType);
		Facts(sent[0], 32, 0, 0);
		Assert.Equal(DbType.Decimal, sent[1].DbType);
		Facts(sent[1], 0, 18, 4);
		Facts(sent[2], -1, 0, 0);
		Assert.Equal(DBNull.Value, sent[3].Value);
		Facts(sent[3], 8, 0, 0);
	}

	[Fact]
	public static void ExpressiveDbCommand_SendsTheFacts()
	{
		using var c = new ParamTypeRuleConnection();

		c.Command("update t set a = @s")
			.AddParam("s", "abc", DbType.AnsiString, 32)
			.AddParamIf(true, "p", "abc", DbType.String, -1)
			.AddParamIf(false, "no", "abc", DbType.String, 1)
			.AddParam("plain", "abc", DbType.String)
			.ExecuteNonQuery();

		Assert.Equal(3, c.Parameters.Count);
		Assert.Equal(DbType.AnsiString, c.Recorded("s").GivenType);
		Assert.Equal(32, c.Recorded("s").GivenSize);
		Assert.Equal(-1, c.Recorded("p").GivenSize);
		Assert.Null(c.Recorded("plain").GivenSize);
		Assert.Null(c.Recorded("plain").GivenPrecision);
		Assert.Null(c.Recorded("plain").GivenScale);
	}

	// A provider's parameter overrides DbParameter's virtual Precision and Scale. DbParameter implements IDbDataParameter's apart
	// from them, so a value written through the interface never reaches such a provider (see OutputWire.Apply).
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static void PrecisionAndScale_ReachADbParameter(bool throughIDbConnection)
	{
		using var c = new ParamTypeRuleConnection();

		if (throughIDbConnection)
		{
			((IDbConnection)c).Command("update t set a = @d")
				.AddParam("d", 1m, DbType.Decimal, precision: 18, scale: 4)
				.ExecuteNonQuery();
		}
		else
		{
			c.Command("update t set a = @d")
				.AddParam("d", 1m, DbType.Decimal, precision: 18, scale: 4)
				.ExecuteNonQuery();
		}

		Assert.Equal((byte)18, c.Recorded("d").GivenPrecision);
		Assert.Equal((byte)4, c.Recorded("d").GivenScale);
	}

	// Such a parameter has the interface's setters alone.
	[Fact]
	public static void SizePrecisionAndScale_ReachAParameterThatIsNotADbParameter()
	{
		var parameter = new InterfaceParameter();

		new ExpressiveCommand.Param("d", 1m, DbType.Decimal, 9, 18, 4).ApplyFacets(parameter);

		Assert.Equal(9, parameter.Size);
		Assert.Equal((byte)18, parameter.Precision);
		Assert.Equal((byte)4, parameter.Scale);
	}

	sealed class InterfaceParameter : IDbDataParameter
	{
		public byte Precision { get; set; }
		public byte Scale { get; set; }
		public int Size { get; set; }
		public DbType DbType { get; set; }
		public ParameterDirection Direction { get; set; }
		public bool IsNullable => true;
		[AllowNull]
		public string ParameterName { get; set; } = "";
		[AllowNull]
		public string SourceColumn { get; set; } = "";
		public DataRowVersion SourceVersion { get; set; }
		public object? Value { get; set; }
	}

	[Fact]
	public static void ExpressiveSqlCommand_SetsTheSqlDbTypeAndTheFacts()
	{
		using SqlConnection connection = Unopened();
		var probe = new SqlProbe(connection);
		probe.AddParam("s", "abc", SqlDbType.VarChar, 32)
			.AddParam("d", 1m, SqlDbType.Decimal, precision: 18, scale: 4)
			.AddParamIf(true, "m", "abc", SqlDbType.NVarChar, -1)
			.AddParamIf(false, "no", "abc", SqlDbType.NVarChar, 1)
			.AddParam("r", new object(), SqlDbType.Structured);

		SqlParameter[] sent = probe.Build();

		Assert.Equal(4, sent.Length);
		Assert.Equal(SqlDbType.VarChar, sent[0].SqlDbType);
		Assert.Equal(32, sent[0].Size);
		Assert.Equal(SqlDbType.Decimal, sent[1].SqlDbType);
		Assert.Equal(18, sent[1].Precision);
		Assert.Equal(4, sent[1].Scale);
		Assert.Equal(SqlDbType.NVarChar, sent[2].SqlDbType);
		Assert.Equal(-1, sent[2].Size);
		Assert.Equal(SqlDbType.Structured, sent[3].SqlDbType);
	}

	[Theory]
	[InlineData("string")]
	[InlineData("char[]")]
	[InlineData("byte[]")]
	public static void ALongerValue_ThrowsOnTheLineOnEveryForm(string kind)
	{
		object value = kind switch
		{
			"string" => "abcde",
			"char[]" => "abcde".ToCharArray(),
			_ => new byte[5],
		};
		bool binary = kind == "byte[]";
		using SqlConnection connection = Unopened();
		Action[] adds =
		[
			() => NewCommand().AddParam("v", value, DbType.String, 4),
			() => NewCommand().AddParamIf(true, "v", value, DbType.String, 4),
			() => new SqlProbe(connection).AddParam("v", value, SqlDbType.VarChar, 4),
			() => new SqlProbe(connection).AddParamIf(true, "v", value, SqlDbType.VarChar, 4),
			() => _ = new ExpressiveCommand.Param("v", value, DbType.String, 4),
		];

		foreach (Action add in adds)
		{
			ParamException ex = Assert.Throws<ParamException>(add);

			Assert.Equal(ParamTypeMessages.LongerThanCallSize("v", 5, 4, binary), ex.Message);
			Assert.Equal("v", ex.ParameterName);
			Assert.Equal(4, ex.Size);
			Assert.Equal(5, ex.Length);
		}

		// Equal length, max and no size pass.
		Assert.Single(NewCommand().AddParam("v", value, DbType.String, 5).Params);
		Assert.Single(NewCommand().AddParam("v", value, DbType.String, -1).Params);
		Assert.Single(NewCommand().AddParam("v", value, DbType.String, 0).Params);
	}

	[Fact]
	public static void ASizeBelowMinusOne_ThrowsOnEveryForm()
	{
		Action[] adds =
		[
			() => NewCommand().AddParam("v", "a", DbType.String, -2),
			() => NewCommand().AddParamIf(true, "v", "a", DbType.String, -2),
			() => _ = new ExpressiveCommand.Param("v", "a", DbType.String, -2),
		];

		foreach (Action add in adds)
		{
			ArgumentOutOfRangeException ex = Assert.Throws<ArgumentOutOfRangeException>("size", add);
			Assert.StartsWith(ParamTypeMessages.SizeBelowMax, ex.Message);
		}
	}

	[Fact]
	public static void ASkippedAddParamIf_AddsNothing()
		=> Assert.Empty(NewCommand().AddParamIf(false, "v", "abcde", DbType.String, 4).Params);

	[Fact]
	public static void Param_ReportsSizePrecisionAndScale()
	{
		var full = new ExpressiveCommand.Param("v", 1m, DbType.Decimal, 3, 18, 0);
		var none = new ExpressiveCommand.Param("v", 1m, DbType.Decimal);
		var precision = new ExpressiveCommand.Param("v", 1m, DbType.Decimal, 0, precision: 7);

		Assert.Equal(3, full.Size);
		Assert.Equal((byte)18, full.Precision);
		Assert.Equal((byte)0, full.Scale);
		Assert.Equal(0, none.Size);
		Assert.Null(none.Precision);
		Assert.Null(none.Scale);
		Assert.Equal((byte)7, precision.Precision);
		Assert.Null(precision.Scale);
		Assert.Equal(DbType.Decimal, full.Type);
	}

	[Fact]
	public static void Param_EqualityAndTextIncludeTheNewFacts()
	{
		var one = new ExpressiveCommand.Param("v", "a", DbType.String, 8);

		Assert.Equal(one, new ExpressiveCommand.Param("v", "a", DbType.String, 8));
		Assert.NotEqual(one, new ExpressiveCommand.Param("v", "a", DbType.String, 9));
		Assert.NotEqual(one, new ExpressiveCommand.Param("v", "a", DbType.String));
		Assert.NotEqual(
			new ExpressiveCommand.Param("v", 1m, DbType.Decimal, 0, scale: 0),
			new ExpressiveCommand.Param("v", 1m, DbType.Decimal));
		Assert.Contains("Size = 8", one.ToString());
	}
}
