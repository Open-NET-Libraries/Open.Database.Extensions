extern alias mssql;

using System.Collections.Frozen;
using SqlConnection = Microsoft.Data.SqlClient.SqlConnection;
using SqlParamTypes = mssql::Open.Database.Extensions.SqlParamTypes;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The SQL Server package's reading of one row of the ProcedureParameters collection (design 4.2).
[ExcludeFromCodeCoverage]
public static class ParamTypeProcedureSqlServerTests
{
	public static TheoryData<string, SqlDbType> Names()
		=> new()
		{
			{ "bigint", SqlDbType.BigInt },
			{ "binary", SqlDbType.Binary },
			{ "bit", SqlDbType.Bit },
			{ "char", SqlDbType.Char },
			{ "date", SqlDbType.Date },
			{ "datetime", SqlDbType.DateTime },
			{ "datetime2", SqlDbType.DateTime2 },
			{ "datetimeoffset", SqlDbType.DateTimeOffset },
			{ "decimal", SqlDbType.Decimal },
			{ "float", SqlDbType.Float },
			{ "image", SqlDbType.Image },
			{ "int", SqlDbType.Int },
			{ "money", SqlDbType.Money },
			{ "nchar", SqlDbType.NChar },
			{ "ntext", SqlDbType.NText },
			{ "numeric", SqlDbType.Decimal },
			{ "nvarchar", SqlDbType.NVarChar },
			{ "real", SqlDbType.Real },
			{ "smalldatetime", SqlDbType.SmallDateTime },
			{ "smallint", SqlDbType.SmallInt },
			{ "smallmoney", SqlDbType.SmallMoney },
			{ "text", SqlDbType.Text },
			{ "time", SqlDbType.Time },
			{ "timestamp", SqlDbType.Timestamp },
			{ "tinyint", SqlDbType.TinyInt },
			{ "uniqueidentifier", SqlDbType.UniqueIdentifier },
			{ "varbinary", SqlDbType.VarBinary },
			{ "varchar", SqlDbType.VarChar },
			{ "xml", SqlDbType.Xml },
		};

	static DataRow Row(
		object? dataType,
		object? size = null,
		object? precision = null,
		object? scale = null)
	{
		var table = new DataTable();
		table.Columns.Add("DATA_TYPE", typeof(object));
		table.Columns.Add("CHARACTER_MAXIMUM_LENGTH", typeof(object));
		table.Columns.Add("NUMERIC_PRECISION", typeof(object));
		table.Columns.Add("NUMERIC_SCALE", typeof(object));
		return table.Rows.Add(
			dataType ?? DBNull.Value, size ?? DBNull.Value,
			precision ?? DBNull.Value, scale ?? DBNull.Value);
	}

	static (SqlDbType Type, int Size, byte? Precision, byte? Scale, string As) Read(DataRow row)
	{
		Assert.True(SqlParamTypes.Instance.TryReadDeclared(row, out ParamSpec spec, out string declaredAs));
		Assert.Same(SqlParamTypes.Instance, spec.Provider);
		return ((SqlDbType)spec.Type, spec.Size, spec.Precision, spec.Scale, declaredAs);
	}

	[Fact]
	public static void TheNameTableIsFrozenAndIgnoresCase()
	{
		FrozenDictionary<string, SqlDbType> names = SqlParamTypes.DeclaredTypes;

		Assert.Same(StringComparer.OrdinalIgnoreCase, names.Comparer);
		Assert.Equal(Names().Count, names.Count);
		Assert.Equal(typeof(SqlConnection), SqlParamTypes.Instance.ConnectionType);
	}

	[Theory]
	[MemberData(nameof(Names))]
	public static void EveryNameGivesItsType_InAnyCase(string name, SqlDbType type)
	{
		Assert.Equal(type, SqlParamTypes.DeclaredTypes[name]);
		Assert.Equal(type, Read(Row(name)).Type);
		Assert.Equal(type, Read(Row(name.ToUpperInvariant())).Type);
	}

	[Theory]
	[InlineData("varchar", 32, "varchar(32)")]
	[InlineData("nvarchar", 128, "nvarchar(128)")] // also what sysname reports
	[InlineData("char", 1, "char(1)")]
	[InlineData("nchar", 4, "nchar(4)")]
	[InlineData("varbinary", 50, "varbinary(50)")]
	[InlineData("binary", 8, "binary(8)")]
	[InlineData("varchar", -1, "varchar(max)")]
	[InlineData("nvarchar", -1, "nvarchar(max)")]
	[InlineData("varbinary", -1, "varbinary(max)")]
	public static void TextAndBinaryGiveTheSizeAsReported(string name, int size, string declaredAs)
	{
		var read = Read(Row(name, size, precision: 9, scale: 2));

		Assert.Equal(size, read.Size);
		Assert.Null(read.Precision);
		Assert.Null(read.Scale);
		Assert.Equal(declaredAs, read.As);
	}

	[Theory]
	[InlineData("text")]
	[InlineData("ntext")]
	[InlineData("image")]
	[InlineData("timestamp")]
	[InlineData("xml")]
	[InlineData("int")]
	[InlineData("datetime2")]
	[InlineData("money")]
	[InlineData("decimal")] // no precision or scale: the database rounds to what the procedure declares
	[InlineData("numeric")]
	public static void EveryOtherTypeIsItsTypeAlone(string name)
	{
		var read = Read(Row(name, size: 16, precision: 9, scale: 3));

		Assert.Equal(0, read.Size);
		Assert.Null(read.Precision);
		Assert.Null(read.Scale);
		Assert.Equal(name, read.As);
	}

	[Theory]
	[InlineData("decimal", 18, 4)]
	[InlineData("numeric", 10, 0)]
	[InlineData("decimal", 38, 38)]
	public static void ADecimalGivesNoPrecisionOrScale(string name, int precision, int scale)
	{
		// The collection reports the precision as a byte and the scale as an int.
		var read = Read(Row(name, precision: (byte)precision, scale: scale));

		Assert.Equal(SqlDbType.Decimal, read.Type);
		Assert.Null(read.Precision);
		Assert.Null(read.Scale);
		Assert.Equal(0, read.Size);
		Assert.Equal(name, read.As);
	}

	[Fact]
	public static void TextWithoutItsSizeIsItsTypeAlone()
	{
		var text = Read(Row("varchar"));

		Assert.Equal(0, text.Size);
		Assert.Equal("varchar", text.As);
	}

	[Theory]
	[InlineData("sql_variant")]
	[InlineData("hierarchyid")]
	[InlineData("geography")]
	[InlineData("geometry")]
	[InlineData("json")]
	[InlineData("vector")]
	[InlineData("MyTableType")]
	[InlineData("")]
	[InlineData(null)]
	public static void AnyOtherNameTellsNothing(string? name)
		=> Assert.False(SqlParamTypes.Instance.TryReadDeclared(Row(name), out _, out _));

	[Fact]
	public static void ATableWithoutTheTypeColumnTellsNothing()
	{
		var table = new DataTable();
		table.Columns.Add("PARAMETER_NAME", typeof(string));

		Assert.False(SqlParamTypes.Instance.TryReadDeclared(table.Rows.Add("@data"), out _, out _));
	}
}
