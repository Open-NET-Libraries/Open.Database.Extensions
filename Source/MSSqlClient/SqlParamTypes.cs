using System.Collections.Frozen;
using System.Data.Common;
using System.Globalization;

namespace Open.Database.Extensions;

// The SQL Server side of Core's hook (Source/Core/ProviderParamType.cs), which this package derives from through InternalsVisibleTo.

/// <summary><see cref="SqlDbType"/> on a parameter, and what stands for it on a parameter that is not a <see cref="SqlParameter"/>.</summary>
sealed class SqlParamTypes : ProviderParamType<SqlDbType>
{
	public static readonly SqlParamTypes Instance = new();

	// The DATA_TYPE of the ProcedureParameters collection. A name that is not here is left to the value, as without this package.
	public static readonly FrozenDictionary<string, SqlDbType> DeclaredTypes = new Dictionary<string, SqlDbType>
	{
		["bigint"] = SqlDbType.BigInt,
		["binary"] = SqlDbType.Binary,
		["bit"] = SqlDbType.Bit,
		["char"] = SqlDbType.Char,
		["date"] = SqlDbType.Date,
		["datetime"] = SqlDbType.DateTime,
		["datetime2"] = SqlDbType.DateTime2,
		["datetimeoffset"] = SqlDbType.DateTimeOffset,
		["decimal"] = SqlDbType.Decimal,
		["float"] = SqlDbType.Float,
		["image"] = SqlDbType.Image,
		["int"] = SqlDbType.Int,
		["money"] = SqlDbType.Money,
		["nchar"] = SqlDbType.NChar,
		["ntext"] = SqlDbType.NText,
		["numeric"] = SqlDbType.Decimal,
		["nvarchar"] = SqlDbType.NVarChar,
		["real"] = SqlDbType.Real,
		["smalldatetime"] = SqlDbType.SmallDateTime,
		["smallint"] = SqlDbType.SmallInt,
		["smallmoney"] = SqlDbType.SmallMoney,
		["text"] = SqlDbType.Text,
		["time"] = SqlDbType.Time,
		["timestamp"] = SqlDbType.Timestamp,
		["tinyint"] = SqlDbType.TinyInt,
		["uniqueidentifier"] = SqlDbType.UniqueIdentifier,
		["varbinary"] = SqlDbType.VarBinary,
		["varchar"] = SqlDbType.VarChar,
		["xml"] = SqlDbType.Xml,
	}.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

	SqlParamTypes()
	{
	}

	// A size comes with text and binary (characters for the n-types, bytes for the others, -1 for max), and everything else
	// is its type alone. A decimal too: SqlClient would check a value against a precision and scale itself, refusing one the
	// database rounds (a scale of 0) or one a procedure widened since the read now takes.
	public override bool TryReadDeclared(DataRow parameter, out ParamSpec declared, out string declaredAs)
	{
		if (Value(parameter, "DATA_TYPE") is not string name || !DeclaredTypes.TryGetValue(name, out SqlDbType type))
		{
			declared = default;
			declaredAs = string.Empty;
			return false;
		}

		if (type is SqlDbType.VarChar or SqlDbType.NVarChar or SqlDbType.Char or SqlDbType.NChar or SqlDbType.VarBinary or SqlDbType.Binary
			&& Number(parameter, "CHARACTER_MAXIMUM_LENGTH") is { } size and >= -1)
		{
			declared = Spec(type, size);
			declaredAs = size == -1 ? $"{name}(max)" : $"{name}({size})";
		}
		else
		{
			declared = Spec(type);
			declaredAs = name;
		}

		return true;
	}

	// A timeout, a deadlock victim and a lock request timeout.
	public override bool SaysNothingAboutParameters(DbException failure)
		=> failure is SqlException { Number: -2 or 1205 or 1222 };

	static object? Value(DataRow row, string column)
		=> row.Table.Columns.Contains(column) && row[column] is { } value and not DBNull
			? value
			: null;

	static int? Number(DataRow row, string column)
		=> Value(row, column) is IConvertible value
			? value.ToInt32(CultureInfo.InvariantCulture)
			: null;

	public override Type ConnectionType => typeof(SqlConnection);

	public override string Provider => "Microsoft.Data.SqlClient";

	protected override int Store(SqlDbType type) => (int)type;

	protected override SqlDbType Load(int type) => (SqlDbType)type;

	protected override bool TryApply(DbParameter parameter, SqlDbType type)
	{
		if (parameter is not SqlParameter sql) return false;

		sql.SqlDbType = type;
		return true;
	}

	// SqlClient's own pairing for the types that have a DbType, the nearest one for seven more; Structured, Udt, Json and Vector have none.
	protected override DbType? Equivalent(SqlDbType type)
		=> type switch
		{
			SqlDbType.BigInt => DbType.Int64,
			SqlDbType.Binary or SqlDbType.Image or SqlDbType.Timestamp or SqlDbType.VarBinary => DbType.Binary,
			SqlDbType.Bit => DbType.Boolean,
			SqlDbType.Char => DbType.AnsiStringFixedLength,
			SqlDbType.Date => DbType.Date,
			SqlDbType.DateTime or SqlDbType.SmallDateTime => DbType.DateTime,
			SqlDbType.DateTime2 => DbType.DateTime2,
			SqlDbType.DateTimeOffset => DbType.DateTimeOffset,
			SqlDbType.Decimal => DbType.Decimal,
			SqlDbType.Float => DbType.Double,
			SqlDbType.Int => DbType.Int32,
			SqlDbType.Money or SqlDbType.SmallMoney => DbType.Currency,
			SqlDbType.NChar => DbType.StringFixedLength,
			SqlDbType.NText or SqlDbType.NVarChar => DbType.String,
			SqlDbType.Real => DbType.Single,
			SqlDbType.SmallInt => DbType.Int16,
			SqlDbType.Text or SqlDbType.VarChar => DbType.AnsiString,
			SqlDbType.Time => DbType.Time,
			SqlDbType.TinyInt => DbType.Byte,
			SqlDbType.UniqueIdentifier => DbType.Guid,
			SqlDbType.Variant => DbType.Object,
			SqlDbType.Xml => DbType.Xml,
			_ => null,
		};
}
