extern alias mssql;

using Microsoft.Data.SqlClient;
using mssql::Open.Database.Extensions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// SqlDbType on SqlClient's parameter (set as it is) and on any other parameter (the exact or nearest DbType; four have none).
// No server: a SqlParameter needs none.
[ExcludeFromCodeCoverage]
public static class ParamTypeRuleSqlTypeTests
{
	const string Sql = "update t set a = @Rows";

	static readonly DbNonQuery Plain = DbNonQuery.Text(Sql);

	// The seven that have no DbType of their own (design 2.5).
	static readonly Dictionary<SqlDbType, DbType> Nearest = new()
	{
		[SqlDbType.Binary] = DbType.Binary,
		[SqlDbType.Image] = DbType.Binary,
		[SqlDbType.Timestamp] = DbType.Binary,
		[SqlDbType.NText] = DbType.String,
		[SqlDbType.Text] = DbType.AnsiString,
		[SqlDbType.SmallDateTime] = DbType.DateTime,
		[SqlDbType.SmallMoney] = DbType.Currency,
	};

	// Json and Vector are newer than the enum of some builds, so they are told by name.
	static readonly string[] Refused = ["Structured", "Udt", "Json", "Vector"];

	static SqlDbType[] AllTypes
		=> Enum.GetValues<SqlDbType>();

	static SqlDbType[] Translated
		=> [.. AllTypes.Where(t => !Refused.Contains(t.ToString()))];

	[Fact]
	public static void OnASqlParameter_EveryTypeIsSetAsItIs()
	{
		using var c = new ParamTypeRuleConnection(sqlParameters: true);
		foreach (SqlDbType type in AllTypes)
		{
			// What SqlClient itself reports after the same two writes.
			SqlDbType expected = new SqlParameter { Value = DBNull.Value, SqlDbType = type }.SqlDbType;

			Plain.Using(c).AddParam("Rows", (object?)null, type).Run();
			Assert.True(expected == c.Sql("Rows").SqlDbType, $"{type} on the call: {c.Sql("Rows").SqlDbType}.");

			Plain.ParamType("Rows", type).Using(c).AddParam("Rows", (object?)null).Run();
			Assert.True(expected == c.Sql("Rows").SqlDbType, $"{type} on the definition: {c.Sql("Rows").SqlDbType}.");
		}
	}

	[Fact]
	public static void OnAForeignParameter_TheTranslatedTypesAreTheExactOrNearestDbType()
	{
		Assert.Equal(29, Translated.Length);
		using var c = new ParamTypeRuleConnection();
		var exact = 0;
		foreach (SqlDbType type in Translated)
		{
			DbType expected;
			if (Nearest.TryGetValue(type, out DbType near))
			{
				expected = near;
			}
			else
			{
				// SqlClient's own pairing.
				expected = new SqlParameter { SqlDbType = type }.DbType;
				exact++;
			}

			Plain.Using(c).AddParam("Rows", (object?)null, type).Run();
			Assert.True(expected == c.Recorded("Rows").GivenType, $"{type}: {c.Recorded("Rows").GivenType}, not {expected}.");

			Plain.ParamType("Rows", type).Using(c).AddParam("Rows", (object?)null).Run();
			Assert.Equal(expected, c.Recorded("Rows").GivenType);
		}

		Assert.Equal(22, exact);
	}

	[Fact]
	public static void OnAForeignParameter_TheRefusedTypesThrowWhenTheQueryIsBuilt()
	{
		SqlDbType[] refused = [.. AllTypes.Where(t => Refused.Contains(t.ToString()))];
		Assert.Contains(SqlDbType.Structured, refused);
		Assert.Contains(SqlDbType.Udt, refused);

		foreach (SqlDbType type in refused)
		{
			using var c = new ParamTypeRuleConnection();
			var onCall = Plain.Using(c).AddParam("Rows", new object(), type);
			var onDefinition = Plain.ParamType("Rows", type).Using(c).AddParam("Rows", new object());
			object model = new { Rows = new object() };
			var members = Plain.ParamType("Rows", type).Using(c);

			foreach (Action run in new Action[]
			{
				() => onCall.Run(),
				() => onDefinition.Run(),
				() => members.AddParams(model).Run(),
			})
			{
				ParamException ex = Assert.Throws<ParamException>(run);

				Assert.Equal("@Rows", ex.ParameterName);
				Assert.Null(ex.Size);
				Assert.Null(ex.Length);
				Assert.Equal(
					ParamTypeMessages.NoDbType(
						"@Rows", Sql, $"SqlDbType.{type}", "Microsoft.Data.SqlClient",
						typeof(ParamTypeRuleParameter), typeof(SqlConnection)),
					ex.Message);
			}

			Assert.Equal(0, c.Executed);
		}
	}

	[Fact]
	public static void TheRefusalMessage_SaysWhatToDo_AndTheDelegateInPlaceOfTheTypeWorks()
	{
		using var c = new ParamTypeRuleConnection();

		string message = Assert.Throws<ParamException>(
			() => Plain.Using(c).AddParam("Rows", new object(), SqlDbType.Structured).Run()).Message;

		Assert.Equal(
			$"Parameter '@Rows' of '{Sql}' was given SqlDbType.Structured, a Microsoft.Data.SqlClient type with no System.Data.DbType equivalent, "
			+ $"but the command creates {typeof(ParamTypeRuleParameter)}. Run this query on a SqlConnection that is not wrapped, "
			+ "or set the type with ParamType(\"Rows\", parameter => ...) on the definition in place of SqlDbType.Structured.",
			message);

		// The fix the message names: the delegate in place of the type.
		Plain.ParamType("Rows", p => p.DbType = DbType.Object).Using(c).AddParam("Rows", new object()).Run();
		Assert.Equal(DbType.Object, c.Recorded("Rows").GivenType);
	}

	[Theory]
	[InlineData(SqlDbType.VarChar, "abcde", false)]
	[InlineData(SqlDbType.Text, "abcde", false)]
	[InlineData(SqlDbType.Structured, "abcde", false)]
	public static void ASizeStatedWithASqlDbType_IsCheckedLikeAnyOther(SqlDbType type, string value, bool binary)
	{
		using var c = new ParamTypeRuleConnection(sqlParameters: true);

		ParamException onCall = Assert.Throws<ParamException>(() => Plain.Using(c).AddParam("Rows", value, type, 4));
		ParamException onDefinition = Assert.Throws<ParamException>(
			() => Plain.ParamType("Rows", type, 4).Using(c).AddParam("Rows", value).Run());

		Assert.Equal(ParamTypeMessages.LongerThanCallSize("Rows", value.Length, 4, binary), onCall.Message);
		Assert.Equal(ParamTypeMessages.LongerThanDeclaredSize("@Rows", Sql, value.Length, 4, binary), onDefinition.Message);
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static void SizePrecisionAndScale_GoOnTheSqlParameterFromTheDefinition()
	{
		using var c = new ParamTypeRuleConnection(sqlParameters: true);

		Plain.ParamType("Rows", SqlDbType.Decimal, precision: 12, scale: 3).Using(c).AddParam("Rows", 1m).Run();

		Assert.Equal(SqlDbType.Decimal, c.Sql("Rows").SqlDbType);
		Assert.Equal(12, c.Sql("Rows").Precision);
		Assert.Equal(3, c.Sql("Rows").Scale);

		Plain.ParamType("Rows", SqlDbType.VarChar, -1).Using(c).AddParam("Rows", new string('x', 9_000)).Run();

		Assert.Equal(SqlDbType.VarChar, c.Sql("Rows").SqlDbType);
		Assert.Equal(-1, c.Sql("Rows").Size);
	}

	[Fact]
	public static void ANullWithASqlDbType_IsSentAsThatType()
	{
		using var c = new ParamTypeRuleConnection(sqlParameters: true);

		Plain.Using(c).AddParam("Rows", (string?)null, SqlDbType.VarChar, 8).Run();

		Assert.Equal(SqlDbType.VarChar, c.Sql("Rows").SqlDbType);
		Assert.Equal(DBNull.Value, c.Sql("Rows").Value);
		Assert.Equal(8, c.Sql("Rows").Size);
	}
}
