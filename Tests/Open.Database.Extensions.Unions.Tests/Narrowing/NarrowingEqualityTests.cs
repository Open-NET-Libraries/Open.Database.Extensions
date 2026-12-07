namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 6 and 10.4: equality of DbTry<T> and DbOption<T> by the DbResult<T> rule (the shipped EqualityTests ported to both types),
// and the cross-type cases: no cross-type Equals, IEquatable or operator of their own; `dbTry == dbResult` compares as two DbResult<T> through the widening.
[ExcludeFromCodeCoverage]
public static class NarrowingEqualityTests
{
	static void Agree<T>(DbTry<T> a, DbTry<T> b, bool expected)
	{
		Assert.Equal(expected, a == b);
		Assert.Equal(!expected, a != b);
		Assert.Equal(expected, a.Equals(b));
		Assert.Equal(expected, a.Equals((object)b));
		Assert.Equal(expected, EqualityComparer<DbTry<T>>.Default.Equals(a, b));
		Assert.Equal(expected, b == a);
		Assert.Equal(expected, b.Equals(a));

		if (expected)
		{
			Assert.Equal(a.GetHashCode(), b.GetHashCode());
		}
	}

	static void Agree<T>(DbOption<T> a, DbOption<T> b, bool expected)
	{
		Assert.Equal(expected, a == b);
		Assert.Equal(!expected, a != b);
		Assert.Equal(expected, a.Equals(b));
		Assert.Equal(expected, a.Equals((object)b));
		Assert.Equal(expected, EqualityComparer<DbOption<T>>.Default.Equals(a, b));
		Assert.Equal(expected, b == a);
		Assert.Equal(expected, b.Equals(a));

		if (expected)
		{
			Assert.Equal(a.GetHashCode(), b.GetHashCode());
		}
	}

	// ---- DbTry ----

	[Fact]
	public static void TwoDefaultDbTrys_AreEqual()
		=> Agree(default(DbTry<int>), default, true);

	[Fact]
	public static void TwoDbTryValues_AreEqualWhenTheirValuesAre()
	{
		Agree(new DbTry<int>(1), new DbTry<int>(1), true);
		Agree(new DbTry<int>(1), new DbTry<int>(2), false);
	}

	[Fact]
	public static void TwoDbTryFailures_AreEqualOnlyWhenTheyHoldTheSameExceptionObject()
	{
		var ex = new InvalidOperationException("same");

		Agree(new DbTry<int>(ex), new DbTry<int>(ex), true);
		Agree(new DbTry<int>(ex), new DbTry<int>(new InvalidOperationException("same")), false);
	}

	[Fact]
	public static void ADbTryNeverAssigned_EqualsNeverAssigned_AndNothingElse()
	{
		Agree(default, new DbTry<int>(0), false);
		Agree(default, new DbTry<int>(new InvalidOperationException()), false);
	}

	[Fact]
	public static void ADbTryValueAndAFailure_AreNeverEqual()
		=> Agree(new DbTry<int>(1), new DbTry<int>(new InvalidOperationException()), false);

	[Fact]
	public static void ADbTryFoundNull_EqualsAFoundNull_ButNotNeverAssigned()
	{
		Agree(new DbTry<string?>((string?)null), new DbTry<string?>((string?)null), true);
		Agree(new DbTry<string?>((string?)null), default, false);
		Agree(new DbTry<string?>((string?)null), new DbTry<string?>("a"), false);
	}

	[Fact]
	public static void DbTryValues_AreComparedByTheirOwnEquality()
	{
		Agree(new DbTry<string>("a"), new DbTry<string>(new string('a', 1)), true);
		Agree(new DbTry<string>("a"), new DbTry<string>("b"), false);

		var post = new Post(1, 2, "t", true);
		Agree(new DbTry<Post>(post), new DbTry<Post>(post with { }), true);
		Agree(new DbTry<Post>(post), new DbTry<Post>(post with { Id = 9 }), false);
	}

	[Fact]
	public static void ADbTryOfADifferentType_OrAnObject_IsNotEqual()
	{
		var result = new DbTry<int>(1);

		Assert.False(result.Equals((object?)null));
		Assert.False(result.Equals((object)1));
		Assert.False(result.Equals(new DbTry<long>(1)));
	}

	[Fact]
	public static void ADbTry_WorksAsADictionaryKey_AndInASet()
	{
		var ex = new InvalidOperationException();
		HashSet<DbTry<int>> set = [new(1), new(1), new(ex), new(ex), default, default];

		Assert.Equal(3, set.Count);
		Assert.Contains(new DbTry<int>(1), set);
		Assert.Contains(new DbTry<int>(ex), set);
		Assert.DoesNotContain(new DbTry<int>(2), set);
	}

	// ---- DbOption ----

	[Fact]
	public static void TwoDefaultDbOptions_AreEqual()
		=> Agree(default(DbOption<int>), default, true);

	[Fact]
	public static void TwoDbOptionValues_AreEqualWhenTheirValuesAre()
	{
		Agree(new DbOption<int>(1), new DbOption<int>(1), true);
		Agree(new DbOption<int>(1), new DbOption<int>(2), false);
	}

	[Fact]
	public static void NoneEqualsNone_AndNothingElse_OnADbOption()
	{
		Agree(new DbOption<int>(new None()), new DbOption<int>(new None()), true);
		Agree(new DbOption<int>(new None()), default, false);
		Agree(new DbOption<int>(new None()), new DbOption<int>(1), false);
	}

	[Fact]
	public static void ADbOptionNeverAssigned_EqualsNeverAssigned_AndNothingElse_AndNeverThrows()
	{
		Agree(default, new DbOption<int>(0), false);
		Agree(default, new DbOption<int>(new None()), false);
	}

	[Fact]
	public static void ADbOptionFoundNull_EqualsAFoundNull_ButNotNeverAssignedOrNone()
	{
		Agree(new DbOption<string?>(null), new DbOption<string?>(null), true);
		Agree(new DbOption<string?>(null), default, false);
		Agree(new DbOption<string?>(null), new DbOption<string?>("a"), false);
		Agree(new DbOption<string?>(null), new DbOption<string?>(new None()), false);
	}

	[Fact]
	public static void DbOptionValues_AreComparedByTheirOwnEquality()
	{
		Agree(new DbOption<string>("a"), new DbOption<string>(new string('a', 1)), true);
		Agree(new DbOption<string>("a"), new DbOption<string>("b"), false);
	}

	[Fact]
	public static void ADbOptionOfADifferentType_OrAnObject_IsNotEqual()
	{
		var result = new DbOption<int>(1);

#pragma warning disable IDE0004 // The cast names the Equals overload under test: Equals(object).
		Assert.False(result.Equals((object?)null));
#pragma warning restore IDE0004
		Assert.False(result.Equals((object)1));
		Assert.False(result.Equals(new DbOption<long>(1)));
	}

	[Fact]
	public static void ADbOption_WorksAsADictionaryKey_AndInASet()
	{
		HashSet<DbOption<int>> set = [new(1), new(1), new(new None()), new(new None()), default, default];

		Assert.Equal(3, set.Count);
		Assert.Contains(new DbOption<int>(1), set);
		Assert.Contains(new DbOption<int>(new None()), set);
		Assert.DoesNotContain(new DbOption<int>(2), set);
	}

	// ---- across types ----

	[Fact]
	public static void EqualsOfObject_IsFalse_ForADifferentResultTypeHoldingTheSameCase()
	{
#pragma warning disable IDE0004 // The cast names the Equals overload under test: Equals(object).
		Assert.False(new DbTry<int>(1).Equals((object)new DbResult<int>(1)));
		Assert.False(new DbResult<int>(1).Equals((object)new DbTry<int>(1)));
		Assert.False(new DbOption<int>(1).Equals((object)new DbResult<int>(1)));
		Assert.False(new DbResult<int>(1).Equals((object)new DbOption<int>(1)));
		Assert.False(new DbTry<int>(1).Equals((object)new DbOption<int>(1)));
		Assert.False(new DbOption<int>(1).Equals((object)new DbTry<int>(1)));
		Assert.False(new DbOption<int>(new None()).Equals((object)new DbResult<int>(new None())));

		var ex = new InvalidOperationException();
		Assert.False(new DbTry<int>(ex).Equals((object)new DbResult<int>(ex)));
		Assert.False(default(DbTry<int>).Equals((object)default(DbResult<int>)));
		Assert.False(default(DbOption<int>).Equals((object)default(DbResult<int>)));
#pragma warning restore IDE0004
	}

	[Fact]
	public static void EqualsOfObject_IsTrueForTheSameTypeBoxed()
	{
		Assert.True(new DbTry<int>(1).Equals((object)new DbTry<int>(1)));
		Assert.True(new DbOption<int>(1).Equals((object)new DbOption<int>(1)));
	}

	[Fact]
	public static void ADbTryEqualsADbResult_ThroughTheWidening_AsTwoDbResults() // spec §12 item 5
	{
		var ex = new InvalidOperationException();

		Assert.True(new DbTry<int>(1) == new DbResult<int>(1));
		Assert.True(new DbResult<int>(1) == new DbTry<int>(1));
		Assert.False(new DbTry<int>(1) != new DbResult<int>(1));
		Assert.True(new DbTry<int>(ex) == new DbResult<int>(ex));
		Assert.True(default(DbTry<int>) == default(DbResult<int>));
		Assert.False(new DbTry<int>(1) == new DbResult<int>(2));
		Assert.False(new DbTry<int>(1) == new DbResult<int>(new None()));
	}

	[Fact]
	public static void ADbOptionEqualsADbResult_ThroughTheWidening_AsTwoDbResults() // spec §12 item 5
	{
		Assert.True(new DbOption<int>(1) == new DbResult<int>(1));
		Assert.True(new DbResult<int>(1) == new DbOption<int>(1));
		Assert.False(new DbOption<int>(1) != new DbResult<int>(1));
		Assert.True(new DbOption<int>(new None()) == new DbResult<int>(new None()));
		Assert.True(default(DbOption<int>) == default(DbResult<int>));
		Assert.False(new DbOption<int>(1) == new DbResult<int>(2));
	}

	[Fact]
	public static void NoCrossTypeEquatable_ExistsOnEitherNewType()
	{
		Assert.Contains(
			ShapeCompileTests.Diagnose("static object M(DbTry<int> r) => (IEquatable<DbResult<int>>)r;"),
			static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error);
		Assert.Contains(
			ShapeCompileTests.Diagnose("static object M(DbOption<int> r) => (IEquatable<DbResult<int>>)r;"),
			static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error);
		Assert.Contains(
			ShapeCompileTests.Diagnose("static object M(DbTry<int> r) => (IEquatable<DbOption<int>>)r;"),
			static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error);
	}

	[Fact]
	public static void ADbTryAndADbOption_CannotBeComparedWithEachOther()
		=> Assert.Contains(
			ShapeCompileTests.Diagnose("static bool M(DbTry<int> a, DbOption<int> b) => a == b;"),
			static d => d.Severity == Microsoft.CodeAnalysis.DiagnosticSeverity.Error);

	[Fact]
	public static void TheUnionPatternForms_StillCompile_WithTheEqualityMembersPresent()
	{
		var found = ShapeCompileTests.Diagnose("""
			static string OnATry(DbTry<Post> r)
				=> r switch
				{
					Post p => p.Title,
					Exception ex => ex.Message,
				};

			static string OnAnOption(DbOption<Post> r)
				=> r switch
				{
					Post p => p.Title,
					None => "none",
				};

			static bool IsTry(DbTry<Post> r) => r is Post { Id: 1 };
			static bool IsFailure(DbTry<Post> r) => r is Exception;
			static bool IsNone(DbOption<Post> r) => r is None;
			static bool IsNot(DbOption<Post> r) => r is not Post;

			static DbTry<Post> FromValue(Post post)
			{
				DbTry<Post> r = post;
				return r;
			}

			static DbTry<Post> FromException(Exception ex) => ex;
			static DbOption<Post> FromNone() => new None();

			static bool OnATry(DbTry<int> a, DbTry<int> b) => a == b || a != b;
			static bool OnAnOption(DbOption<int> a, DbOption<int> b) => a == b || a != b;
			static bool AgainstACase(DbOption<Post> a, Post p) => a == p;
			""");

		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}
}

[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class NarrowingEqualityAllocationTests
{
	static readonly DbTry<int> TryA = new(5);
	static readonly DbTry<int> TryB = new(5);
	static readonly DbOption<int> OptionA = new(5);
	static readonly DbOption<int> OptionB = new(5);

	[Fact]
	public static void ComparingTwoDbTrysOfAValueType_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<bool>.Value = TryA == TryB);
		Alloc.AssertZero(() => Sink<bool>.Value = TryA != TryB);
		Alloc.AssertZero(() => Sink<bool>.Value = TryA.Equals(TryB));
		Alloc.AssertZero(() => Sink<bool>.Value = EqualityComparer<DbTry<int>>.Default.Equals(TryA, TryB));
		Alloc.AssertZero(() => Sink<int>.Value = TryA.GetHashCode());
	}

	[Fact]
	public static void ComparingTwoDbOptionsOfAValueType_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<bool>.Value = OptionA == OptionB);
		Alloc.AssertZero(() => Sink<bool>.Value = OptionA != OptionB);
		Alloc.AssertZero(() => Sink<bool>.Value = OptionA.Equals(OptionB));
		Alloc.AssertZero(() => Sink<bool>.Value = EqualityComparer<DbOption<int>>.Default.Equals(OptionA, OptionB));
		Alloc.AssertZero(() => Sink<int>.Value = OptionA.GetHashCode());
	}
}
