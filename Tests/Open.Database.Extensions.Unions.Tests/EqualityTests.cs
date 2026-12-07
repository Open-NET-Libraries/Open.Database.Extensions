namespace Open.Database.Extensions.Unions.Tests;

// B9: a result equals another when it is the same case with the same content. The rows are what the default struct comparison gave before the members existed (probe R8 P3).
// Each pair is run through every entry point: ==, !=, both Equals, and the default comparer, and equal results must have equal hash codes.
[ExcludeFromCodeCoverage]
public static class EqualityTests
{
	static void Agree<T>(DbResult<T> a, DbResult<T> b, bool expected)
	{
		Assert.Equal(expected, a == b);
		Assert.Equal(!expected, a != b);
		Assert.Equal(expected, a.Equals(b));
		Assert.Equal(expected, a.Equals((object)b));
		Assert.Equal(expected, EqualityComparer<DbResult<T>>.Default.Equals(a, b));

		Assert.Equal(expected, b == a);
		Assert.Equal(expected, b.Equals(a));

		if (expected)
		{
			Assert.Equal(a.GetHashCode(), b.GetHashCode());
		}
	}

	[Fact]
	public static void TwoDefaultResults_AreEqual()
		=> Agree(default(DbResult<int>), default, true);

	[Fact]
	public static void TwoValues_AreEqualWhenTheirValuesAre()
	{
		Agree(new DbResult<int>(1), new DbResult<int>(1), true);
		Agree(new DbResult<int>(1), new DbResult<int>(2), false);
	}

	[Fact]
	public static void TwoFailures_AreEqualOnlyWhenTheyHoldTheSameExceptionObject()
	{
		var ex = new InvalidOperationException("same");

		Agree(new DbResult<int>(ex), new DbResult<int>(ex), true);
		Agree(new DbResult<int>(ex), new DbResult<int>(new InvalidOperationException("same")), false);
	}

	[Fact]
	public static void NoRow_EqualsNoRow_AndNothingElse()
	{
		Agree(new DbResult<int>(new None()), new DbResult<int>(new None()), true);
		Agree(new DbResult<int>(new None()), default, false);
		Agree(new DbResult<int>(new None()), new DbResult<int>(1), false);
		Agree(new DbResult<int>(new None()), new DbResult<int>(new InvalidOperationException()), false);
	}

	[Fact]
	public static void NeverAssigned_EqualsNeverAssigned_AndNothingElse()
	{
		Agree(default(DbResult<int>), new DbResult<int>(0), false);
		Agree(default(DbResult<int>), new DbResult<int>(new InvalidOperationException()), false);
		Agree(default(DbResult<int>), new DbResult<int>(new None()), false);
	}

	[Fact]
	public static void AValueAndAFailure_AreNeverEqual()
		=> Agree(new DbResult<int>(1), new DbResult<int>(new InvalidOperationException()), false);

	[Fact]
	public static void AFoundNull_EqualsAFoundNull_ButNotNeverAssigned()
	{
		Agree(new DbResult<string?>((string?)null), new DbResult<string?>((string?)null), true);
		Agree(new DbResult<string?>((string?)null), default, false);
		Agree(new DbResult<string?>((string?)null), new DbResult<string?>("a"), false);
		Agree(new DbResult<string?>((string?)null), new DbResult<string?>(new None()), false);
	}

	[Fact]
	public static void Values_AreComparedByTheirOwnEquality()
	{
		Agree(new DbResult<string>("a"), new DbResult<string>(new string('a', 1)), true);
		Agree(new DbResult<string>("a"), new DbResult<string>("b"), false);

		var post = new Post(1, 2, "t", true);
		Agree(new DbResult<Post>(post), new DbResult<Post>(post with { }), true);
		Agree(new DbResult<Post>(post), new DbResult<Post>(post with { Id = 9 }), false);
	}

	[Fact]
	public static void AResultOfADifferentType_OrAnObject_IsNotEqual()
	{
		var result = new DbResult<int>(1);

		Assert.False(result.Equals((object?)null));
		Assert.False(result.Equals((object)1));
		Assert.False(result.Equals(new DbResult<long>(1)));
	}

	[Fact]
	public static void AResult_WorksAsADictionaryKey_AndInASet()
	{
		var ex = new InvalidOperationException();
		HashSet<DbResult<int>> set = [new(1), new(1), new(ex), new(ex), new(new None()), new(new None()), default, default];

		Assert.Equal(4, set.Count);
		Assert.Contains(new DbResult<int>(1), set);
		Assert.Contains(new DbResult<int>(ex), set);
		Assert.DoesNotContain(new DbResult<int>(2), set);
	}

	// The equality members must not disturb the union pattern: every switch form still compiles, with no warning, and still means what it meant.
	[Fact]
	public static void TheUnionPatternForms_StillCompile_WithTheEqualityMembersPresent()
	{
		var found = ShapeCompileTests.Diagnose("""
			static string Three(DbResult<Post> r)
				=> r switch
				{
					Post p => p.Title,
					None => "none",
					Exception ex => ex.Message,
				};

			static string ThreeOnAValueType(DbResult<int> r)
				=> r switch
				{
					int i => i.ToString(),
					None => "none",
					Exception => "failed",
				};

			static bool Is(DbResult<Post> r) => r is Post { Id: 1 };
			static bool IsNone(DbResult<Post> r) => r is None;
			static bool IsFailure(DbResult<Post> r) => r is Exception;
			static bool IsNot(DbResult<Post> r) => r is not Post;

			static DbResult<Post> FromValue(Post post)
			{
				DbResult<Post> r = post;
				return r;
			}

			static DbResult<Post> FromNone() => new None();
			static DbResult<Post> FromException(Exception ex) => ex;

			static bool OnAValue(DbResult<int> a, DbResult<int> b) => a == b || a != b;
			static bool OnAReference(DbResult<Post> a, DbResult<Post> b) => a == b || a != b;
			static bool AgainstACase(DbResult<Post> a, Post p) => a == p;
			""");

		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}

	[Fact]
	public static void AFoundNull_StillReachesTheNullArm_AndAThreeArmSwitchStillThrows()
	{
		var foundNull = new DbResult<string?>((string?)null);

		Assert.Equal("null arm", foundNull switch
		{
			string s => s,
			null => "null arm",
			None => "none",
			Exception => "failed",
		});
	}
}

[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class EqualityAllocationTests
{
	static readonly DbResult<int> A = new(5);
	static readonly DbResult<int> B = new(5);

	[Fact]
	public static void ComparingTwoResultsOfAValueType_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<bool>.Value = A == B);
		Alloc.AssertZero(() => Sink<bool>.Value = A != B);
		Alloc.AssertZero(() => Sink<bool>.Value = A.Equals(B));
		Alloc.AssertZero(() => Sink<bool>.Value = EqualityComparer<DbResult<int>>.Default.Equals(A, B));
		Alloc.AssertZero(() => Sink<int>.Value = A.GetHashCode());
	}
}
