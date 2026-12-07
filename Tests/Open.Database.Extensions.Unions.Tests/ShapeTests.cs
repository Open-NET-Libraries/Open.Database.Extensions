using System.ComponentModel;
using System.Text.Json;

namespace Open.Database.Extensions.Unions.Tests;

// The union itself: three cases, a found NULL, None against NULL, default, the constructors, the pattern members, JSON.
[ExcludeFromCodeCoverage]
public static class ShapeTests
{
	static readonly Post Sample = new(1, 1, "First post", true);

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	const string FailureNeedsException
		= "A failed result needs its exception. Pass the exception, or new None() for no row.";

	const string JsonMessage
		= "A DbResult cannot be written as JSON. Switch on it, or collapse it (OrDefault, Or, OrThrow, Match), before returning it.";

	// ---- a switch with three arms ----

	static string Describe(DbResult<Post> result)
		=> result switch
		{
			Post post => $"value {post.Title}",
			None => "none",
			Exception ex => $"failure {ex.Message}",
		};

	[Fact]
	public static void ASwitchWithThreeArms_ReachesEachCase()
	{
		Assert.Equal("value First post", Describe(new DbResult<Post>(Sample)));
		Assert.Equal("none", Describe(new DbResult<Post>(new None())));
		Assert.Equal("failure x", Describe(new DbResult<Post>(new Exception("x"))));
	}

	[Fact]
	public static void ASwitchOnAnExceptionSubtype_BeforeTheExceptionArm_ReachesIt()
	{
		static string Kind(DbResult<int> result)
			=> result switch
			{
				int => "value",
				None => "none",
				InvalidOperationException => "invalid",
				Exception => "other",
			};

		Assert.Equal("invalid", Kind(new(new InvalidOperationException())));
		Assert.Equal("other", Kind(new(new ArgumentException())));
		Assert.Equal("value", Kind(new(1)));
		Assert.Equal("none", Kind(new(new None())));
	}

	// ---- a nullable T: a found NULL is a value, None is not ----

	static string DescribeText(DbResult<string?> result)
		=> result switch
		{
			string text => $"text {text}",
			null => "found NULL",
			None => "none",
			Exception => "failure",
		};

	[Fact]
	public static void AFoundNull_LandsInTheNullArm_AndNoneDoesNot()
	{
		Assert.Equal("found NULL", DescribeText(new DbResult<string?>((string?)null)));
		Assert.Equal("none", DescribeText(new DbResult<string?>(new None())));
		Assert.Equal("text a", DescribeText(new DbResult<string?>("a")));
		Assert.Equal("failure", DescribeText(new DbResult<string?>(new Exception())));
	}

	[Fact]
	public static void AFoundNull_IsTheValueCase_ButTryGetValueIsFalse()
	{
		var found = new DbResult<string?>((string?)null);

		Assert.True(found.IsSuccess);
		Assert.False(found.IsNone);
		Assert.False(found.IsFailure);
		Assert.Null(found.Error);
		Assert.False(found.TryGetValue(out string? value));
		Assert.Null(value);
		Assert.False(found.TryGetValue(out None _));
		Assert.False(found.TryGetValue(out Exception? _));
	}

	[Fact]
	public static void AFoundNull_OfANullableValueType_IsTheValueCaseToo()
	{
		static string Kind(DbResult<int?> result)
			=> result switch
			{
				int value => $"value {value}",
				null => "found NULL",
				None => "none",
				Exception => "failure",
			};

		var found = new DbResult<int?>((int?)null);

		Assert.Equal("found NULL", Kind(found));
		Assert.True(found.IsSuccess);
		Assert.False(found.TryGetValue(out int? _));
		Assert.Equal("value 3", Kind(new DbResult<int?>(3)));
		Assert.Equal("none", Kind(new DbResult<int?>(new None())));
	}

	[Fact]
	public static void NoneAndAFoundNull_AreDifferentResults()
	{
		var none = new DbResult<string?>(new None());
		var found = new DbResult<string?>((string?)null);

		Assert.True(none.IsNone);
		Assert.False(none.IsSuccess);
		Assert.False(found.IsNone);
		Assert.True(found.IsSuccess);
	}

	// ---- default is a failure ----

	[Fact]
	public static void Default_IsAFailure_NeverNone_NeverAValue()
	{
		DbResult<int> result = default;

		Assert.True(result.IsFailure);
		Assert.False(result.IsNone);
		Assert.False(result.IsSuccess);
		Assert.False(result.TryGetValue(out int _));
		Assert.False(result.TryGetValue(out None _));
	}

	[Fact]
	public static void Default_ErrorAndValue_ReturnANewNeverAssignedException_OnEveryRead()
	{
		DbResult<Post> result = default;

		Exception? firstError = result.Error;
		Exception? secondError = result.Error;
		object? firstValue = result.Value;
		object? secondValue = result.Value;

		Assert.IsType<InvalidOperationException>(firstError);
		Assert.Equal(NeverAssigned, firstError.Message);
		Assert.NotSame(firstError, secondError);
		Assert.IsType<InvalidOperationException>(firstValue);
		Assert.Equal(NeverAssigned, ((Exception)firstValue).Message);
		Assert.NotSame(firstValue, secondValue);
	}

	[Fact]
	public static void Default_TheNeverAssignedMessage_SaysWhatToDo()
	{
		DbResult<int> result = default;

		Assert.Contains("new None()", result.Error!.Message);
		Assert.Contains("Return a value", result.Error.Message);
	}

	[Fact]
	public static void Default_HasValueIsTrue_AndTryGetValueOfAnExceptionHandsItOut()
	{
		DbResult<int> result = default;

		Assert.True(result.HasValue);
		Assert.True(result.TryGetValue(out Exception? error));
		Assert.IsType<InvalidOperationException>(error);
		Assert.Equal(NeverAssigned, error.Message);
	}

	[Fact]
	public static void Default_InASwitch_IsTheExceptionArm()
	{
		string text = default(DbResult<Post>) switch
		{
			Post => "value",
			None => "none",
			Exception ex => ex.Message,
		};

		Assert.Equal(NeverAssigned, text);
	}

	// ---- the pattern members on each case ----

	[Fact]
	public static void OnNone_ValueIsANone_HasValueIsTrue_AndNothingThrows()
	{
		var result = new DbResult<int>(new None());

		Assert.IsType<None>(result.Value);
		Assert.True(result.HasValue);
		Assert.True(result.IsNone);
		Assert.Null(result.Error);
		Assert.True(result.TryGetValue(out None _));
		Assert.False(result.TryGetValue(out int _));
		Assert.False(result.TryGetValue(out Exception? _));
	}

	[Fact]
	public static void OnAFailure_ValueIsTheException_HasValueIsTrue_AndNothingThrows()
	{
		var error = new InvalidOperationException("x");
		var result = new DbResult<int>(error);

		Assert.Same(error, result.Value);
		Assert.True(result.HasValue);
		Assert.True(result.IsFailure);
		Assert.Same(error, result.Error);
		Assert.True(result.TryGetValue(out Exception? found));
		Assert.Same(error, found);
		Assert.False(result.TryGetValue(out int _));
		Assert.False(result.TryGetValue(out None _));
	}

	[Fact]
	public static void OnAValue_ValueIsTheValue_AndTheOtherTestsAreFalse()
	{
		var result = new DbResult<Post>(Sample);

		Assert.Same(Sample, result.Value);
		Assert.True(result.HasValue);
		Assert.True(result.IsSuccess);
		Assert.False(result.IsNone);
		Assert.False(result.IsFailure);
		Assert.Null(result.Error);
		Assert.True(result.TryGetValue(out Post? post));
		Assert.Same(Sample, post);
		Assert.False(result.TryGetValue(out None _));
		Assert.False(result.TryGetValue(out Exception? _));
	}

	[Fact]
	public static void ValueAndHasValue_AreHiddenFromIntelliSense()
	{
		foreach (string name in new[] { nameof(DbResult<>.Value), nameof(DbResult<>.HasValue) })
		{
			var attribute = typeof(DbResult<int>)
				.GetProperty(name)!
				.GetCustomAttributes(typeof(EditorBrowsableAttribute), false)
				.Cast<EditorBrowsableAttribute>()
				.Single();

			Assert.Equal(EditorBrowsableState.Never, attribute.State);
		}
	}

	// ---- constructors and conversions ----

	[Fact]
	public static void ANullException_IsRefused_WithTheFix()
	{
		var ex = Assert.Throws<ArgumentNullException>(
			() => new DbResult<int>((Exception)null!));

		Assert.Equal("error", ex.ParamName);
		Assert.StartsWith(FailureNeedsException, ex.Message);
	}

	[Fact]
	public static void ANone_ConvertsToAResultOfAnyType()
	{
		DbResult<int> a = new None();
		DbResult<Post> b = new None();
		DbResult<string?> c = new None();
		DbResult<List<int>> d = new None();

		Assert.True(a.IsNone);
		Assert.True(b.IsNone);
		Assert.True(c.IsNone);
		Assert.True(d.IsNone);
	}

	[Fact]
	public static void AValue_AndAnException_ConvertToAResult()
	{
		DbResult<int> value = 5;
		DbResult<int> failure = new InvalidOperationException("x");

		Assert.True(value.IsSuccess);
		Assert.Equal(5, value.OrThrow());
		Assert.True(failure.IsFailure);
		Assert.IsType<InvalidOperationException>(failure.Error);
	}

	[Fact]
	public static void AResultOfAValueConstructor_HoldsTheValue()
	{
		Assert.Equal(7, new DbResult<int>(7).OrThrow());
		Assert.True(new DbResult<int>(new None()).IsNone);
		Assert.Equal("x", new DbResult<int>(new Exception("x")).Error!.Message);
	}

	// ---- JSON ----

	[Fact]
	public static void WritingAResultAsJson_Throws_WhateverTheCase()
	{
		DbResult<Post>[] results =
		[
			new(Sample),
			new(new None()),
			new(new Exception("x")),
			default,
		];

		foreach (DbResult<Post> result in results)
		{
			var ex = Assert.Throws<NotSupportedException>(
				() => JsonSerializer.Serialize(result));

			Assert.StartsWith(JsonMessage, ex.Message);
		}
	}

	[Fact]
	public static void ReadingAResultFromJson_Throws()
	{
		var ex = Assert.Throws<NotSupportedException>(
			() => JsonSerializer.Deserialize<DbResult<Post>>(
				"""{"id":1}"""));

		Assert.StartsWith(JsonMessage, ex.Message);
	}

	[Fact]
	public static void AResultInsideAnObject_AlsoThrowsWhenWritten()
	{
		var holder = new Holder { Result = new DbResult<int>(1) };

		var ex = Assert.Throws<NotSupportedException>(
			() => JsonSerializer.Serialize(holder));

		Assert.StartsWith(JsonMessage, ex.Message);
	}

	[Fact]
	public static void TheConverter_ThrowsTheGuardMessage_WhenCalledDirectly()
	{
		var converter = new DbResultJsonConverter<Post>();
		var options = new JsonSerializerOptions();

		var write = Assert.Throws<NotSupportedException>(
			() => converter.Write(new Utf8JsonWriter(Stream.Null), new DbResult<Post>(Sample), options));
		var read = Assert.Throws<NotSupportedException>(
			() =>
			{
				var reader = new Utf8JsonReader("{}"u8);
				return converter.Read(ref reader, typeof(DbResult<Post>), options);
			});

		Assert.Equal(JsonMessage, write.Message);
		Assert.Equal(JsonMessage, read.Message);
	}

	sealed class Holder
	{
		public DbResult<int> Result { get; set; }
	}
}
