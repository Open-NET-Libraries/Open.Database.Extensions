using Microsoft.Data.Sqlite;
using Open.Database.Extensions.Synchronous;
using System.Data.Common;
using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A bool and a small int are not boxed per call: SharedBoxes hands out one box for each value.
// In "Heap measurements" because the byte counts must not be disturbed.
[Collection("Heap measurements")]
[ExcludeFromCodeCoverage]
public static class SharedBoxTests
{
	[Fact]
	public static void EachBool_HasOneBox()
	{
		Assert.Equal(true, SharedBoxes.Of(true));
		Assert.Equal(false, SharedBoxes.Of(false));
		Assert.Same(SharedBoxes.Of(true), SharedBoxes.Of(true));
		Assert.Same(SharedBoxes.Of(false), SharedBoxes.Of(false));
	}

	[Fact]
	public static void EachSmallInt_HasOneBox_AndNoOtherIntHasOne()
	{
		for (int i = -1; i <= 255; i++)
		{
			object box = SharedBoxes.Of(i)!;
			Assert.Equal(i, Assert.IsType<int>(box));
			Assert.Same(box, SharedBoxes.Of(i));
		}

		Assert.Null(SharedBoxes.Of(-2));
		Assert.Null(SharedBoxes.Of(256));
		Assert.Null(SharedBoxes.Of(int.MinValue));
		Assert.Null(SharedBoxes.Of(int.MaxValue));
	}

	[Theory]
	[InlineData(-2)]
	[InlineData(-1)]
	[InlineData(0)]
	[InlineData(255)]
	[InlineData(256)]
	public static void AnInt_ReachesTheProviderAsItWas(int value)
	{
		MappedDbQuery<long> query = DbQuery.Text("select @v").Map<long>();
		using var c = new SqliteConnection("Data Source=:memory:");

		Assert.Equal(value, query.Using(c).AddParam("v", value).FirstOrDefault());
		Assert.Equal(value, query.Using(c).AddParam("v", (int?)value).FirstOrDefault());
		Assert.Equal(value, query.Using(c).AddParam("v", value, DbType.Int32).FirstOrDefault());
	}

	[Theory]
	[InlineData(true, 1)]
	[InlineData(false, 0)]
	public static void ABool_ReachesTheProviderAsItWas(bool value, long expected)
	{
		MappedDbQuery<long> query = DbQuery.Text("select @v").Map<long>();
		using var c = new SqliteConnection("Data Source=:memory:");

		Assert.Equal(expected, query.Using(c).AddParam("v", value).FirstOrDefault());
		Assert.Equal(expected, query.Using(c).AddParam("v", (bool?)value).FirstOrDefault());
	}

	[Fact]
	public static void ANullBoolOrInt_IsStillNull()
	{
		MappedDbQuery<long> query = DbQuery.Text("select @v is null").Map<long>();
		using var c = new SqliteConnection("Data Source=:memory:");

		Assert.Equal(1, query.Using(c).AddParam("v", (bool?)null).FirstOrDefault());
		Assert.Equal(1, query.Using(c).AddParam("v", (int?)null).FirstOrDefault());
	}

	[Fact]
	public static void OnlyTheSharedBoxIsShared()
	{
		Assert.True(SharedBoxes.IsShared(SharedBoxes.Of(true)));
		Assert.True(SharedBoxes.IsShared(SharedBoxes.Of(false)));
		Assert.True(SharedBoxes.IsShared(SharedBoxes.Of(7)!));
		Assert.True(SharedBoxes.IsShared(SharedBoxes.Of(-1)!));

		// The same value in a box of its own, a value out of range, and other types.
		object own = 7;
		Assert.False(SharedBoxes.IsShared(own));
		Assert.False(SharedBoxes.IsShared(true));
		Assert.False(SharedBoxes.IsShared(1042));
		Assert.False(SharedBoxes.IsShared(7L));
		Assert.False(SharedBoxes.IsShared("7"));
	}

	[Fact]
	public static void AProviderThatSharesBoxes_IsHandedTheSharedBox()
	{
		using var c = new SharingConnection();

		Run(c, true);
		Assert.Same(SharedBoxes.Of(true), c.Given(0));

		Run(c, 7);
		Assert.Same(SharedBoxes.Of(7), c.Given(0));

		Run(c, (int?)200);
		Assert.Same(SharedBoxes.Of(200), c.Given(0));
	}

	[Fact]
	public static void AnyOtherProvider_IsHandedABoxOfItsOwn()
	{
		using var c = new PlainConnection();

		Run(c, true);
		object first = c.Given(0)!;
		Assert.Equal(true, first);
		Assert.NotSame(SharedBoxes.Of(true), first);

		// Every call gets its own, so a provider that writes into it changes nothing for the next call.
		Run(c, true);
		Assert.NotSame(first, c.Given(0));

		Run(c, 7);
		Assert.Equal(7, c.Given(0));
		Assert.NotSame(SharedBoxes.Of(7), c.Given(0));
	}

	[Fact]
	public static void AValueWithNoSharedBox_ReachesEveryProviderWithItsValue()
	{
		using var sharing = new SharingConnection();
		using var plain = new PlainConnection();

		Run(sharing, 1042);
		Run(plain, 1042);

		Assert.Equal(1042, sharing.Given(0));
		Assert.Equal(1042, plain.Given(0));
	}

	[Fact]
	public static void AnUnregisteredProviderThatWritesIntoItsBox_ChangesNoOtherCall()
	{
		using var c = new PlainConnection();

		// A provider that wrote the value in place would, with a shared box, have made every later 1 a 2.
		Run(c, 1);
		Unsafe.Unbox<int>(c.Given(0)!) = 2;
		try
		{
			Run(c, 1);
			Assert.Equal(1, c.Given(0));
			Assert.Equal(1, SharedBoxes.Of(1));
		}
		finally
		{
			// If the bind ever shared the box, the write above changed it for the whole process: put it back for the other tests.
			Unsafe.Unbox<int>(SharedBoxes.Of(1)!) = 1;
		}
	}

	static void Run<T>(ProbeConnection connection, T value)
	{
		MappedDbQuery<long> query = DbQuery.Text("select @v").Map<long>();
		query.Using(connection).AddParam("v", value).FirstOrDefault();
	}

	// A SQLite connection whose command remembers the object each parameter was given as its value.
	abstract class ProbeConnection : SqliteConnection
	{
		protected ProbeConnection() : base("Data Source=:memory:")
		{
		}

		public ProbeCommand? Last { get; protected set; }

		public object? Given(int index) => Last!.Seen[index].Given;
	}

	sealed class SharingConnection : ProbeConnection
	{
		static SharingConnection()
			=> ProviderCommands.Register(typeof(SharingCommand), CommandSwitches.SharesBoxes);

		protected override DbCommand CreateDbCommand()
			=> Last = new SharingCommand { Connection = this };
	}

	sealed class PlainConnection : ProbeConnection
	{
		protected override DbCommand CreateDbCommand()
			=> Last = new PlainCommand { Connection = this };
	}

	abstract class ProbeCommand : SqliteCommand
	{
		public List<RecordingParameter> Seen { get; } = [];

		protected override DbParameter CreateDbParameter()
		{
			RecordingParameter parameter = new();
			Seen.Add(parameter);
			return parameter;
		}
	}

	sealed class SharingCommand : ProbeCommand;

	sealed class PlainCommand : ProbeCommand;

	sealed class RecordingParameter : SqliteParameter
	{
		public object? Given { get; private set; }

		public override object? Value
		{
			get => base.Value;
			set
			{
				Given = value;
				base.Value = value;
			}
		}
	}

	// A string is not boxed, so a call with one is what a call with no box costs. A box of up to eight bytes is 24 B on x64.
	// This builds the call and does not bind it: the copy an unregistered provider is given is made at the bind (below).
	[Fact]
	public static void ASharedValue_IsNotBoxed()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		MappedDbQuery<long> query = DbQuery.Text("select @v").Map<long>();
		using var c = new SqliteConnection("Data Source=:memory:");
		bool yes = true;
		bool? no = false;
		int small = 255, large = 256;
		int? optional = -1;
		long wide = 1;
		DayOfWeek day = DayOfWeek.Monday;

		long none = BytesPerCall(() => Sink(query.Using(c).AddParam("v", "text")));

		Assert.Equal(none, BytesPerCall(() => Sink(query.Using(c).AddParam("v", yes))));
		Assert.Equal(none, BytesPerCall(() => Sink(query.Using(c).AddParam("v", no))));
		Assert.Equal(none, BytesPerCall(() => Sink(query.Using(c).AddParam("v", small))));
		Assert.Equal(none, BytesPerCall(() => Sink(query.Using(c).AddParam("v", optional))));

		// Any other value is boxed once, as before: an int out of range, a long, an enum (never an int's box).
		Assert.Equal(none + 24, BytesPerCall(() => Sink(query.Using(c).AddParam("v", large))));
		Assert.Equal(none + 24, BytesPerCall(() => Sink(query.Using(c).AddParam("v", wide))));
		Assert.Equal(none + 24, BytesPerCall(() => Sink(query.Using(c).AddParam("v", day))));
#endif
	}

	// The same executed call on a provider that shares boxes and on one that does not: the second pays what ADO.NET does, a box for each value.
	[Fact]
	public static void AnUnregisteredProvider_PaysABoxForEachSharedValue_AtTheBind()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using var sharing = new SharingConnection();
		using var plain = new PlainConnection();
		sharing.Open();
		plain.Open();
		MappedDbQuery<long> query = DbQuery.Text("select @a + @b + @c + @d").Map<long>();
		bool yes = true;
		bool? no = false;
		int small = 3;
		int? optional = -1;

		long shared = BytesPerCall(() => Sink(query.Using(sharing).AddParam("a", yes).AddParam("b", no).AddParam("c", small).AddParam("d", optional).FirstOrDefault()));
		long own = BytesPerCall(() => Sink(query.Using(plain).AddParam("a", yes).AddParam("b", no).AddParam("c", small).AddParam("d", optional).FirstOrDefault()));

		Assert.Equal(shared + 4 * 24, own);
#endif
	}

	// A bool? and an int? that hold a value share the boxes of their bool and int; one that holds null is DBNull, which is nobody's box.
	[Fact]
	public static void ANullableValue_IsSharedToo_AndANullIsNeverBoxed()
	{
#if DEBUG
		Assert.Skip("Release only.");
#else
		using var sharing = new SharingConnection();
		using var plain = new PlainConnection();
		sharing.Open();
		plain.Open();
		MappedDbQuery<long> query = DbQuery.Text("select cast(@a as integer) + @b").Map<long>();
		bool? flag = true;
		int? count = 200;
		bool? noFlag = null;
		int? noCount = null;

		long sharedValues = BytesPerCall(() => Sink(query.Using(sharing).AddParam("a", flag).AddParam("b", count).FirstOrDefault()));
		long ownValues = BytesPerCall(() => Sink(query.Using(plain).AddParam("a", flag).AddParam("b", count).FirstOrDefault()));
		Assert.Equal(sharedValues + 2 * 24, ownValues);

		MappedDbQuery<long?> nullQuery = DbQuery.Text("select cast(@a as integer) + @b").Map<long?>();
		long sharedNulls = BytesPerCall(() => Sink(nullQuery.Using(sharing).AddParam("a", noFlag).AddParam("b", noCount).FirstOrDefault()));
		long ownNulls = BytesPerCall(() => Sink(nullQuery.Using(plain).AddParam("a", noFlag).AddParam("b", noCount).FirstOrDefault()));
		Assert.Equal(sharedNulls, ownNulls);
#endif
	}

#if !DEBUG
	[MethodImpl(MethodImplOptions.NoInlining)]
	static void Sink<TValue>(TValue value)
	{
	}

	// Bytes per call: after a warm-up, the smallest of five rounds of 2,000 calls, so the figure is of optimized code.
	static long BytesPerCall(Action call)
	{
		for (int i = 0; i < 300; i++) call();
		long best = long.MaxValue;
		for (int round = 0; round < 5; round++)
		{
			Thread.Sleep(200);
			long before = GC.GetAllocatedBytesForCurrentThread();
			for (int i = 0; i < 2000; i++) call();
			best = Math.Min(best, (GC.GetAllocatedBytesForCurrentThread() - before) / 2000);
		}

		return best;
	}
#endif
}
