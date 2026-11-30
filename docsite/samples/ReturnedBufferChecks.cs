using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Open.Database.Extensions;

namespace Samples;

// Check-only (not shown in the documentation): an endpoint returns the rows of a PooledBuffer<T> as a stream
// ("Returning it from a controller" in the "Pooled buffers and streams" article).

/// <summary>Starts the read whose rows the endpoints return, over a query a check can hold, and fail, at one row.</summary>
public sealed class ReturnedRows : IDisposable
{
	public const int Rows = 100;

	// The buffer hands over its first 16 rows when the 17th arrives; the read is held after that.
	public const int HeldRow = 21;

	// One row for each number to Rows, with no table: each row passes the gate as it is read.
	static readonly string Sql = $"""
		with recursive n(id) as (select 1 union all select id + 1 from n where id < {Rows})
		select id, 42 as author, 'Post ' || id as title, null as body, id * 10 as views
		from n where pass_gate(id) = 1
		""";

	static readonly MappedDbQuery<Post> Query = DbQuery.Text(Sql).Map<Post>();

	readonly DbConnectionFactory<SqliteConnection> _factory;

	public ReturnedRows()
		=> _factory = new(() =>
		{
			SqliteConnection connection = new("Data Source=:memory:");
			connection.CreateFunction("pass_gate", (long id) =>
			{
				if (id != HeldRow) return 1;

				// Bounded: if nothing is written while the read is held, the read goes on and the check fails.
				if (!Gate.Wait(TimeSpan.FromSeconds(10))) TimedOut = true;
				if (Fails) throw new InvalidOperationException("The read failed.");
				return 1;
			});
			return connection;
		});

	public CountingPool<Post> Pool { get; } = new();

	/// <summary>Held shut until the check lets the read go on.</summary>
	public ManualResetEventSlim Gate { get; } = new(false);

	/// <summary>The read throws at the held row once it is let go.</summary>
	public bool Fails { get; init; }

	public bool TimedOut { get; private set; }

	/// <summary>The buffer of a new read, registered to be disposed with the response.</summary>
	public PooledBuffer<Post> Register(HttpContext http)
	{
		PooledBuffer<Post> buffer = Query
			.Using(_factory)
			.UsePool(Pool, clearOnReturn: true)
			.ToPooledBuffer(http.RequestAborted);

		http.Response.RegisterForDispose(buffer);
		return buffer;
	}

	public IAsyncEnumerable<Post> Return(HttpContext http)
		=> Register(http)
			.AsAsyncEnumerable(http.RequestAborted);

	public Task<List<Post>> ListAsync(CancellationToken cancellationToken)
		=> Query
			.Using(_factory)
			.ToListAsync(cancellationToken)
			.AsTask();

	public void Dispose()
		=> Gate.Dispose();
}

[ApiController]
[Route("returned-by-controller")]
public sealed class ReturnedBufferController(ReturnedRows rows)
	: ControllerBase
{
	[HttpGet]
	public IAsyncEnumerable<Post> Get()
		=> rows.Return(HttpContext);
}

public static class ReturnedBufferChecks
{
	const string LastOfFirstArray = "\"Post 16\"";

	public static async Task RunAsync(Action<bool, string> check)
	{
		await StreamsAsync(check, "returned", "a minimal API endpoint");
		await StreamsAsync(check, "returned-by-controller", "an MVC controller");
		await FailsAsync(check, "returned", kestrel: true);
		await FailsAsync(check, "returned-by-controller", kestrel: true);
		await TheBufferItselfAsync(check);
	}

	static async Task StreamsAsync(Action<bool, string> check, string route, string what)
	{
		using ReturnedRows rows = new();
		using IHost host = await StartAsync(rows, kestrel: false);
		using HttpClient client = host.GetTestClient();
		using CancellationTokenSource limit = new(TimeSpan.FromSeconds(30));

		using HttpResponseMessage response = await client.GetAsync(route, HttpCompletionOption.ResponseHeadersRead, limit.Token);
		using StreamReader body = new(await response.Content.ReadAsStreamAsync(limit.Token), Encoding.UTF8);

		StringBuilder text = new();
		await ReadUntilAsync(body, text, LastOfFirstArray, limit.Token);
		string early = text.ToString();
		bool heldStill = !rows.TimedOut;
		rows.Gate.Set();
		text.Append(await body.ReadToEndAsync(limit.Token));

		check(heldStill && early.Contains(LastOfFirstArray, StringComparison.Ordinal) && !early.Contains($"\"Post {ReturnedRows.HeldRow}\"", StringComparison.Ordinal),
			$"{what} that returns buffer.AsAsyncEnumerable() streams while the buffer fills: the first 16 rows arrive while the read is held");

		string list = await client.GetStringAsync("list", limit.Token);
		check((int)response.StatusCode == 200 && text.ToString() == list && list.Contains($"\"Post {ReturnedRows.Rows}\"", StringComparison.Ordinal),
			$"{what} that returns buffer.AsAsyncEnumerable(): status 200 and the same JSON as the ToListAsync rows");

		await SettleAsync(rows.Pool, limit.Token);
		check(rows.Pool.Rented > 0 && rows.Pool.Returned == rows.Pool.Rented,
			$"{what} that returns buffer.AsAsyncEnumerable(): every array went back to the pool");
	}

	// The buffer is not a stream: an endpoint that returns it, and not its AsAsyncEnumerable(), compiles
	// and sends the object's properties, not the rows.
	static async Task TheBufferItselfAsync(Action<bool, string> check)
	{
		using ReturnedRows rows = new();
		rows.Gate.Set();
		using IHost host = await StartAsync(rows, kestrel: false);
		using HttpClient client = host.GetTestClient();
		using CancellationTokenSource limit = new(TimeSpan.FromSeconds(30));

		string list = await client.GetStringAsync("list", limit.Token);
		string sent;
		try
		{
			using HttpResponseMessage response = await client.GetAsync("the-buffer-itself", limit.Token);
			sent = $"status {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync(limit.Token)}";
		}
		catch (Exception ex) when (!limit.IsCancellationRequested)
		{
			sent = "threw " + ex.GetType().Name;
		}

		Console.WriteLine($"  [returned buffer] return buffer; sends -> {sent[..Math.Min(sent.Length, 160)]}");
		check(list.StartsWith('[') && sent.StartsWith("status 200: {\"items\":{\"result\":[", StringComparison.Ordinal),
			"an endpoint that returns the buffer itself sends an object with the rows under items.result, not an array of them");
	}

	static async Task FailsAsync(Action<bool, string> check, string route, bool kestrel)
	{
		using ReturnedRows rows = new() { Fails = true };
		using IHost host = await StartAsync(rows, kestrel);
		using HttpClient client = Client(host, kestrel);
		using CancellationTokenSource limit = new(TimeSpan.FromSeconds(30));

		using HttpResponseMessage response = await client.GetAsync(route, HttpCompletionOption.ResponseHeadersRead, limit.Token);
		using StreamReader body = new(await response.Content.ReadAsStreamAsync(limit.Token), Encoding.UTF8);

		StringBuilder text = new();
		await ReadUntilAsync(body, text, LastOfFirstArray, limit.Token);
		rows.Gate.Set();

		string? failure = null;
		try
		{
			text.Append(await body.ReadToEndAsync(limit.Token));
		}
		catch (Exception ex) when (!limit.IsCancellationRequested)
		{
			failure = ex.GetType().Name;
		}

		bool whole = IsJson(text.ToString());
		Console.WriteLine($"  [returned buffer] {route}, read fails after rows were sent: status {(int)response.StatusCode}, body read threw {failure ?? "nothing"}, body is {(whole ? "" : "not ")}valid JSON");

		check((int)response.StatusCode == 200 && text.ToString().Contains(LastOfFirstArray, StringComparison.Ordinal) && (failure is not null || !whole),
			$"{route}: a read that fails after rows were sent leaves status 200 and a response the client cannot take for a whole one");

		await SettleAsync(rows.Pool, limit.Token);
		check(rows.Pool.Rented > 0 && rows.Pool.Returned == rows.Pool.Rented,
			$"{route}, Kestrel: after a read that fails part way, every array went back to the pool");
	}

	static async Task<IHost> StartAsync(ReturnedRows rows, bool kestrel)
	{
		IHost host = new HostBuilder()
			.ConfigureWebHost(web =>
			{
				if (kestrel) web.UseKestrel().UseUrls("http://127.0.0.1:0");
				else web.UseTestServer();

				web.UseContentRoot(AppContext.BaseDirectory)
					.ConfigureServices(services => services
						.AddSingleton(rows)
						.AddControllers())
					.Configure(static app => app
						.UseRouting()
						.UseEndpoints(static endpoints =>
						{
							endpoints.MapControllers();
							endpoints.MapGet("returned", static (ReturnedRows source, HttpContext http)
								=> source.Return(http));
							endpoints.MapGet("the-buffer-itself", static (ReturnedRows source, HttpContext http)
								=> source.Register(http));
							endpoints.MapGet("list", static (ReturnedRows source, HttpContext http)
								=> source.ListAsync(http.RequestAborted));
						}));
			})
			.Build();

		await host.StartAsync();
		return host;
	}

	static HttpClient Client(IHost host, bool kestrel)
		=> kestrel
			? new() { BaseAddress = new Uri(host.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First()) }
			: host.GetTestClient();

	static async Task ReadUntilAsync(StreamReader body, StringBuilder text, string marker, CancellationToken cancellationToken)
	{
		char[] chunk = new char[4096];
		while (!text.ToString().Contains(marker, StringComparison.Ordinal))
		{
			int read = await body.ReadAsync(chunk.AsMemory(), cancellationToken);
			if (read == 0) break;
			text.Append(chunk, 0, read);
		}
	}

	static bool IsJson(string text)
	{
		try
		{
			using JsonDocument _ = JsonDocument.Parse(text);
			return true;
		}
		catch (JsonException)
		{
			return false;
		}
	}

	// The framework disposes the buffer once the response is over, which can come after the client has its answer.
	static async Task SettleAsync(CountingPool<Post> pool, CancellationToken cancellationToken)
	{
		while (pool.Returned < pool.Rented && !cancellationToken.IsCancellationRequested)
		{
			await Task.Delay(10, CancellationToken.None);
		}
	}
}
