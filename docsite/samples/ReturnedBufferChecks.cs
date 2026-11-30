using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Open.Database.Extensions;

namespace Samples;

// Check-only (not shown in the documentation): a minimal API endpoint returns the PooledBuffer<T>
// itself, and the response is written while the read runs ("Returning it from a controller" in the
// "Pooled buffers and streams" article).
public static class ReturnedBufferChecks
{
	const int Rows = 100;

	// The buffer hands over its first 16 rows when the 17th arrives; the read is held after that.
	const int HeldRow = 21;
	const int FirstArray = 16;

	// One row for each number to Rows, with no table: each row passes the gate as it is read.
	static readonly string Sql = $"""
		with recursive n(id) as (select 1 union all select id + 1 from n where id < {Rows})
		select id, 42 as author, 'Post ' || id as title, null as body, id * 10 as views
		from n where pass_gate(id) = 1
		""";

	static readonly MappedDbQuery<Post> Query = DbQuery.Text(Sql).Map<Post>();

	public static async Task RunAsync(Action<bool, string> check)
	{
		CountingPool<Post> pool = new();
		using ManualResetEventSlim gate = new(false);
		bool timedOut = false;

		DbConnectionFactory<SqliteConnection> factory = new(() =>
		{
			SqliteConnection connection = new("Data Source=:memory:");
			connection.CreateFunction("pass_gate", (long id) =>
			{
				// Bounded: if nothing is written while the read is held, the read goes on and the check fails.
				if (id == HeldRow && !gate.Wait(TimeSpan.FromSeconds(10))) timedOut = true;
				return 1;
			});
			return connection;
		});

		using IHost host = new HostBuilder()
			.ConfigureWebHost(web => web
				.UseTestServer()
				.ConfigureServices(static services => services.AddRouting())
				.Configure(app => app
					.UseRouting()
					.UseEndpoints(endpoints =>
					{
						endpoints.MapGet("returned", (HttpContext http) =>
						{
							PooledBuffer<Post> buffer = Query
								.Using(factory)
								.UsePool(pool, clearOnReturn: true)
								.ToPooledBuffer(http.RequestAborted);

							http.Response.RegisterForDispose(buffer);
							return buffer;
						});

						endpoints.MapGet("list", (HttpContext http)
							=> Query
								.Using(factory)
								.ToListAsync(http.RequestAborted));
					})))
			.Build();
		await host.StartAsync();
		using HttpClient client = host.GetTestClient();
		using CancellationTokenSource limit = new(TimeSpan.FromSeconds(30));

		using HttpResponseMessage response = await client.GetAsync("returned", HttpCompletionOption.ResponseHeadersRead, limit.Token);
		using StreamReader body = new(await response.Content.ReadAsStreamAsync(limit.Token), Encoding.UTF8);

		StringBuilder text = new();
		char[] chunk = new char[4096];
		string lastOfFirstArray = $"\"Post {FirstArray}\"";
		while (!text.ToString().Contains(lastOfFirstArray, StringComparison.Ordinal))
		{
			int read = await body.ReadAsync(chunk.AsMemory(), limit.Token);
			if (read == 0) break;
			text.Append(chunk, 0, read);
		}

		string early = text.ToString();
		bool heldStill = !timedOut;
		gate.Set();
		text.Append(await body.ReadToEndAsync(limit.Token));

		check(heldStill && early.Contains(lastOfFirstArray, StringComparison.Ordinal) && !early.Contains($"\"Post {HeldRow}\"", StringComparison.Ordinal),
			"a returned buffer streams while it fills: the first 16 rows arrive while the read is held");

		string list = await client.GetStringAsync("list", limit.Token);
		check((int)response.StatusCode == 200 && text.ToString() == list && list.Contains($"\"Post {Rows}\"", StringComparison.Ordinal),
			"a returned buffer: status 200 and the same JSON as the ToListAsync rows");

		// The framework disposes the buffer once the response is over, which can come after the client has its answer.
		while (pool.Returned < pool.Rented && !limit.IsCancellationRequested)
		{
			await Task.Delay(10);
		}

		check(pool.Rented > 0 && pool.Returned == pool.Rented, "a returned buffer: every array went back to the pool");
	}
}
