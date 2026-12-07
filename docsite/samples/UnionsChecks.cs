using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.TestHost;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.Routing;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

/// <summary>Keeps what the samples log, so a check can say what was logged and at which level.</summary>
public sealed class CapturedLogs : ILoggerProvider
{
	public sealed record Entry(LogLevel Level, string Category, string Message, Exception? Exception);

	readonly List<Entry> _entries = [];

	public IReadOnlyList<Entry> Errors
	{
		get
		{
			lock (_entries)
			{
				return [.. _entries.Where(static e => e.Level >= LogLevel.Error && !e.Category.StartsWith("Microsoft.", StringComparison.Ordinal))];
			}
		}
	}

	/// <summary>Every error entry, the host's own included.</summary>
	public IReadOnlyList<Entry> AllErrors
	{
		get
		{
			lock (_entries)
			{
				return [.. _entries.Where(static e => e.Level >= LogLevel.Error)];
			}
		}
	}
	public IReadOnlyList<Entry> Samples
	{
		get
		{
			lock (_entries)
			{
				return [.. _entries.Where(static e => e.Category.StartsWith("Samples.", StringComparison.Ordinal))];
			}
		}
	}

	public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

	public void Dispose()
	{
	}

	sealed class Logger(CapturedLogs owner, string category) : ILogger
	{
		public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

		public bool IsEnabled(LogLevel logLevel) => true;

		public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
		{
			lock (owner._entries)
			{
				owner._entries.Add(new Entry(logLevel, category, formatter(state, exception), exception));
			}
		}
	}
}

/// <summary>
/// The endpoints and controllers of the Unions samples, hosted on a test server: the samples project is
/// not a web app, so this factory builds the host itself, over its own in-memory blog database.
/// </summary>
public sealed class UnionsAppFactory(string environment = "Development", bool broken = false) : WebApplicationFactory<Program>
{
	readonly BlogDatabase _database = new();

	public CapturedLogs Logs { get; } = new();

	protected override IHostBuilder CreateHostBuilder()
		=> UnionsHost.Create(environment, broken, _database, Logs);

	// The factory looks for a project folder by the name of the assembly: use the output folder instead.
	protected override void ConfigureWebHost(IWebHostBuilder builder)
		=> builder.UseContentRoot(AppContext.BaseDirectory);

	protected override void Dispose(bool disposing)
	{
		base.Dispose(disposing);
		if (disposing)
		{
			Logs.Dispose();
			_database.Dispose();
		}
	}
}

/// <summary>The host of the Unions samples: the endpoints and controllers, over a blog database, in the environment it is given.</summary>
public static class UnionsHost
{
	// A slow count, to cancel a request in the middle of a read.
	static readonly MappedDbQuery<int> SlowQuery
		= DbQuery.Text("with recursive n(i) as (select 1 union all select i + 1 from n where i < 100000000) select i from n").Map<int>();

	static async Task<IResult> Slow(BlogDatabase database, CancellationToken ct)
		=> await SlowQuery.Using(database.Factory)
			.Try().CountAsync(ct) switch
			{
				int count => Results.Ok(count),
				None => Results.NotFound(),
				Exception => Results.Problem(statusCode: 500),
			};

	/// <summary>A host builder with no server yet: the test server, or Kestrel (<paramref name="kestrel"/>), is added by the caller.</summary>
	public static IHostBuilder Create(string environment, bool broken, BlogDatabase database, CapturedLogs logs, bool kestrel = false)
		=> new HostBuilder()
			.ConfigureLogging(logging => logging
				.ClearProviders()
				.AddProvider(logs))
			.ConfigureWebHost(web =>
			{
				if (kestrel)
				{
					web.UseKestrel().UseUrls("http://127.0.0.1:0").UseContentRoot(AppContext.BaseDirectory);
				}

				web.UseEnvironment(environment)
					.ConfigureServices(services => services
						.AddSingleton(database)
						.AddSingleton(broken ? BlogDatabase.BrokenFactory : database.Factory)
						.AddSingleton<PostCommands>()
						.AddSingleton<AuthorCommands>()
						.AddControllers())
					.Configure(static app =>
					{
						if (app.ApplicationServices.GetRequiredService<IHostEnvironment>().IsDevelopment())
						{
							app.UseDeveloperExceptionPage();
						}

						app.UseRouting()
							.UseEndpoints(static endpoints =>
							{
								endpoints.MapGroup("today").MapToday();
								endpoints.MapGroup("try").MapTry();
								endpoints.MapControllers();
								endpoints.MapGet("try/slow", Slow);
							});
					});
			});
}
/// <summary>Checks what the Unions article says, on SQLite and on a test server.</summary>
public static class UnionsChecks
{
	public static async Task RunAsync(Action<bool, string> check)
	{
		await WebChecksAsync(check);
		await JobChecksAsync(check);
		await QueryChecksAsync(check);
	}

	static ILogger<PostCommands> Logger(CapturedLogs logs)
	{
		using ILoggerFactory factory = LoggerFactory.Create(builder => builder.ClearProviders().AddProvider(logs));
		return factory.CreateLogger<PostCommands>();
	}

	static bool LoggedOnce(CapturedLogs logs, string message)
		=> logs.Errors is [{ Exception: SqliteException, Message: var logged }] && logged == message;

	static async Task WebChecksAsync(Action<bool, string> check)
	{
		foreach (string column in new[] { "today", "try" })
		{
			await using UnionsAppFactory app = new();
			using HttpClient client = app.CreateClient();

			using HttpResponseMessage found = await client.GetAsync($"{column}/posts/1");
			Post? post = await found.Content.ReadFromJsonAsync<Post>(JsonSerializerOptions.Web);
			check(found.StatusCode == HttpStatusCode.OK && post == new Post(1, 1, "First post", true), $"unions web, {column}: GET one post answers 200 with the post");
			using HttpResponseMessage none = await client.GetAsync($"{column}/posts/99");
			check(none.StatusCode == HttpStatusCode.NotFound, $"unions web, {column}: GET a post that is not there answers 404");

			using HttpResponseMessage deleted = await client.DeleteAsync($"{column}/posts/4");
			using HttpResponseMessage deletedAgain = await client.DeleteAsync($"{column}/posts/4");
			check(deleted.StatusCode == HttpStatusCode.NoContent && deletedAgain.StatusCode == HttpStatusCode.NotFound, $"unions web, {column}: DELETE answers 204 and then 404");

			using HttpResponseMessage mvcFound = await client.GetAsync($"{column}/mvc/posts/3");
			Post? mvcPost = await mvcFound.Content.ReadFromJsonAsync<Post>(JsonSerializerOptions.Web);
			using HttpResponseMessage mvcNone = await client.GetAsync($"{column}/mvc/posts/99");
			check(mvcFound.StatusCode == HttpStatusCode.OK && mvcPost?.Title == "Second post" && mvcNone.StatusCode == HttpStatusCode.NotFound, $"unions web, {column}: the MVC action answers 200 and 404");

			check(app.Logs.Errors.Count == 0, $"unions web, {column}: found and not found log no error");

			await using UnionsAppFactory failing = new(broken: true);
			using HttpClient failingClient = failing.CreateClient();
			using HttpResponseMessage failed = await failingClient.GetAsync($"{column}/posts/1");
			string failedBody = await failed.Content.ReadAsStringAsync();
			check(failed.StatusCode == HttpStatusCode.InternalServerError && failedBody.Contains("The post could not be read. Try again.", StringComparison.Ordinal), $"unions web, {column}: a failing read answers 500 with the problem");
			check(LoggedOnce(failing.Logs, "The post could not be read."), $"unions web, {column}: a failing read logs the exception once");

			await using UnionsAppFactory failingDelete = new(broken: true);
			using HttpClient failingDeleteClient = failingDelete.CreateClient();
			using HttpResponseMessage deleteFailed = await failingDeleteClient.DeleteAsync($"{column}/posts/1");
			check(deleteFailed.StatusCode == HttpStatusCode.InternalServerError && LoggedOnce(failingDelete.Logs, "The post could not be deleted."), $"unions web, {column}: a failing DELETE answers 500 and logs the exception once");

			await using UnionsAppFactory failingMvc = new(broken: true);
			using HttpClient failingMvcClient = failingMvc.CreateClient();
			using HttpResponseMessage mvcFailed = await failingMvcClient.GetAsync($"{column}/mvc/posts/1");
			check(mvcFailed.StatusCode == HttpStatusCode.InternalServerError && LoggedOnce(failingMvc.Logs, "The post could not be read."), $"unions web, {column}: a failing MVC action answers 500 and logs the exception once");
		}

		await using (UnionsAppFactory app = new())
		{
			using HttpClient client = app.CreateClient();
			using HttpResponseMessage found = await client.GetAsync("try/match/posts/1");
			using HttpResponseMessage none = await client.GetAsync("try/match/posts/99");
			check(found.StatusCode == HttpStatusCode.OK && none.StatusCode == HttpStatusCode.NotFound, "unions web: the Match endpoint answers 200 and 404");

			// The two-handler Match gives the failure to the app's exception handler: here, the test server.
			await using UnionsAppFactory failing = new(broken: true);
			using HttpClient failingClient = failing.CreateClient();
			using HttpResponseMessage matchFailed = await failingClient.GetAsync("try/match/posts/1");
			string matchBody = await matchFailed.Content.ReadAsStringAsync();
			check(matchFailed.StatusCode == HttpStatusCode.InternalServerError && matchBody.Contains(nameof(SqliteException), StringComparison.Ordinal), "unions web: the Match endpoint lets a failure through, and the app's exception handler (the developer page here) answers 500");

			Post fifth = new(5, 1, "Fifth post", true);
			using HttpResponseMessage created = await client.PostAsJsonAsync("try/posts", fifth);
			using HttpResponseMessage conflict = await client.PostAsJsonAsync("try/posts", fifth);
			check(created.StatusCode == HttpStatusCode.Created && conflict.StatusCode == HttpStatusCode.Conflict && app.Logs.Errors.Count == 0, "unions web: adding a post answers 201, then 409 for the same id, and the conflict is not logged");

			using HttpResponseMessage addFailed = await failingClient.PostAsJsonAsync("try/posts", fifth);
			check(addFailed.StatusCode == HttpStatusCode.InternalServerError && LoggedOnce(failing.Logs, "The post could not be saved."), "unions web: an unexpected failure to add answers 500 and is logged once");
		}

		// A client that cancels in the middle of a read: nothing is logged as an error.
		await using (UnionsAppFactory app = new())
		{
			using HttpClient client = app.CreateClient();
			using CancellationTokenSource cancel = new(TimeSpan.FromMilliseconds(300));
			Exception? thrown = await CaughtAsync(() => client.GetAsync("try/slow", cancel.Token));
			await Task.Delay(500);
			check(thrown is OperationCanceledException && app.Logs.Errors.Count == 0, "unions web: a client that cancels in the middle of a read is not an error");
		}

		// A result that is returned and not switched on: the JSON guard makes it a 500, whatever the environment.
		// On Kestrel, as in a real app, and on the test server.
		foreach (bool kestrel in new[] { true, false })
		{
			foreach (string environment in new[] { "Development", "Production" })
			{
				using BlogDatabase database = new();
				CapturedLogs logs = new();
				using IHost host = UnionsHost.Create(environment, false, database, logs, kestrel)
					.ConfigureWebHost(web => { if (!kestrel) web.UseTestServer(); })
					.Build();
				await host.StartAsync();
				using HttpClient client = kestrel
					? new HttpClient { BaseAddress = new Uri(host.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First()) }
					: host.GetTestClient();
				string server = kestrel ? "Kestrel" : "test server";

				foreach (string id in new[] { "1", "99" })
				{
					HttpStatusCode status = default;
					string body = "";
					Exception? thrown = await CaughtAsync(async () =>
					{
						using HttpResponseMessage response = await client.GetAsync($"try/direct/posts/{id}");
						status = response.StatusCode;
						body = await response.Content.ReadAsStringAsync();
					});
					Console.WriteLine($"  [direct return] {server}, {environment}, post {id}: status {(int)status}, thrown {thrown?.GetType().Name ?? "nothing"}, body {Describe(body)}");

					// The test server hands an unhandled exception to the caller; Kestrel answers 500.
					check(status == HttpStatusCode.InternalServerError || (!kestrel && thrown is NotSupportedException), $"unions web, {server}: a DbResult returned and not switched on is a 500 in {environment} (post {id})");
				}

				// A test server with no handler gives the exception to the caller instead of logging it.
				check(!kestrel && environment == "Production" || logs.AllErrors.Any(static e => e.Exception is NotSupportedException || e.Exception?.InnerException is NotSupportedException), $"unions web, {server}: the guard's exception is logged as an error in {environment}");
				await host.StopAsync();
			}
		}
	}

	static string Describe(string body)
		=> body.Length == 0 ? "(empty)" : $"{body.Length} chars, starts {body[..Math.Min(body.Length, 100)].ReplaceLineEndings(" ")}";

	static async Task<Exception?> CaughtAsync(Func<Task> action)
	{
		try
		{
			await action();
			return null;
		}
		catch (Exception ex)
		{
			return ex;
		}
	}

	static async Task JobChecksAsync(Action<bool, string> check)
	{
		using BlogDatabase database = new();
		PostCommands posts = new(database.Factory);
		PostCommands broken = new(BlogDatabase.BrokenFactory);
		CapturedLogs logs = new();
		ILogger<PostCommands> log = Logger(logs);
		CancellationToken ct = CancellationToken.None;

		List<Post> today = [];
		List<Post> tried = [];
		List<Post> early = [];
		await DraftJobs.TodayAsync(posts, log, today, ct);
		await DraftJobs.TryAsync(posts, log, tried, ct);
		await DraftJobs.TryEarlyReturnAsync(posts, log, early, ct);
		check(today is [{ Id: 2 }] && tried.SequenceEqual(today) && early.SequenceEqual(today), "unions job: the three ways to read the drafts find the one draft");
		check(logs.Samples is [{ Level: LogLevel.Information, Message: "1 drafts to process." }], "unions job: OnSuccess logs the drafts it found");

		CapturedLogs failures = new();
		log = Logger(failures);
		List<Post> none = [];
		await DraftJobs.TodayAsync(broken, log, none, ct);
		await DraftJobs.TryAsync(broken, log, none, ct);
		await DraftJobs.TryEarlyReturnAsync(broken, log, none, ct);
		check(none.Count == 0 && failures.Errors.Count == 3 && failures.Errors.All(static e => e.Exception is SqliteException && e.Message == "The drafts could not be read. This run is skipped."), "unions job: a failing read skips the run and logs the exception, in the three forms");

		using CancellationTokenSource canceled = new();
		await canceled.CancelAsync();
		check(await CaughtAsync(() => DraftJobs.TryAsync(posts, log, none, canceled.Token)) is OperationCanceledException, "unions job: a canceled token throws, it is never a case");
	}

	static async Task QueryChecksAsync(Action<bool, string> check)
	{
		using BlogDatabase database = new();
		PostCommands posts = new(database.Factory);
		AuthorCommands authors = new(database.Factory);
		PostCommands broken = new(BlogDatabase.BrokenFactory);
		AuthorCommands brokenAuthors = new(BlogDatabase.BrokenFactory);
		CapturedLogs logs = new();
		ILogger<PostCommands> log = Logger(logs);
		CancellationToken ct = CancellationToken.None;

		// The pipeline.
		check(await Pipelines.BylineTodayAsync(posts, authors, 1, ct) == "First post, by Ada" && await Pipelines.BylineTryAsync(posts, authors, 1, ct) == "First post, by Ada", "unions pipeline: the byline of a post and its author");
		check(await Pipelines.BylineTodayAsync(posts, authors, 99, ct) is null && await Pipelines.BylineTryAsync(posts, authors, 99, ct) is null, "unions pipeline: no post, no byline");
		check(await CaughtAsync(() => Pipelines.BylineTodayAsync(broken, brokenAuthors, 1, ct)) is SqliteException && await CaughtAsync(() => Pipelines.BylineTryAsync(broken, brokenAuthors, 1, ct)) is SqliteException, "unions pipeline: a failure is thrown by OrDefault, as the plain call throws it");

		// OrElse: the second query runs on no row only.
		check((await Pipelines.BySlugTodayAsync(posts, "first-post", ct))?.Id == 1 && (await Pipelines.BySlugTryAsync(posts, "first-post", ct)) is Post { Id: 1 }, "unions OrElse: the current slug finds the post");
		check((await Pipelines.BySlugTodayAsync(posts, "old-first-post", ct))?.Id == 1 && (await Pipelines.BySlugTryAsync(posts, "old-first-post", ct)) is Post { Id: 1 }, "unions OrElse: a former slug finds the post with the second query");
		check(await Pipelines.BySlugTodayAsync(posts, "nothing", ct) is null && (await Pipelines.BySlugTryAsync(posts, "nothing", ct)).IsNone, "unions OrElse: a slug that was never used is no row");
		DbResult<Post> failed = await Pipelines.BySlugTryAsync(broken, "first-post", ct);
		check(failed.IsFailure && failed.Error is SqliteException && await CaughtAsync(() => Pipelines.BySlugTodayAsync(broken, "first-post", ct)) is SqliteException, "unions OrElse: a failure passes through and the second query does not run");

		// The list.
		string[] titlesToday = await Lists.TitlesTodayAsync(posts, log, 1, ct);
		List<string> titlesTry = await Lists.TitlesTryAsync(posts, log, 1, ct);
		check(titlesToday.SequenceEqual(["First post"]) && titlesTry.SequenceEqual(titlesToday), "unions list: the published titles of an author");
		check((await Lists.TitlesTodayAsync(posts, log, 99, ct)).Length == 0 && (await Lists.TitlesTryAsync(posts, log, 99, ct)).Count == 0, "unions list: an author with no posts gives an empty list, not no row");
		check(logs.Errors.Count == 0, "unions list: no error logged so far");
		CapturedLogs failures = new();
		ILogger<PostCommands> failureLog = Logger(failures);
		check((await Lists.TitlesTodayAsync(broken, failureLog, 1, ct)).Length == 0 && (await Lists.TitlesTryAsync(broken, failureLog, 1, ct)).Count == 0 && failures.Errors.Count == 2 && failures.Errors.All(static e => e.Exception is SqliteException && e.Message == "The titles could not be read."), "unions list: a failure gives an empty list and is logged first");

		// The scalar.
		check(await Scalars.CommentsTodayAsync(posts, 1, ct) == "7 comments" && await Scalars.CommentsTryAsync(posts, 1, ct) == "7 comments", "unions scalar: a count");
		check(await Scalars.CommentsTodayAsync(posts, 3, ct) == "No statistics yet." && await Scalars.CommentsTryAsync(posts, 3, ct) == "Statistics without a count.", "unions scalar: a found NULL is told from no row (today answers both the same)");
		check(await Scalars.CommentsTodayAsync(posts, 2, ct) == "No statistics yet." && await Scalars.CommentsTryAsync(posts, 2, ct) == "No statistics yet.", "unions scalar: no row");
		check(await CaughtAsync(() => Scalars.CommentsTryAsync(broken, 1, ct)) is SqliteException, "unions scalar: the two-handler Match throws a failure");

		// A text column that can be NULL, on a database of its own: post 5 is added without a slug.
		using (BlogDatabase slugs = new())
		{
			PostCommands slugPosts = new(slugs.Factory);
			await slugPosts.Add(new Post(5, 1, "Untitled", false)).Try().ExecuteNonQueryAsync(ct);
			check(await Scalars.SlugTryAsync(slugPosts, 1, ct) == "first-post" && await Scalars.SlugTryAsync(slugPosts, 5, ct) == "No slug yet." && await Scalars.SlugTryAsync(slugPosts, 99, ct) == "No such post." && await Scalars.SlugTryAsync(new PostCommands(BlogDatabase.BrokenFactory), 1, ct) == "The slug could not be read.", "unions scalar: a nullable text column reaches the null arm for a found NULL, None for no row");
		}
		// OrElse on a failure, and OrThrow with the caller's exception for no row.
		check((await Pipelines.FailureOrElseAsync(broken, 1, ct)).Error is InvalidOperationException { InnerException: SqliteException } && await Pipelines.FailureOrElseAsync(posts, 1, ct) is Post { Id: 1 } && await Pipelines.FailureOrElseAsync(posts, 99, ct) is None, "unions OrElse: a database error is replaced, and a value and no row pass through");
		check((await Pipelines.OrThrowNoRowAsync(posts, 1, ct)).Id == 1 && await CaughtAsync(() => Pipelines.OrThrowNoRowAsync(posts, 99, ct)) is KeyNotFoundException && await CaughtAsync(() => Pipelines.OrThrowNoRowAsync(broken, 1, ct)) is SqliteException, "unions OrThrow: the caller's exception for no row, and a failure as it is");

		// One side effect for each case.
		CapturedLogs effects = new();
		ILogger<PostCommands> effectLog = Logger(effects);
		await Pipelines.SideEffectsAsync(posts, effectLog, 1, ct);
		await Pipelines.SideEffectsAsync(posts, effectLog, 99, ct);
		await Pipelines.SideEffectsAsync(broken, effectLog, 1, ct);
		check(effects.Samples.Select(static e => e.Message).SequenceEqual(["The post was read.", "There is no such post.", "The post could not be read."]) && effects.Errors.Count == 1, "unions side effects: OnSuccess for the value, OnNone for no row, OnFailure for the failure");

		// Catch with a typed lambda catches that exception type, and only that.
		DbResult<List<Post>> recovered = await DraftJobs.TryCatchTypedAsync(broken, ct);
		DbResult<List<Post>> passedThrough = await broken.Drafts().Try().ToListAsync(ct).Catch((InvalidOperationException ex) => []);
		check(recovered is List<Post> { Count: 0 } && passedThrough.Error is SqliteException, "unions Catch: a lambda that types its parameter catches that exception type, and a failure of another type passes through");

		// The conflict arm of the article matches SQLite's constraint code, because SqlState is null there.
		DbResult<int> duplicate = await posts.Add(new Post(1, 1, "First post again", true)).Try().ExecuteNonQueryAsync(ct);
		check(duplicate.Error is SqliteException { SqliteErrorCode: 19, SqlState: null }, "unions conflict: a duplicate id is SqliteErrorCode 19 and SqlState is null on SQLite");
		Console.WriteLine("info - unions output parameters: compiled, not run (SQL Server only)");
	}
}
