using System.Data.Common;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// The controller of the Unions article, written today and with .Try().
// UnionsChecks runs both on a test server.
[ApiController]
[Route("today/mvc/posts")]
[System.Diagnostics.CodeAnalysis.SuppressMessage("Roslynator", "RCS1084:Use coalesce expression instead of conditional expression", Justification = "A post and a NotFound result have no common type, so ?? does not compile.")]
public sealed class TodayPostsController(PostCommands posts, ILogger<PostCommands> log) : ControllerBase
{
	#region unions_mvc_today
	[HttpGet("{id:int}")]
	public async Task<ActionResult<Post>> Get(int id, CancellationToken ct)
	{
		try
		{
			Post? post = await posts.ById(id).SingleOrDefaultAsync(ct);
			return post is null ? NotFound() : post;
		}
		catch (DbException ex)
		{
			log.LogError(ex, "The post could not be read.");
			return Problem(statusCode: 500);
		}
	}
	#endregion
}

[ApiController]
[Route("try/mvc/posts")]
public sealed class TryPostsController(PostCommands posts, ILogger<PostCommands> log) : ControllerBase
{
	#region unions_mvc_try
	[HttpGet("{id:int}")]
	public async Task<ActionResult<Post>> Get(int id, CancellationToken ct)
		=> await posts.ById(id)
			.Try().SingleAsync(ct)
			.OnFailure(log, Log.PostNotRead) switch
			{
				Post post => post,
				None => NotFound(),
				Exception => Problem(statusCode: 500),
			};
	#endregion
}
