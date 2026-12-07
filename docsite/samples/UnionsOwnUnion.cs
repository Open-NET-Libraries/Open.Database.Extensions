using Open.Database.Extensions;

namespace Samples.Unions;

// The own-union example of the Unions article: a result whose value is one of two cases of PostState.
public static class PostStates
{
	public static async Task<string> DescribeAsync(PostCommands posts, int id, CancellationToken ct)
	{
		#region unions_own_union
		string text = await posts.StateById(id)
			.Try().SingleAsync(ct) switch
			{
				PostState and Published post => $"Published: {post.Title}",
				PostState and Draft draft => $"Draft {draft.Id}",
				None => "No such post.",
				Exception => "The post could not be read.",
			};
		#endregion

		return text;
	}
}
