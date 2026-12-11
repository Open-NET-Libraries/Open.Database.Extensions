// The "A large JSON column" article.
// Program.cs runs it when SQL Server LocalDB can be reached.
#region json_column
#nullable enable
using System;
using System.Buffers;
using System.Data;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Open.Database.Extensions;

namespace Samples;

public static class JsonColumn
{
	// Deserializes column 0 of the first row without making a string.
	// No row, or NULL, gives default. Needs the MSSqlClient package.
	// The reads see only this token, not the one of UseCancellationToken.
	public static ValueTask<T?> ReadJsonAsync<T>(
		this ExpressiveSqlCommand command,
		JsonSerializerOptions options,
		CancellationToken cancellationToken)
		=> command.ExecuteReaderAsync(
			async ValueTask<T?> (reader) =>
			{
				if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
					|| await reader.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false))
				{
					return default;
				}

				char[] buffer = ArrayPool<char>.Shared.Rent(8 * 1024);
				try
				{
					int length = 0, read;
					while ((read = (int)reader.GetChars(0, length, buffer, length, buffer.Length - length)) != 0)
					{
						length += read;
						if (length < buffer.Length) continue;

						char[] bigger = ArrayPool<char>.Shared.Rent(buffer.Length * 2);
						buffer.AsSpan(0, length).CopyTo(bigger);
						ArrayPool<char>.Shared.Return(buffer);
						buffer = bigger;
					}

					return JsonSerializer.Deserialize<T>(buffer.AsSpan(0, length), options);
				}
				finally
				{
					ArrayPool<char>.Shared.Return(buffer);
				}
			},
			CommandBehavior.SequentialAccess,
			cancellationToken);
}
#endregion

public static class JsonColumnUse
{
	#region json_column_use
	public static ValueTask<Post?> PostAsync(
		SqlConnectionFactory connectionFactory,
		int id,
		CancellationToken cancellationToken)
		=> connectionFactory
			.Command("select dbo.PostJson(@id)")
			.AddParam(id)
			.ReadJsonAsync<Post>(JsonSerializerOptions.Web, cancellationToken);
	#endregion
}
