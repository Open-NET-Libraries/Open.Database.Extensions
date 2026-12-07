# API reference

The reference is generated from the code and its XML documentation on every build, using the `net11.0` target. The `netstandard2.0` and `netstandard2.1` builds expose the same public API except where the shims differ (see the PublicAPI files in the repository).

| Package | What it adds |
|---|---|
| `Open.Database.Extensions.Core` | Expressive commands, `DbQuery` and `Map<T>()`, for any ADO.NET provider. Provider-agnostic. |
| `Open.Database.Extensions.Channel` | Reading into `System.Threading.Channels` channels. |
| `Open.Database.Extensions.Dataflow` | Reading into TPL Dataflow blocks. |
| `Open.Database.Extensions.Unions` | `.Try()` and a result you `switch` on: `First`, `Single` and `Scalar` can give the value, no row, or the exception; every other call gives the value or the exception. Needs .NET 11. |
| `Open.Database.Extensions.MSSqlClient` | `SqlConnectionFactory` and SQL Server specializations on `Microsoft.Data.SqlClient`. |

Start from the [namespaces](xref:Open.Database.Extensions) in the table of contents.
