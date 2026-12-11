# Enforcing ODX patterns in a team

A team that chooses to open connections, run transactions and build commands through ODX can have the compiler warn where code does one of these by hand.

This is optional, the team's choice. ODX supports plain ADO.NET: its [reader and command helpers](reader-and-command-helpers.md) work on connections and commands you make yourself.

## Set it up

Add [Microsoft.CodeAnalysis.BannedApiAnalyzers](https://www.nuget.org/packages/Microsoft.CodeAnalysis.BannedApiAnalyzers):

```sh
dotnet add package Microsoft.CodeAnalysis.BannedApiAnalyzers
```

Save this as `BannedSymbols.txt` beside the project file:

[!code[](../samples/BannedSymbols.txt)]

Name it in the project:

```xml
<ItemGroup>
  <AdditionalFiles Include="BannedSymbols.txt" />
</ItemGroup>
```

A banned call then gives warning `RS0030` with the line's message:

```text
warning RS0030: The symbol 'SqlConnection.CreateCommand()' is banned in this project: Use connection.Command(sql), or DbQuery or DbNonQuery with Using(connection). In a transaction, use transaction.Command(sql) or Using(transaction)
```

To make it an error, add to `.editorconfig`:

```ini
[*.cs]
dotnet_diagnostic.RS0030.severity = error
```

## What to know

- **The list is written for `Microsoft.Data.SqlClient`.** Its `DbConnection` lines also catch the members another provider inherits. A member that a provider's connection declares itself needs a line of its own: with `Microsoft.Data.Sqlite`, `Open`, `OpenAsync` and `BeginTransactionAsync` are caught; `new SqliteConnection`, `new SqliteCommand`, `BeginTransaction` (any form) and `CreateCommand()` are not.
- **A line that names no real symbol is ignored without a warning.** Try each line you add.
- **Where code means to do it by hand**, turn the warning off there with `#pragma warning disable RS0030`. Examples are a `DbConnectionFactory<T>` of your own, whose function has to make the connection, and opening a connection yourself to [tell open failures apart](who-owns-the-connection.md#when-opening-fails).
