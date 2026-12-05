# Expressive commands

An expressive command is a small object you build with chained calls: pick the SQL (or stored procedure), add parameters, then call a terminal that runs it. The call an application runs again and again is best [declared once](#defining-a-query-once) and bound where it runs; a call you need once is built where you need it, as in [Building a command where you need it](#building-a-command-where-you-need-it).

## Defining a query once

When the same query runs from several places, define it once, with no connection, and bind it where it runs. A `DbQuery` is immutable, so it is safe in a `static readonly` field and shared by every caller. `Using(source)` binds it to a connection, a transaction, a pool or a factory; each `AddParam` returns a new immutable call and leaves the one before it as it was, so a held call can branch.

```csharp
public class PostQueries(IDbConnectionFactory<DbConnection> db)
{
    static readonly DbQuery PostsByAuthor
        = DbQuery.Procedure("dbo.PostsByAuthor");

    // The names come from the variables, as AddParam(author) does on a command.
    public ValueTask<List<Post>> ByAuthorAsync(
        int authorId,
        DateTime day,
        CancellationToken cancellationToken)
        => PostsByAuthor.Using(db)
            .AddParam(authorId)
            .AddParam(day)
            .Map<Post>()
            .ToListAsync(cancellationToken);
}
```

A procedure's parameter names are read through the ADO.NET schema collection `ProcedureParameters` (`DbConnection.GetSchema`) the first time a call needs them, and kept (see [Parameter names are read once](#parameter-names-are-read-once)).

To have the values checked at compile time, declare their type once. It is a `struct` that implements `IEquatable<TParams>` (a `readonly record struct` is the intended shape, and does) whose public properties and fields are the parameters, given in one call that the compiler checks:

```csharp
readonly record struct AuthorDayParams(int AuthorId, DateTime Day);

public class PostQueries(IDbConnectionFactory<DbConnection> db)
{
    static readonly DbQuery<AuthorDayParams> PostsByAuthorTyped
        = DbQuery.Procedure("dbo.PostsByAuthor").Params<AuthorDayParams>();

    public ValueTask<List<Post>> ByAuthorAsync(
        int authorId,
        DateTime day,
        CancellationToken cancellationToken)
        => PostsByAuthorTyped.Using(db)
            .AddParams(new(AuthorId: authorId, Day: day))
            .Map<Post>()
            .ToListAsync(cancellationToken);
}
```

### Map the definition too

`Map<T>()` also works on the definition, before any connection exists. The result, a `MappedDbQuery<T>`, is immutable like the `DbQuery` under it, so it too lives in a `static readonly` field, and the map, with the reader compiled from it, lives with it: there is no separate `RowMap<T>` field to declare. (`DbQuery<TParams>` has the same `Map`, giving a `MappedDbQuery<TParams, T>`.) A class that holds its queries as definitions, then the same class building each command on every call:

[!code-csharp[](../samples/MapFirst.cs#mapfirst_after)]

[!code-csharp[](../samples/MapFirst.cs#mapfirst_before)]

`Using(source)` takes the same four sources and returns the ordinary `MappedQuery<T>` view, with every terminal, `Skip` and `Take`. The parameters can come after `Using`, as above, or before it, and the command is the same either way. The values before the source are held without a connection, so the held call has no terminal: it cannot be read until `Using` gives it a source.

[!code-csharp[](../samples/MapFirst.cs#mapfirst_values_first)]

What the definition fixes is what never changes from one call to the next: the command text (and, on the `DbQuery` before `Map`, `SetTimeout`), the map, and `SingleResult()`, `CancelOnEarlyStop()`, `AsyncReads()`, `SequentialAccess()` and `UsePool(pool, clearOnReturn)`, each of which returns a new definition. A query made from the definition can still apply any of those five switches for one call. What each call chooses is the values and, on the view, `Skip` and `Take`:

[!code-csharp[](../samples/MapFirst.cs#mapfirst_paged)]

A parameter added after `Using` is added to a query that `Using` made from a definition. A query built the other way (`connection.Command(sql).Map<T>()`) takes its parameters on the command, before `Map`: the mapped view has no `AddParam`. A `default` value of one of these types throws the same exception, as the other structs do.

Everything after `Using` is what a command does: `Map<T>()` is the same extension, every terminal and `SingleResult()` apply, the connection is opened late and closed again only if the call opened it, a factory's connection is disposed and a pool's is given back. `SetTimeout(seconds)` on a definition returns a new definition. A `DbQuery` takes the same sources as `Using` does for a command, but only the typed ones: a connection (`DbConnection`), a transaction, an `IDbConnectionPool<TConnection>` or an `IDbConnectionFactory<TConnection>`; a bare `Func<TConnection>` is not one (wrap it in `new DbConnectionFactory<TConnection>(func)`).

A call allocates less than the command builder and within 7 bytes of ADO.NET written by hand (within 23 bytes at a single value). Names are resolved as a command resolves them (see [Name a parameter from its argument](#name-a-parameter-from-its-argument)): `AddParam(authorId)` finds `@author_id`, and the typed form matches each member of the values type the same way and, when the names are known, does not send a member the query does not declare. A text definition finds its `@name` markers once, when it is made; a procedure's names are kept per server and database when its name has a schema, else per connection source (the factory, the pool or the connection, also for a transaction); see [Parameter names are read once](#parameter-names-are-read-once).

### Writes and scalars

A `DbQuery` reads. For one value, `Scalar<T>()` on the definition gives a `ScalarDbQuery<T>`, run with `ExecuteScalarAsync`: the first column of the first row, converted as `Map<T>()` converts a column. A NULL, or no row, is `null` for a nullable or reference `T`, and throws `ValueMappingException` for a non-nullable value type.

A write is a `DbNonQuery`, made with `Text` or `Procedure` and run with `ExecuteNonQueryAsync`, which returns the number of rows affected as the provider reports it (it can be -1, for example for a procedure that sets `NOCOUNT ON`).

[!code-csharp[](../samples/WritesAndScalars.cs#writes_and_scalars)]

Both take the same sources as a query, and their values before or after `Using`; `Params<TParams>()` declares typed values. Set a timeout with `SetTimeout` on a `DbNonQuery`, or on the `DbQuery` before `Scalar<T>()`. A write that sets output parameters is a `DbNonQuery` too: `Output<TOut>()` declares what it reads and `ExecuteReturnAsync<T>()` reads a procedure's return code (see [Output parameters](#output-parameters)). `Output<TOut>()` is on `DbNonQuery` (outputs without rows), `Scalar<T>()` on `DbQuery`; a query that reads rows takes its outputs with a capture on each call (see [Output parameters beside rows](#output-parameters-beside-rows)).

## Building a command where you need it

Not every call is worth declaring. For a one-off, or a command built from what the caller supplies, build it where you need it: simply expressive, with nothing to declare. The factory form (`connectionFactory.Command(sql)` or `connectionFactory.StoredProcedure(name)`) and the connection form (`connection.Command(sql)` or `connection.StoredProcedure(name)`) look the same after the first call. In the samples `author` is a variable (`int author = 42;`). Side by side, row against row:

<div class="side-by-side">
<div>

**Factory form**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_call)]

</div>
<div>

**Connection form**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_own)]

</div>
</div>

In the factory form the command creates, opens and disposes a connection for every terminal. In the connection form the connection is yours: the command opens it only when it is closed, closes only what it opened, and never disposes it. See [who owns the connection](foundation.md#who-owns-the-connection).

A connection pool (`IDbConnectionPool`) is also a valid source, but it is there for a pooling scheme of your own: a pool a particular database needs, or one kept in memory and reused locally. Providers already pool their connections (Microsoft SQL Server included), so with those a factory is the right source and a pool of your own adds nothing.

A command is not safe to share across threads: one built from a single connection throws `InvalidOperationException` if two terminals run at once.

## Which command type you get

| You call it on | You get | Reader type |
|---|---|---|
| `IDbConnection`, `IDbTransaction`, `IDbConnectionFactory` | `ExpressiveCommand` | `IDataReader` |
| `DbConnection`, `DbTransaction`, `IDbConnectionFactory<TConnection>` | `ExpressiveDbCommand` | `DbDataReader` (async reads) |
| `SqlConnection` or a `SqlConnectionFactory` (MSSqlClient package) | `ExpressiveSqlCommand` | `SqlDataReader` |

Choose by what you need: only the last two rows have `Async` terminals, so a service that awaits starts from a `DbConnection` or an `IDbConnectionFactory<TConnection>` (for example `IDbConnectionFactory<DbConnection>`). Pass a `CommandType` as the second argument of `Command` if you need `TableDirect`.

## Parameters

Name a parameter in the way that fits what you have:

- **A variable or a member holds the value:** `AddParam(author)` or `AddParam(search.Author)`. The name comes from the argument. This is the simplest form.
- **A literal, or any other expression, or a compiler older than C# 10:** name it yourself, `AddParam("author", 42)`.
- **An object holds several values:** `AddParams(search)`.

A name you write is sent exactly as written: the library never adds or removes an `@`. Write it without one (`"author"` for `@author`), as the samples do. A name derived from an argument has none either; for a stored procedure it is replaced by the provider's real name, which has one (`@title_contains`). SQLite accepts a name with or without the `@`, as the samples check.

### Name a parameter from its argument

`AddParam(value)` takes the name from the argument, so you do not spell it twice. The argument must be a variable or a chain of members (properties and fields, members of members): `author`, `search.Author`, `order.Customer.Id`. A type-qualified static or constant is a chain too: `DateTime.UtcNow` derives the name `UtcNow` and `string.Empty` derives `Empty`, so name such a value yourself unless that is the name you want. Deriving needs C# 10 or newer; an older compiler gets an `ArgumentException` and must pass the name.

[!code-csharp[](../samples/ExpressiveCommands.cs#param_from_argument)]

For a stored procedure the name is settled when the command runs. The provider reports the procedure's real parameter names (SQL Server does), and each argument is matched to one of them:

1. Exactly, else ignoring case, else ignoring case and underscores: `TitleContains` finds `@title_contains`.
2. Else with one common parameter prefix dropped from the real name (`p_`, `in_`, `i_`, `prm_`, `par_`, `v_`, or a lone `p` before a capital letter): `Author` finds `@p_author` and `@pAuthor`. A field prefix on the argument (`m_author`, `s_author`) is also tried without it.
3. A chain tries its longer endings first, each through all of those steps before the next: `order.Customer.Id` tries `orderCustomerId`, `CustomerId`, then `Id`, so `@customer_id` and `@p_customer_id` are chosen over a bare `@id`.

For example `AddParam(search.Author)` sends `@p_author` when the procedure declares that, `@Author` or `@author` when it declares one of those, and throws when it declares none of them. The prefix step (rule 2) can bind a parameter whose name only starts like a prefix: `Stock` finds `@in_stock`, `Value` finds `@par_value` and `Progress` finds `@in_progress`. When that is not the parameter you mean, name it yourself: `AddParam("stock", stock)`.

When the real names are not available, as with a text command or another provider, the last member is used as written, without an `@`: `Author`. The names are read once and then kept: see [Parameter names are read once](#parameter-names-are-read-once).

A `null` value is sent as a database NULL. A NULL also carries the database type of its argument (`string?` as `String`, `int?` as `Int32`, `byte[]?` as `Binary`), which SQL Server needs to accept a NULL for a typed parameter such as `varbinary`: `AddParam(note)` takes it from the argument, and `AddParam("note", (int?)null)` from the overload. A value of type `object`, or a call that gives the direction by position, has no type to use, so pass one:

[!code-csharp[](../samples/SqlServer.cs#sql_server_null_by_name)]

[!code-csharp[](../samples/SqlServer.cs#sql_server_derived_names)]

`AddParams(source)` sends the public properties and fields of an object. When the procedure's names are known, only the members it declares are sent, under the procedure's real names; a parameter you add with `AddParam`, by name or from an argument, wins over a member. A text command that has `@name` markers is matched against them in the same way, so a member with no marker is not sent. When the names are not known, every member is sent, named as written: a stored procedure on a provider that cannot report its parameter names, or a text command with no `@name` marker. A procedure parameter that no member fills is left alone: it takes its default, or you add it with `AddParam`; a misspelled member is simply not sent. Pass only an object you trust: every declared member is sent, so an object bound from a request can fill a parameter you meant to decide on the server (a tenant, a deleted-rows flag). Add such a value with `AddParam("name", value)`, which wins.

The members are those of the static type of the argument, not of the object's runtime type: a variable typed `object` has no members and sends nothing, an interface sends only its own members, and a `Dictionary<,>` sends its own properties (`Count`, `Keys`) rather than its entries. Pass a variable of the type you mean. Every public readable property is read when you call `AddParams`, even one the procedure does not declare, so a getter that throws or loads lazily runs then. An anonymous object works: `AddParams(new { search.Author, TitleContains = "ode" })`.

An argument that is not a plain member chain (a call, an index, an operator, a literal) throws `ArgumentException` where you wrote it: name the parameter with `AddParam("name", value)`. A name that matches no parameter, or more than one, or two arguments that resolve to the same parameter, throws `InvalidOperationException` that says what you wrote and, when the names are known, what the procedure declares.

#### Parameter names are read once

The first call to a stored procedure asks the database for the procedure's parameter names. Later calls reuse them. Where they are kept depends on the name you give the procedure.

**A name with a schema (`dbo.get_author`) is kept once per server and database,** for the life of the process, for connections of one kind of provider (one connection class): two providers that report the same server and database do not share. Every command and query of the library's own types that runs on a `DbConnection` that reports its server (`DataSource`) and its `Database` finds them there, whichever connection, factory, pool or transaction it was made from, so a connection or a factory you create for each call asks the database once, not every time. Up to 1024 procedures are kept this way; past that, new names are kept as described next, and nothing already kept is dropped. Once that limit has been reached, a shared set that is forgotten (see below) can be replaced for one more call by an older set of the same procedure that a source kept: that call may use it and fail, and the names are read again after it.

**Everything else is kept with the object your connections come from:** the connection factory, the pool, or the connection itself when you start from one. That is a name without a schema (`get_author`: each login resolves it in its own default schema, so it can be a different procedure for each), an answer of no names (see below), a connection that reports no server or no database or is not a `DbConnection`, and a command class of your own that derives from a library command type (what it kept is never given to the library's own commands, nor theirs to it). These names go when that object goes, so a factory kept for the life of the application keeps them for that long. Every command made from the same factory or pool shares them, whether you give it the object or a method of it; a function is told apart by the object its method belongs to: methods of one object are one source, lambdas that capture nothing are one source for their class, and a lambda that captures a local variable or a parameter is a new source each time it is created. A pool that is a struct, passed to `ExpressiveCommand(IDbConnectionPool)`, is boxed again for each command and does not share: pass a class. The key has no login or default schema, so two logins to one server and database share a set when they use the same factory. **For these, keep one factory for the application (static or a singleton):** a factory or a connection you create for each scope or call asks the database every time. One factory keeps the names of up to 1024 procedures; past that it starts over.

Names are kept per server, database, kind of provider and procedure name, the procedure as you wrote it.

A call forgets the names when it cannot be built (for example, an argument matches no parameter, or two match one), or when a `DbException` is thrown once it is built: the database rejecting it, a command timeout, an error while the rows are read, or one from your own code inside the call. The next call reads them again, so an `AddParam(value)` argument the kept names lack fails once and the call after it uses the new names. The failed call is not retried, and its exception reaches you unchanged. Names kept for the whole process are forgotten for every connection: the next call from any of them reads them again. A cancellation reported as `OperationCanceledException`, and failures in reading or converting a value, keep them; SQL Server reports a cancel while a command runs as `SqlException`, which forgets them. So when a parameter is renamed, removed or becomes required while the application runs, calls using the old names fail, with `InvalidOperationException` before they are sent (an argument that matches nothing) or with the database's own error, and calls after a failure use the new names.

One change causes no failure and is therefore not noticed: a new parameter that has a default. A member of an `AddParams` object that would fill it is still not sent, and the procedure uses its default, until the names are read again: after a call that used them fails, or when the application restarts. Change the procedure before you deploy the code that passes the value, or restart the application.

When the database reports no names (the login cannot see the procedure, it declares no parameters, the name has a database part, or the provider cannot report names), that answer is kept with the object your connections come from, never shared, and each argument is sent under the name as written.

Names read inside a transaction are kept even if the transaction rolls back. Give the procedure its schema (`dbo.get_author`): a name without one is resolved by each login's default schema, so it is kept for each source of connections and never shared.

What sharing means for names kept for the whole process:

- **Every login of the process sees them.** They are names, not data. But a name that matches no parameter throws with the list of what the procedure declares, so a login with no right on the procedure can see them there once another login has read them (SQL Server already shows the parameters to a login that may only execute it). The process is the boundary: do not share a process between logins that must not see each other's procedure signatures.
- **A server is told by the name it reports as its `DataSource`.** Two servers that report the same name at different times (a test container on `localhost,1433` that is recreated with another version of the procedures, a failover to a server whose procedures differ) share one entry until a call fails and forgets it, as with any names that have gone stale.
- **A fake connection in a test reports one server and one database.** Every test in the process that uses such a fake shares its names, so a test that counts the lookups depends on the order the tests run in. Give each fake a server name of its own, or leave it empty: an empty one is never shared.
- **The shared set also holds the parameter modes and scales that the [output-parameter check](#output-parameters) reads.** Whichever login needs them first reads them, and every sharer uses what it read until the set is forgotten, as with two logins sharing names.
- **A call that fails for lack of the right to run the procedure forgets the names for everyone.** Other calls read them again; it costs lookups, nothing more.

#### What was sent?

`command.Params` always lists what you added: a name you wrote as written, an argument-derived name as its last member, and the members of an `AddParams` object under their member names. A run never changes it. The real names are worked out in every run, for the connection that run uses, so one command object can run against two databases that name the parameters of a procedure differently. To see what the run sent, give `Execute(command => ...)` a function that reads the provider's command: its `CommandText`, `CommandType` and `Parameters` (name and value of each) already have the real names. The library keeps no log of the statement and has no other hook.

A derived name stays as written when no real names were read: a text command, another provider, a procedure name with a database part (`otherdb.dbo.proc`), a procedure the login cannot see or that does not exist, or one that declares no parameters. Name the parameters yourself when you call a procedure in another database.

### Name a parameter yourself

`AddParam(name, value)` adds an input parameter under the name you give. Overloads accept a database type. `AddParamIf(condition, value)` (or `AddParamIf(condition, name, value)`) adds the parameter only when the condition is true, which keeps the SQL text constant. A false condition adds nothing and does not look at the argument, so a name that could not be derived is an error only when the condition holds:

[!code-csharp[](../samples/ExpressiveCommands.cs#param_if)]

A declared query has fixed text and a fixed set of parameters, so `AddParamIf`, which goes with SQL text that varies with the same condition, belongs to the command form.

### A generated id

To get the id an insert generated, select it in the same command and read it with `ExecuteScalarAsync<T>()` (the statement that returns the id depends on your database; SQLite is shown). `ExecuteReturnAsync<T>()` is only for a procedure's `RETURN` code.

[!code-csharp[](../samples/ExpressiveCommands.cs#generated_id)]

### Return values and output parameters

`ExecuteReturnAsync<T>()` runs the command and returns the value of its return-value parameter, which it adds itself. As with `ExecuteScalarAsync<T>()`, the value is converted to `T` the way `Map<T>()` converts a column: a NULL is `null` for a nullable `T` and throws `ValueMappingException` for a non-nullable value type. A token that is already cancelled fails the call with `OperationCanceledException` before anything runs. A SQL Server stored procedure returns an `int`, its `RETURN` code. A return code comes from a stored procedure called by name: on a text command the provider reports what ADO.NET reports (SQL Server: 0, and `RETURN n` in text is a server error), and the SQL Server package's command refuses it with `InvalidOperationException`. From text, read the code with `EXEC @r = dbo.p` and an output parameter. Declared once, as a `DbNonQuery`, and read on each call:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_return)]

Ad hoc, on a command:

[!code-csharp[](../samples/SqlServer.cs#sql_server_return)]

A result set and the return value are readable on the chain; output parameters are read with `ExecuteOutputAsync` (below). To set a direction yourself, use `ExecuteAsync(command => ...)` with the raw `AddParameter`, `AddParameterType` and `AddReturnParameter` extensions on the command.

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_raw)]

### Output parameters

A write that reads its outputs is declared once with `Output<TOut>()` on a `DbNonQuery`, stored in a `static readonly` field; each call binds it with `Using`, adds its values and reads the outputs with `ExecuteOutputAsync()`. The outputs, and the return code, are read into one model. Each member `Map<TOut>()` would read is an output parameter, and the model is built by the same rules (records, constructors, `required`, conversions, `[NullPolicy]`). The model is checked when the definition is declared, so a model that cannot be read fails there, not on the first call (in a static field, as the inner exception of a `TypeInitializationException`); a name is matched against the procedure's parameters when the call runs.

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_model)]

An ad hoc command does the same: `ExecuteOutputAsync<TOut>()` runs the command and reads the model.

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_model)]

- **Names.** A member finds its parameter as `AddParam(value)` does: through the four tiers when the names are known (a procedure's, or a text's `@name` markers, so `exec dbo.AddPost @id output` works too), else under its own name. `[Column("name")]` names the parameter exactly. A member that matches no parameter, or two members on one parameter, throw `InvalidOperationException` before the command runs.
- **Direction.** A member whose parameter got a value (`AddParam`, `AddParams`) is sent as InputOutput; any other as Output.
- **Return code.** A member named `ReturnValue` reads the return code, which a stored procedure called by name gives (see [Return values and output parameters](#return-values-and-output-parameters) for text). A procedure or text that declares a parameter that name would also match throws: name that member with `[Column]`.
- **Types.** A `DateTime` is sent as `datetime2`, a `DateOnly` as `date` and a `TimeOnly` as `time` (nullable forms too; a `TimeOnly` keeps all seven fraction digits); a `string` or `byte[]` with size -1, so the whole value comes back; a `char` with size 1, so it reads one character (a `char(3)` holding `XYZ` reads `X`: use a `string` for more). A `decimal` needs `[Column(TypeName = "decimal(10,2)")]` (positional records: `[property: Column(...)]`); without it the call throws before it runs.
- **One value.** `Output<T>("name")` on a definition (`ExecuteOutputAsync<T>("name")` on a command) reads one parameter, found the way `AddParam` finds its name (with or without `@`: exactly, else ignoring case, else ignoring case and underscores, else without a common prefix such as `p_`; the exact name wins, and a name that fits two parameters equally well throws, so pass the exact one); `"ReturnValue"` there names a declared parameter, not the return code. A `decimal` needs its precision and scale: `Output<decimal>("total", 19, 4)` for a `decimal(19,4)`, or `OutputDecimal("total", 19, 4)`, which gives a `decimal?` (on a command, `ExecuteOutputAsync<decimal>("total", 19, 4)` and `ExecuteOutputDecimalAsync("total", 19, 4)`). A NULL throws for a `decimal` and is `null` for a `decimal?`, so use the nullable form when the parameter can be NULL. Without the precision and scale a `decimal` throws when the definition is declared (before the command runs, on a command), and only a `decimal` takes them. `ExecuteReturnAsync<T>()` checks its `T` when it is called.
- **Not delivered.** An Output parameter still empty after the call means the response never completed: the call throws `InvalidOperationException`, never a NULL.
- **Checked before the run.** When the procedure's parameter metadata is available (SQL Server, and any provider whose ADO.NET `ProcedureParameters` schema collection answers), a member on a parameter whose mode is `IN` (an input parameter), and a `decimal` member whose scale is lower than the parameter's, throw `InvalidOperationException` before the command runs, naming the member, the parameter and the fix. A higher scale passes, and no precision is checked. The metadata only checks: it never supplies a value, a type or a scale. It is read once per procedure, only for a call that reads an output parameter. Without it the call runs and the provider's own error applies.

One value, and a decimal with its precision and scale:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_named)]

Ad hoc, on a command:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_named)]

Typed values (`Params<TParams>()`) and `Output<TOut>()` combine in either order:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_typed)]

A `decimal` member declares its type in the model:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_decimal)]

There is no blocking form. Known limits:

- An Output parameter sends NULL in, so the procedure's default for it is not used.
- The declared scale of a `decimal` also rounds a value sent in (`1.239` sent as `decimal(10,2)` arrives as `1.24`).
- An InputOutput parameter whose outputs never arrive keeps the value sent: that case cannot be told from a real answer.
- A parameter added with a null value (`AddParam(name, (int?)null, type)`) that is also an output member is sent as InputOutput too, so a lost output cannot be told from a NULL. For a pure output, add no value; add one only when the procedure reads it.
- A member on a parameter the procedure does not declare `OUTPUT` throws before the run when the metadata is known, and is the provider's error when it is not (SQL Server: 8162 for a procedure, 137 for text).
- If the procedure was changed with `ALTER` while the process runs, the remembered metadata is out of date until it is dropped (by a failed call, or by eviction). A parameter changed from `IN` to an output gives one `InvalidOperationException`, and the next call passes; one changed from an output to `IN` reaches the provider's error, and the call after it is checked. If the procedure was changed, call again. A scale lowered by the change is not caught: the value rounds silently, as it does without metadata, until the remembered metadata is dropped.
- A read of the metadata that the provider refuses (System.Data.SqlClient inside a pending transaction, for example) lets the call run, and is read again on every call. A call that keeps failing a check removes the remembered metadata for every caller of that procedure, so their next call reads it again.
- SqlClient reports an error after the outputs are set, and a cancel while the command runs, with its own `SqlException`.
- **A legacy `datetime` output can differ from a row in the last digits.** Outputs are sent as `datetime2`, so a `datetime` that stores `.997` (ticks of 1/300 second) reads back into a `DateTime` as `.9966667`, where a row read of the same value gives `.997`. `smalldatetime` and `datetime2` arrive exactly. To get what a row read gives, pass the value through `new SqlDateTime(value).Value` (from `System.Data.SqlTypes`), or have the procedure declare the output as `datetime2(3)`. Feeding such a value back in as an input lands on the same stored tick.
- Output models use the runtime map, not a generated reader.

### Output parameters beside rows

`ExecuteOutputAsync` and `Output<TOut>()` read a write's outputs alone. To read rows and outputs from one call, capture the outputs on the call: `CaptureOutput` (a model, one value, or a `decimal` with its precision and scale, as `Output<TOut>()` takes them), `CaptureOutputDecimal` and `CaptureReturn` give a `DbCapture<T>` as an `out` argument, and the call's async terminal fills it. Await the capture after the terminal.

The definition is declared once, in a `static readonly` field, and each call binds it with `Using`, adds its values, and then captures. A capture is per call, after `Using` and the parameters, and never on the stored definition: it is filled once, so a definition that held one could run only once.

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_capture_list)]

Ad hoc, a capture goes on the command:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_capture_list)]

A capture takes the name of its variable: `CaptureOutput(out DbCapture<int> total)` reads the parameter `@total`, found by the four tiers a name is matched by (exactly, ignoring case, ignoring case and underscores, without a common prefix), so a variable `totalCount` finds `@total_count`. A local declared in the call, a local declared earlier and a field (`out this.total`) all name it. A field holds one call's capture, so use it for one call at a time. When the variable's name differs, pass the name last: `CaptureOutput(out DbCapture<int> count, "total")`. A discard (`out _`), an element access (`out totals[0]`) and a null name derive no name, and throw with that fix. A capture of a model needs no name: its members name the parameters, as they do for `Output<TOut>()`. The compiler fills the name from the variable in C# 10 and later; with an older language version, pass the name last.

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_names)]

Several outputs in one capture are a model:

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_capture_model)]

A write and a scalar capture the same way, and their terminal returns the rows affected, or the value, beside the outputs. A decimal takes its precision and scale: `CaptureOutput(out DbCapture<decimal> total, 19, 4)`, or `CaptureOutputDecimal(out DbCapture<decimal?> total, 19, 4)` for a NULL. A call that already reads its outputs (`Output<TOut>()`) takes no capture; it reads them itself.

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_capture_write)]

The return code comes from a stored procedure called by name; on text the provider reports what ADO.NET reports (see [Return values and output parameters](#return-values-and-output-parameters)):

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_capture_return)]

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_capture_return)]

A stream fills its captures when the loop ends, and a `break` still fills them: the read is closed, not canceled, and closing it waits for the server to send the rest of the response. The stall timeout does not bound that wait, so a large or slow response keeps the loop's exit waiting; a token you passed (to the call, the enumerator or the command) still cancels the read, and the capture is then canceled. If a stream may stop early and you cannot wait, do not capture on it: read the outputs with `ExecuteOutputAsync`. Await the capture after the loop; awaiting it inside the loop throws, since the loop would wait on itself (`AsTask()` there hands it to code that runs later):

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_def_capture_stream)]

[!code-csharp[](../samples/OutputParameters.cs#sql_server_output_capture_stream)]

- **Once.** A command, a query or a bound call that carries a capture runs once: a second run throws, and needs a new capture. A query made by `Map` shares the command's capture: the first run, by either route, fills it.
- **Async only.** A synchronous terminal, `ExecuteAsync(command => ...)`, `CancelOnEarlyStop()` and `ExecuteOutputAsync` beside a capture throw `InvalidOperationException`; so does `ExecuteReturnAsync` beside `CaptureReturn`.
- **Checked at the call.** A type that cannot be read and two captures of one output (the same name twice, or a model beside another capture) throw at the capture call, before anything runs; a command capture added after a query was made from it, and conflicting with the query's own, throws when the terminal or stream is called. A run fills every capture its command has when it starts, a later one included; a stream or buffer takes them when it is made.
- **Not on a command that re-implements `IExecuteReader`.** A capture reads through the library's reader, which such a command replaces, so it is refused: a capture on the query throws `NotSupportedException` at the call, and one on the command is refused when a mapped query over it runs, with `InvalidOperationException`, before anything executes; the command's own terminals do not use the re-implemented reader. Read the outputs with `ExecuteOutputAsync` instead.
- **How it completes.** With the value; with the run's error, or the conversion's (the terminal's own result is not affected); canceled with the caller's token; or with `InvalidOperationException` when the outputs never arrived. Awaiting it before the terminal was called throws, and its `GetResult` never blocks.

## Terminals

| Terminal | Returns |
|---|---|
| `ExecuteNonQueryAsync(token)` | Rows affected |
| `ExecuteScalarAsync<T>(token)`, `ExecuteScalarAsync(value => ..., token)`, `ExecuteScalarAsync(token)` | The first column of the first row: [which form](#which-scalar-form) |
| `ExecuteReturnAsync<T>(token)` | The value of the return-value parameter: [see above](#return-values-and-output-parameters) |
| `ExecuteOutputAsync<TOut>(token)`, `ExecuteOutputAsync<T>(name, token)`, `ExecuteOutputAsync<T>(name, precision, scale, token)`, `ExecuteOutputDecimalAsync(name, precision, scale, token)` | Output parameters and the return code as a model, or one output parameter: [see above](#output-parameters) |
| `ExecuteAsync(command => ...)` | Whatever your function returns, given the raw command with its text, parameters and timeout applied: use it for a call the other terminals do not wrap |
| `ExecuteReaderAsync(reader => ..., token)` | Whatever your function returns, given the live reader |
| `Map<T>()` then a terminal | Mapped objects, or one value per row such as `int` read from the first column: see [Mapping rows to objects](mapping.md) and [One value per row](mapping.md#one-value-per-row) |
| `Map<T>()` then `ToChannelReader()` or `AsSourceBlock()` | See [Channels and Dataflow](channels-and-dataflow.md) |

The blocking forms (the same names without `Async`) are in the `Open.Database.Extensions.Synchronous` namespace: add `using Open.Database.Extensions.Synchronous;` to call them. The `Async` terminals need no extra `using`.

`Map<T>()` reads one column as easily as a model; the token goes last:

[!code-csharp[](../samples/ExpressiveCommands.cs#single_value_async)]

The `Async` terminals honor the command's cancellation token (`UseCancellationToken(token)`); `ExecuteNonQueryAsync` and `ExecuteScalarAsync` are on `ExpressiveDbCommand` and `ExpressiveSqlCommand`. `SetTimeout(seconds)` sets the command timeout. The default is 60 seconds. On SQL Server the lookup of a stored procedure's parameter names uses the same timeout. A failed lookup throws the provider's own exception (a `SqlException` stays a `SqlException`, so a retry policy still sees it), with the procedure's name in `Exception.Data["Procedure"]`.

`UseCancellationToken(token)` sets a token for the command. A token passed to an async terminal such as `ToListAsync(token)` is combined with it, and either one cancels the call. The `Async` terminals of the command itself (`ExecuteNonQueryAsync`, `ExecuteScalarAsync`, `ExecuteReaderAsync`, `ExecuteReturnAsync`, `ExecuteOutputAsync`, `ExecuteOutputDecimalAsync`) take a `CancellationToken` too, and it is combined with this one. The call then stops with `OperationCanceledException`, except that a provider may report a cancellation that arrives while the command is executing as its own exception (SQL Server's `SqlException`, "Operation cancelled by user"); the library does not translate it. The token covers opening the connection, looking up stored-procedure parameter names, executing the command and reading the rows.

### Sequential access, for very large values

The library reads with the default access mode, in which SqlClient reads a whole row into memory before your code reads it. `SequentialAccess()` asks for `CommandBehavior.SequentialAccess` instead: the provider streams the row, and each column can be read once, in ascending order. Use it for very large text or binary values, above all one value copied as a stream:

[!code-csharp[](../samples/ExpressiveCommands.cs#sequential_stream)]

- On a command, it applies to every reader the command opens: a reader callback, the `Map` terminals and `LoadTable`.
- It is also on every mapped view and definition: `command.Map<T>().SequentialAccess()`.
- A selector given to `Map` must read the columns in ascending order, or the provider throws. `Map<T>()`, `AsObjectArrays()` and `AsDictionaryRows()` read in column order, so they work with it.
- With [`AsyncReads()`](async-reads.md) and a very large value, opt in: without it, SqlClient read one 100 MB value [far more slowly](benchmarks/slow-links-and-large-values.md#one-100-mb-value) with `ReadAsync`.

### Which scalar form

- **`ExecuteScalarAsync<T>()`** for the value as `T`; it converts the way `Map<T>()` does (a `bigint` read as `int`). No rows and a `NULL` are both `null` for a type that takes null (`int?`, `string`), and both throw `ValueMappingException` for a non-nullable value type, so ask for `int?` and give the default yourself: `(await command.ExecuteScalarAsync<int?>(token)) ?? -1`.
- **`ExecuteScalarAsync(value => ...)`** to convert in your own way. The function takes the provider's value as an `object?` (`Func<object?, T>`): `null` for a `NULL` or no rows, never `DBNull`.
- **`ExecuteScalarAsync()`** for the raw value: `DBNull.Value` for a `NULL`, `null` for no rows.
- **`Map<T>()` then `ToListAsync(token)`** (or `ToArrayAsync(token)`, ...) for many rows of one column: it converts like a property, as `ExecuteScalarAsync<T>()` does. See [One value per row](mapping.md#one-value-per-row).

`ExecuteScalarAsync<T>()` converts the value the provider returns the way `Map<T>()` converts a column. A value that is already a `T` is returned as it is. An integer converts to another integer type with a range check (a `bigint` read as `int`, an `int` read as `long`), and any other value is converted by the same code `Map<T>()` uses (a `numeric`, which is a `decimal`, read as `long`). A value that cannot be converted, or does not fit, throws `ValueMappingException` with the conversion's own error inside. A `NULL` or no row into a non-nullable value type throws `ValueMappingException`; ask for the nullable type, `int?` or `long?`, when a NULL or no row is expected.

Declared, a scalar is a `ScalarDbQuery<T>` and a write is a `DbNonQuery`. `Scalar<T>()` converts as `ExecuteScalarAsync<T>()` does: a `bigint` read as `int`, a value that does not fit throws `ValueMappingException`, and no rows and `NULL` are `null` for a type that takes null and throw for one that does not. The form that converts in your own way (`ExecuteScalarAsync(value => ...)`) is a command-level call, with no declared counterpart.

[!code-csharp[](../samples/Defined.cs#defined_scalars)]

Or, simply expressive, on a command:

[!code-csharp[](../samples/ExpressiveCommands.cs#scalar_read_as_int)]

[!code-csharp[](../samples/ExpressiveCommands.cs#scalar_and_nonquery)]

[!code-csharp[](../samples/ExpressiveCommands.cs#scalar_convert)]
