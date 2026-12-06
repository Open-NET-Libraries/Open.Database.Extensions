# Parameters

Parameters named from their arguments, named by you, a generated id.

Name a parameter in the way that fits what you have:

- **A variable or a member holds the value:** `AddParam(author)` or `AddParam(search.Author)`. The name comes from the argument. This is the simplest form.
- **A literal, or any other expression, or a compiler older than C# 10:** name it yourself, `AddParam("author", 42)`.
- **An object holds several values:** `AddParams(search)`.

A name you write is sent exactly as written: the library never adds or removes an `@`. Write it without one (`"author"` for `@author`), as the samples do. A name derived from an argument has none either; for a stored procedure it is replaced by the provider's real name, which has one (`@title_contains`). SQLite accepts a name with or without the `@`, as the samples check.

### Name a parameter from its argument

`AddParam(value)` takes the name from the argument, so you do not spell it twice. The argument must be a variable or a chain of members (properties and fields, members of members): `author`, `search.Author`, `post.Author.Id`. A type-qualified static or constant is a chain too: `DateTime.UtcNow` derives the name `UtcNow` and `string.Empty` derives `Empty`, so name such a value yourself unless that is the name you want. Deriving needs C# 10 or newer; an older compiler gets an `ArgumentException` and must pass the name.

[!code-csharp[](../samples/ExpressiveCommands.cs#param_from_argument)]

For a stored procedure the name is settled when the command runs. The provider reports the procedure's real parameter names (SQL Server does), and each argument is matched to one of them:

1. Exactly, else ignoring case, else ignoring case and underscores: `TitleContains` finds `@title_contains`.
2. Else with one common parameter prefix dropped from the real name (`p_`, `in_`, `i_`, `prm_`, `par_`, `v_`, or a lone `p` before a capital letter): `Author` finds `@p_author` and `@pAuthor`. A field prefix on the argument (`m_author`, `s_author`) is also tried without it.
3. A chain tries its longer endings first, each through all of those steps before the next: `post.Author.Id` tries `postAuthorId`, `AuthorId`, then `Id`, so `@author_id` and `@p_author_id` are chosen over a bare `@id`.

For example `AddParam(search.Author)` sends `@p_author` when the procedure declares that, `@Author` or `@author` when it declares one of those, and throws when it declares none of them. The prefix step (rule 2) can bind a parameter whose name only starts like a prefix: `Views` finds `@in_views`, `Value` finds `@par_value` and `Progress` finds `@in_progress`. When that is not the parameter you mean, name it yourself: `AddParam("views", views)`.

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

Names read inside a transaction are kept even if the transaction rolls back. Give the procedure its schema (`dbo.get_author`): a name without one is resolved by each login's default schema, so it is never shared.

What sharing means for names kept for the whole process:

- **Every login of the process sees them.** They are names, not data. But a name that matches no parameter throws with the list of what the procedure declares, so a login with no right on the procedure can see them there once another login has read them (SQL Server already shows the parameters to a login that may only execute it). The process is the boundary: do not share a process between logins that must not see each other's procedure signatures.
- **A server is told by the name it reports as its `DataSource`.** Two servers that report the same name at different times (a test container on `localhost,1433` that is recreated with another version of the procedures, a failover to a server whose procedures differ) share one entry until a call fails and forgets it, as with any names that have gone stale.
- **A fake connection in a test reports one server and one database.** Every test in the process that uses such a fake shares its names, so a test that counts the lookups depends on the order the tests run in. Give each fake a server name of its own, or leave it empty: an empty one is never shared.
- **The shared set also holds the parameter modes and scales that the [output-parameter check](output-parameters.md) reads.** Whichever login needs them first reads them, and every sharer uses what it read until the set is forgotten, as with two logins sharing names.
- **A call that fails for lack of the right to run the procedure forgets the names for everyone.** Other calls read them again; it costs lookups, nothing more.

#### What was sent?

`command.Params` always lists what you added: a name you wrote as written, an argument-derived name as its last member, and the members of an `AddParams` object under their member names. A run never changes it. The real names are worked out in every run, for the connection that run uses, so one command object can run against two databases that name the parameters of a procedure differently. To see what the run sent, give `ExecuteAsync(command => ...)` a function that reads the provider's command and returns a `ValueTask`: its `CommandText`, `CommandType` and `Parameters` (name and value of each) already have the real names. The library keeps no log of the statement and has no other hook.

A derived name stays as written when no real names were read: a text command, another provider, a procedure name with a database part (`otherdb.dbo.proc`), a procedure the login cannot see or that does not exist, or one that declares no parameters. Name the parameters yourself when you call a procedure in another database.

### Name a parameter yourself

`AddParam(name, value)` adds an input parameter under the name you give. Overloads accept a database type. `AddParamIf(condition, value)` (or `AddParamIf(condition, name, value)`) adds the parameter only when the condition is true, which keeps the SQL text constant. A false condition adds nothing and does not look at the argument, so a name that could not be derived is an error only when the condition holds:

[!code-csharp[](../samples/ExpressiveCommands.cs#param_if)]

A declared query has fixed text and a fixed set of parameters, so `AddParamIf`, which goes with SQL text that varies with the same condition, belongs to the command form.

### A generated id

To get the id an insert generated, select it in the same command and read it with `ExecuteScalarAsync<T>()` (the statement that returns the id depends on your database; SQLite is shown). `ExecuteReturnAsync<T>()` is only for a procedure's `RETURN` code.

[!code-csharp[](../samples/ExpressiveCommands.cs#generated_id)]
