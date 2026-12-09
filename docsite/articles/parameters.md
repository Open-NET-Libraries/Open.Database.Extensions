# Parameters

Parameters named from their arguments, named by you, [given a type](#give-a-parameter-its-type), a generated id.

Name a parameter in the way that fits what you have:

- **A variable or a member holds the value:** `AddParam(author)` or `AddParam(search.Author)`. The name comes from the argument. This is the simplest form.
- **A literal, or any other expression, or a compiler older than C# 10:** name it yourself, `AddParam("author", 42)`.
- **An object holds several values:** `AddParams(search)`.

A name you write is sent exactly as written: the library never adds or removes an `@`. Write it without one (`"author"` for `@author`), as the samples do. A name derived from an argument has none either; for a stored procedure it is replaced by the provider's real name, which has one (`@title_contains`). SQLite accepts a name with or without the `@`, as the samples check.

## Name a parameter from its argument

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

### Parameter names are read once

The first call to a stored procedure that derives a parameter name or uses `AddParams` asks the database for the procedure's parameter names. So can a call that writes every name, on a definition with `ParamType`, to [check the declared names](#misspelled-paramtype-names). Later calls reuse them. Where they are kept depends on the name you give the procedure.

To skip the read, name every parameter yourself: `AddParam("author", author)`. Such a call sends its inputs as you wrote them: they [take nothing from the procedure's declarations](#the-procedures-declarations). A `DbQuery` or `DbNonQuery` call that does so reads nothing either, unless its definition has `ParamType` or the call reads output parameters or a return code.

**A name with a schema (`dbo.get_author`) is kept once per server and database,** for the life of the process, for connections of one kind of provider (one connection class): two providers that report the same server and database do not share. Every command and query of the library's own types that runs on a `DbConnection` that reports its server (`DataSource`) and its `Database` finds them there, whichever connection, factory, pool or transaction it was made from, so a connection or a factory you create for each call asks the database once, not every time. Up to 1024 procedures are kept this way; past that, new names are kept as described next, and nothing already kept is dropped. Once that limit has been reached, a shared set that is forgotten (see below) can be replaced for one more call by an older set of the same procedure that a source kept: that call may use it and fail, and the names are read again after it.

**Everything else is kept with the object your connections come from:** the connection factory, the pool, or the connection itself when you start from one. That is a name without a schema (`get_author`: each login resolves it in its own default schema, so it can be a different procedure for each), an answer of no names (see below), a connection that reports no server or no database or is not a `DbConnection`, and a command class of your own that derives from a library command type (what it kept is never given to the library's own commands, nor theirs to it). These names go when that object goes, so a factory kept for the life of the application keeps them for that long. Every command made from the same factory or pool shares them, whether you give it the object or a method of it; a function is told apart by the object its method belongs to: methods of one object are one source, lambdas that capture nothing are one source for their class, and a lambda that captures a local variable or a parameter is a new source each time it is created. A pool that is a struct, passed to `ExpressiveCommand(IDbConnectionPool)`, is boxed again for each command and does not share: pass a class. The key has no login or default schema, so two logins to one server and database share a set when they use the same factory. **For these, keep one factory for the application (static or a singleton):** a factory or a connection you create for each scope or call asks the database every time. One factory keeps the names of up to 1024 procedures; past that it starts over.

Names are kept per server, database, kind of provider and procedure name, the procedure as you wrote it. With a [provider package that reads declarations](#sql-server), the same read gives each parameter's declared type and size, and they are kept, shared and forgotten with the names.

A call forgets the names when it cannot be built (for example, an argument matches no parameter, or two match one), when the provider's execute call of a `DbQuery` or `DbNonQuery` call throws anything (SqlClient refusing a value, for example), or when a `DbException` is thrown once it is built, except a timeout or deadlock (and, on .NET 10 and later, a failure the provider marks transient). Such a `DbException` can be the database rejecting the call, an error while the rows are read, or one from your own code inside the call. Recognizing a timeout or a deadlock takes a provider package ([SQL Server](#failures-that-keep-the-names)); without one, they keep the names only on .NET 10 and later, when the provider marks them transient. The next call reads the names again, so an `AddParam(value)` argument the kept names lack fails once and the call after it uses the new names. The failed call is not retried, and its exception reaches you unchanged. Names kept for the whole process are forgotten for every connection: the next call from any of them reads them again. A `ParamException`, a cancellation reported as `OperationCanceledException`, and failures in reading or converting a value, keep them; SQL Server reports a cancel while a command runs as `SqlException`, which forgets them. So when a parameter is renamed, removed or becomes required while the application runs, calls using the old names fail, with `InvalidOperationException` before they are sent (an argument that matches nothing) or with the database's own error, and calls after a failure use the new names.

One change causes no failure and is therefore not noticed: a new parameter that has a default. A member of an `AddParams` object that would fill it is still not sent, and the procedure uses its default, until the names are read again: after a failure that forgets them, or when the application restarts. Change the procedure before you deploy the code that passes the value, or restart the application.

When the database reports no names (the login cannot see the procedure, it declares no parameters, the name has a database part, or the provider cannot report names), that answer is kept with the object your connections come from, never shared, and each argument is sent under the name as written.

Names read inside a transaction are kept even if the transaction rolls back. Give the procedure its schema (`dbo.get_author`): a name without one is resolved by each login's default schema, so it is never shared.

What sharing means for names kept for the whole process:

- **Every login of the process sees them.** They are names, not data. But a name that matches no parameter throws with the list of what the procedure declares, so a login with no right on the procedure can see them there once another login has read them (SQL Server already shows the parameters to a login that may only execute it). The process is the boundary: do not share a process between logins that must not see each other's procedure signatures.
- **A server is told by the name it reports as its `DataSource`.** Two servers that report the same name at different times (a test container on `localhost,1433` that is recreated with another version of the procedures, a failover to a server whose procedures differ) share one entry until a call fails and forgets it, as with any names that have gone stale.
- **A fake connection in a test reports one server and one database.** Every test in the process that uses such a fake shares its names, so a test that counts the lookups depends on the order the tests run in. Give each fake a server name of its own, or leave it empty: an empty one is never shared.
- **The shared set also holds the parameter modes and scales that the [output-parameter check](output-parameters.md) reads.** Whichever login needs them first reads them, and every sharer uses what it read until the set is forgotten, as with two logins sharing names.
- **A call that fails for lack of the right to run the procedure forgets the names for everyone.** Other calls read them again; it costs lookups, nothing more.

### What was sent?

`command.Params` always lists what you added: a name you wrote as written, an argument-derived name as its last member, and the members of an `AddParams` object under their member names. A run never changes it. The real names are worked out in every run, for the connection that run uses, so one command object can run against two databases that name the parameters of a procedure differently. To see what the run sent, give `ExecuteAsync(command => ...)` a function that reads the provider's command and returns a `ValueTask`: its `CommandText`, `CommandType` and `Parameters` (name and value of each) already have the real names. The library keeps no log of the statement and has no other hook.

A derived name stays as written when no real names were read: a text command, another provider, a procedure name with a database part (`otherdb.dbo.proc`), a procedure the login cannot see or that does not exist, or one that declares no parameters. Name the parameters yourself when you call a procedure in another database.

## Name a parameter yourself

`AddParam(name, value)` adds an input parameter under the name you give. Overloads accept a [database type](#give-a-parameter-its-type). `AddParamIf(condition, value)` (or `AddParamIf(condition, name, value)`) adds the parameter only when the condition is true, which keeps the SQL text constant. A false condition adds nothing and does not look at the argument, so a name that could not be derived is an error only when the condition holds:

[!code-csharp[](../samples/ExpressiveCommands.cs#param_if)]

A declared query has fixed text and a fixed set of parameters, so `AddParamIf`, which goes with SQL text that varies with the same condition, belongs to the command form.

## Give a parameter its type

Without a type, the provider infers one from the value. Declare the type once, on the stored definition, with `ParamType`:

[!code-csharp[](../samples/TypedParameters.cs#param_type_definition)]

`ParamType(name, DbType, size, precision, scale)` is on `DbQuery` and `DbNonQuery` (call it before `Map`) and returns a new definition. It applies however the value is added: by name, from an argument, or by `AddParams`. The name is matched ignoring case and a leading `@`. On a stored definition it adds no allocation per call.

`ParamType(name, parameter => ...)` configures the provider's `DbParameter` for what a type and size cannot say. It runs after everything else, may change anything, and what it sets is not checked. A name may have a type and a delegate. The delegate runs on every call, so it must be safe for concurrent use. Keep such a definition in a `static` field: delegates are compared by reference.

### Who decides what

**What you state wins. What you leave out, the procedure answers, when the library has read it.**

There are three facts: the type, the size, and precision with scale (one fact). Each comes from the first of these that states it:

1. The call: `AddParam(name, value, DbType, ...)`.
2. The definition: `ParamType`.
3. The stored procedure's declaration, with a [provider package](#sql-server): the type and the size, never precision or scale.
4. Otherwise the value decides, as with no type at all.

[!code-csharp[](../samples/TypedParameters.cs#param_type_size)]

A stated type and size need only `Core`. The procedure's size needs the [provider package](#sql-server) and a [call that reads the procedure](#the-procedures-declarations).

- A size of 0, and a precision or scale of `null`, are not stated. A size of -1 is max, as in ADO.NET: a stated size like any other. To send a different size than the procedure declares, state it.
- A size, or precision and scale, is taken from a later source only when its type is of the same family as the type in use: both text, both binary, both decimal, or the very same type. A `ParamType` size is not used when the call states `Binary` for a text declaration.
- Give precision and scale together, or neither. One alone is written to the parameter, the other is left unset, and nothing fills it.

### Type a parameter on the call

[!code-csharp[](../samples/TypedParameters.cs#param_type_on_call)]

The typed form always takes the name: `AddParam(title, DbType.AnsiString)` is `AddParam(name, value)`, and sends a parameter named by the content of `title`. A `null` literal needs its type written, `(string?)null`. What the call states wins over `ParamType`, fact by fact; what it leaves out still comes from it. A literal `0` written where the type goes compiles as `DbType.AnsiString`.

Prefer `ParamType` for a type that does not change. A stored definition remembers up to 32 distinct combinations of name, type, size, precision and scale given on calls, and a remembered one adds no allocation (a size computed from each value makes a new combination each time). Past 32, each typed parameter adds 48 bytes per call. **On a definition made for each call,** types given on the call add 80, 264 and 728 bytes per call for 1, 3 and 7 typed parameters. Use a stored definition.

The command form (`Command(...)`, `StoredProcedure(...)`) takes the same facts: `AddParam(name, value, type, size, precision, scale)`, `AddParamIf`, and `Size`, `Precision` and `Scale` on `Param`. A stated size is checked there too. A command has no `ParamType` and takes nothing from the procedure's declaration.

### A size you state is checked

A `string`, `char[]` or `byte[]` value longer than a size you stated throws `ParamException` before anything is sent. This is stricter than ADO.NET, which cuts the value.

- A typed `AddParam` that states the size throws on that line. A size from `ParamType` throws when the command is built, from the call that runs it.
- Text is counted in characters, binary in bytes ([multi-byte `varchar`](#text-in-a-multi-byte-code-page) differs on the server).
- The value's runtime type is what is measured, so a string passed as `object` is checked. A stream, a reader, `ReadOnlyMemory<char>`, `ArraySegment<byte>` or a provider's own type is passed on unmeasured.
- A name that is also a declared [output](output-parameters.md) is sent as input and output. The value going in is checked; a string or binary one is sent as max, so the value coming back is not cut.
- A `ParamType` for a name that is only an output does nothing: how an output parameter is declared comes from the output itself.

### A size from the procedure

A size the library read from the procedure may be out of date, so a longer value does not throw at once. The procedure is read again:

- The value fits the new size: it is sent.
- It is still too long: `ParamException`.
- The read fails or no longer gives a size, or the call is in a transaction (a `DbTransaction` source or an ambient `TransactionScope`): nothing is thrown. The call is sent with nothing taken from the procedure, for any parameter, and the database decides. What you stated is still sent.

Each over-long value reads again. A parameter widened while the application runs is picked up by the first long value. A narrowed one is not noticed until the declarations are read again, and until then the database cuts or rejects a value that fits only the old size: when you narrow a parameter, change the procedure before you deploy the application, or restart it.

The same holds for a changed type. A call that fails to execute reads the declarations again, so the next one uses the new type. A change that fails silently does not: after a `date` parameter becomes `datetime2`, a `date` still held drops the time. After changing a procedure's parameter types, restart the application.

### Misspelled `ParamType` names

A `ParamType` name that does not exist throws, so share a constant between `ParamType` and `AddParam`.

- A command text with `@name` markers is checked when you declare: `ArgumentException`.
- A stored procedure is checked when the library knows its parameters, before the command is built: `ParamException`. Every declared name is checked against all the procedure's parameters, so leaving an optional one out of a call is fine. Before it refuses a name, the library reads the procedure once more, so a parameter added while the application runs is found. In a transaction, or when that read fails or returns no names, nothing is thrown and the call is sent. A name that is still missing keeps throwing, without another read, until the names are read again or the application restarts: add the parameter to the procedure before you deploy the code that declares it.
- A call that writes every name reads the procedure's names for this check, once per definition (and once more before it refuses). It does not read in a transaction, or for a name without a schema on a bare connection; a later call may. A definition is checked this way against the first database it could ask, and not again on another. If that read fails or returns no names, nothing is thrown.

### Errors

| Cause | Thrown by | Exception |
|---|---|---|
| Value longer than the size on the call | `AddParam` | `ParamException` |
| Value longer than the `ParamType` size | the call that runs it | `ParamException` |
| Value longer than the procedure's size, after reading it again | the call that runs it | `ParamException` |
| `ParamType` name the procedure does not declare | the call that runs it | `ParamException` |
| Provider type with no `DbType`, on a parameter that is not the provider's | the call that runs it | `ParamException` |
| `ParamType` name not in the command text | `ParamType` | `ArgumentException` |
| A second type for one name | `ParamType` | `ArgumentException` |
| Size below -1 | `ParamType` or `AddParam` | `ArgumentOutOfRangeException` |

`ParamException` is an `InvalidOperationException`. It has `ParameterName`, and `Size` and `Length` when a value was too long. Its message says what to change and never contains the value. Catch it to tell a parameter the library refused from a `DbException` the database raised.

### What each provider does with the type

`Core` sets `DbType`, `Size`, `Precision` and `Scale` on the provider's parameter; the provider decides what they mean.

| Stated | SQL Server (`Microsoft.Data.SqlClient`) | PostgreSQL (Npgsql) | SQLite (`Microsoft.Data.Sqlite`) |
|---|---|---|---|
| `String`, size n | `nvarchar(n)` | `text` | `text` |
| `AnsiString`, size n | `varchar(n)` | `text` | `text` |
| `Binary`, size n | `varbinary(n)` | `bytea` | `blob` |
| `DateTimeOffset`, scale 3 | `datetimeoffset(3)` | `timestamp with time zone`, scale not used | text, scale ignored |
| `DateTime2`, scale 3 | `datetime2(3)` | `timestamp without time zone`, scale not used | text, scale ignored |
| `Decimal`, precision 18, scale 2 | `decimal(18,2)`, rounded to the scale | `numeric`, not used when writing | text, both ignored |

## SQL Server

### The procedure's declarations

With the `Open.Database.Extensions.MSSqlClient` package, a stored procedure called through a `DbQuery` or `DbNonQuery` gets each value as the procedure declares it, with no code of yours. This happens when:

- The call derives at least one name from an argument or uses `AddParams`, so that the procedure is read.
- The connection is a `SqlConnection` or derives from it. A wrapper (a profiler's, for example) is not.
- The parameter is input only. Output and input-output parameters get nothing.
- Where you stated no type, the value is of the declared type's family: a `string` or `char` for the four character types and `text`/`ntext`, `byte[]` for binary types, `decimal` for `decimal` and `money` types, `DateTime` for `date` and `datetime` types. Any other value needs the matching type (an `int` for `int`, not for `bigint`). A `null` is judged by the argument's type.

Character and binary types give a size, and the others give the type alone. A `decimal` is sent as one, with the value's own precision and scale, and the database rounds it to what the procedure declares. `sql_variant`, `json`, `vector`, table types, user-defined types and CLR types give nothing, and the value decides.

- **The read is for the whole call.** In a call that derives one name or uses `AddParams`, every input parameter gets the declarations, one you named yourself included. A `title` added as `AddParam("title", title)` beside `AddParam(author)` is held to the procedure's size for `@title`, unless you state one.
- **Trailing spaces count toward that size.** A value over it only by trailing spaces is [too long](#a-size-from-the-procedure): outside a transaction it throws `ParamException`.

There is no procedure to ask for a call that writes every name, a command text, or the command form (`Command(...)`, `StoredProcedure(...)`). Without a read, the library sends only what you state.

### When it starts

The package switches itself on at the first use of any of its members. The library's source generator also adds a line to your project that switches it on before the project's first call:

| Your project | The procedure's declarations are used |
|---|---|
| Does not reference the package | never |
| References it; C# 11 or later, .NET 5 or later, the generator runs, `OdxGenerateProviderSetup` is not `false` | from before the first call, whether or not your code uses the package |
| References it; C# 9 or 10, VB or F#, analyzers off, an older target, or `OdxGenerateProviderSetup` is `false` | from the first use of any `MSSqlClient` member |

```xml
<PropertyGroup>
	<OdxGenerateProviderSetup>false</OdxGenerateProviderSetup>
</PropertyGroup>
```

The same switching on tells Core to read the asynchronous scalar of a `SqlCommand` through a reader ([Memory and pooling](memory-and-pooling.md#async)); without the package switched on, that call is SqlClient's own `ExecuteScalarAsync`.

Set it for a library that should not have a module initializer, to diagnose start-up, or for a trimmed or AOT build. It removes only the generated line; the package still switches on at first use. Types and sizes you state do not depend on any of this.

### `SqlDbType`

The package adds `ParamType` and the typed `AddParam` taking a `SqlDbType`:

[!code-csharp[](../samples/TypedParameters.cs#sql_server_param_types)]

On a `SqlParameter` the type is set exactly. On any other parameter (a wrapped connection) the nearest `DbType` is used; `Structured`, `Udt`, `Json` and `Vector` have none and throw `ParamException`.

### Command text

A command text has no procedure to fill in a size. A string with no size is sized to its value, so SQL Server can keep one plan for each length. A `string` is sent as `nvarchar`, which against a `varchar` column with a SQL collation scans the index instead of seeking. State the column's type and size: `ParamType("title", DbType.AnsiString, 100)`.

### Text in a multi-byte code page

The size of a `varchar` is in bytes on the server, while the library counts characters. Under a multi-byte collation a value within the character count can be cut by the database, with no error. For a `varchar(50)` procedure parameter and 50 hiragana characters, stated as `String` or `AnsiString`: 25 arrive under `Japanese_CI_AS`, and 16 under a UTF-8 collation. Under UTF-8, five `é` fit `varchar(10)` and a sixth is cut. Allow for the bytes when you choose the limit for such text.

### Date, time and decimal scale

- The library takes no date-time scale from the procedure. A full-precision value is rounded by the database: `.1236567` into `datetime2(3)` is stored as `.124`. A scale of 3 that you state makes SqlClient cut it to `.123`.
- SqlClient treats a scale of 0 as not set. A scale of 0 that you state is therefore not applied by SqlClient: the value goes with its own scale.

### Failures that keep the names

The package keeps the [names and declarations](#parameter-names-are-read-once) after a `SqlException` numbered -2 (command timeout), 1205 (deadlock victim) or 1222 (lock request timeout).

## A generated id

To get the id an insert generated, select it in the same command and read it with `ExecuteScalarAsync<T>()` (the statement that returns the id depends on your database; SQLite is shown). `ExecuteReturnAsync<T>()` is only for a procedure's `RETURN` code.

[!code-csharp[](../samples/ExpressiveCommands.cs#generated_id)]
