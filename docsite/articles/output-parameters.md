# Output parameters

Return values and output parameters, alone and beside rows.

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
