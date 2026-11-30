# Open.Database.Extensions.Generator

A Roslyn incremental source generator that serves a plain `Map<T>()` with generated row readers, through C# interceptors.
It ships inside the `Open.Database.Extensions.Core` package, on by default; it is not a package of its own.

## What it does

For each call `x.Map<T>()` with a closed model type `T`, where `x` is an `IExecuteReader`, an `IDbCommand` or an `IDataReader`,
it emits an interceptor `CoreExtensions.Map<T>(x, M_T.Map)`: the existing public overload `Map(RowMap<T>?)`, with one map per model type made by
Core's hidden entry `GeneratedRowMap.Create<T>(Bind)` (for this generator only; not for direct use).

- **Binding.** Core's read loop calls `Bind` once per result set, after the first row is read and before it is mapped (not for a result set with no row to map). Except for a trusted model (below), `Bind` matches the reader's names and types against a small
  cache of layouts (or resolves a new one) and returns that layout's row reader, or `null` for a layout it does not serve: the runtime map then serves
  that result set exactly as the default map would. A next result set is bound again, at its own ordinals. `Bind` is thread-safe.
- **The row reader is the reads and nothing else**: typed getters at the layout's ordinals, a NULL test only on a nullable member, the model built.
  No try region, no row counter, no layout check per row. Identity layouts and trusted models use a `static` lambda reading literal ordinals; the
  other layouts use an instance method of the layout (a delegate closed over it).
- **NULL.** A member declared non-nullable (a value type other than `Nullable<T>`, a reference annotated non-nullable) is read with its typed getter
  alone, or a plain cast of `GetValue`, as a hand-written reader reads it: a NULL there throws (the getter, or the cast). Only a type a cast of
  `DBNull` fits (`object`, an interface `DBNull` implements) makes the runtime's check and throws `SqlNullValueException`. A nullable member is
  tested with `IsDBNull` and gets null, which is stored: the setter of every property a column feeds is called with it, as the runtime map calls it, so a NULL gives null over an
  initializer and reaches a setter with its own code.
- **Errors.** Core's loop reports a failed row as it does for the runtime map: a `ValueMappingException` naming the model type and the 0-based row
  (skipped rows counted, restarting per result set), the exception inside. A `DbException` or a cancellation passes through. Nothing is read from the
  reader after a failure; no member or column is named.

## Known differences from the runtime map

- **A model that declares every column's ordinal is trusted.** When every mapped member has `[Column(Order = n)]`, the generated reader reads those
  positions with each member's own getter and looks at nothing else in the result: no name, type or count, as a hand-written reader reads. A member
  with a typed getter uses it (`GetInt32`, `GetString` and so on), an enum its underlying type's getter, `byte[]`, `object`, interfaces and
  `dynamic` a cast of `GetValue`, and any other type (`DateOnly`, `TimeSpan`, `uint` and so on) `GetFieldValue<T>`. The runtime map checks the declarations and converts. The
  generated reader instead:
  - gives the value at that position, with no error, where another column the getter accepts sits there (a swapped or inserted column);
  - converts only what the provider's getter converts. Where the column is missing or the getter refuses its type, the read fails
    (`ValueMappingException`; a provider's own `DbException` passes through): with SqlClient an `int` member over a `smallint` or `bigint` column
    fails on every row, as does an enum over `uint`, `ushort`, `sbyte` or `ulong`, whose column types SQL Server does not have. SQLite's getters
    convert more, and without an error.

  So a result for such a model must have its columns at the declared positions, with types the members' getters accept. A reader that is not a
  `DbDataReader`, `object[]` rows and a converted map use the runtime map, which checks. Pinned by tests.
- **A NULL into a non-nullable reference a cast of `DBNull` does not fit, read by `GetValue`** (`byte[]`, a class, an interface `DBNull`
  does not implement; a trusted model's classes use `GetFieldValue<T>`, which reports the provider's own NULL exception): the runtime map reports `SqlNullValueException` inside, with its NULL message; the generated reader, a plain cast as a
  hand-written reader casts, reports the cast's `InvalidCastException` (same row, same model). Agreeing would cost the generated hot path a NULL
  check, or cost the runtime map its clear NULL message for these types. Pinned by tests.
- **NULL policies are not generated.** A model with `NullPolicy` or `NullValue` is declined to the runtime map (below).

## Use

A project that references Core, directly or through another Open.Database.Extensions package, has it; there is nothing to add.
`<OdxGenerateMaps>false</OdxGenerateMaps>` switches it off for the project it is set in. It needs C# 12 or later and a compiler of Roslyn 4.14 or
later (.NET SDK 9.0.300, Visual Studio 17.14); an older compiler does not load it.

In this repository, a project uses it as an analyzer:

```xml
<ProjectReference Include="..\..\Source\Generator\Open.Database.Extensions.Generator.csproj"
                  OutputItemType="Analyzer" ReferenceOutputAssembly="false" />
<Import Project="..\..\Source\Generator\build\Open.Database.Extensions.Generator.targets" />
```

## Declines to the runtime

Not intercepted (the call runs the runtime map): scalars, tuples, anonymous, abstract, open generic or inaccessible types, a model with more than one public constructor
and no parameterless one, overridden or hidden properties, a required member fed by a constructor parameter, a required field or a required property without a public setter (unless the constructor sets the required members),
a `ref struct` property that can be set or a `ref struct` constructor parameter, a constructor, setter, property or type marked `[Obsolete(…, true)]`,
a file-local or extern-alias type, a constructor with an `OverloadResolutionPriority`, a `DataTable` receiver, and a call inside a generic method (`Map<T>()` with an open `T`).
A `dynamic` member is read as an `object` member. A model with a `char` member is not intercepted. A model that declares a NULL policy is not intercepted either, so the policy is never silently ignored: `NullPolicy` on the type or a base type, `NullPolicy`
or `NullValue` on a property or on a constructor or positional record parameter.

A partial model (it or a base type declared `partial`) is checked once, when first read, against the built type: if another source generator added
constructors or settable properties that this one could not see, the runtime map reads that model. The check runs in the built program, so it cannot
help the build: where another generator gives a constructor to a partial model that declares none, or adds a `required` property, the generated file
does not compile (CS1729, CS7036 or CS9035). Declare the constructor in your part of the model, or switch the generator off. Attributes another
generator puts on a partial member are not seen either.

Per result set, handed to the runtime map (never for a trusted model, above): a column whose type has no exact or converting typed read, declared columns that do not match (the runtime then throws its own exception),
and a layout that leaves an init-only or required member without a column. Such a result set reports a failed row as the runtime map does, with its row.

## Tests

`Tests/Open.Database.Extensions.Generator.Tests` compares every intercepted call with `Map(RowMap<T>.Default)` on the same data, on the twin models of
`Tests/Open.Database.Extensions.Generator.Models` (another assembly), and the policy models of its own assembly (the models library references nothing of ODX).

`Tests/Open.Database.Extensions.PackageConsumer.Tests` references only the packed packages and runs with the generator on and off; its project file
says how to run it.
