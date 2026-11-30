# Open.Database.Extensions.Generator (unpackaged prototype)

A Roslyn incremental source generator that serves a plain `Map<T>()` with generated row readers, through C# interceptors.
It is an **unpackaged prototype**: not packaged, not referenced by Core, and Core builds, tests and ships without it.

## What it does

For each call `x.Map<T>()` with a closed model type `T`, where `x` is an `IExecuteReader`, an `IDbCommand` or an `IDataReader`,
it emits an interceptor `CoreExtensions.Map<T>(x, M_T.Map)`: the existing public overload `Map(RowMap<T>?)`, with one map per model type made by
Core's hidden entry `GeneratedRowMap.Create<T>(Bind)` (for this generator only; not for direct use).

- **Binding.** Core's read loop calls `Bind` once per result set, after the first row is read and before it is mapped (not for a result set with no row to map). Except for a trusted model (below), `Bind` matches the reader's names and types against a small
  cache of layouts (or resolves a new one) and returns that layout's row reader, or `null` for a layout it does not serve: the runtime map then serves
  that result set exactly as the default map would. A next result set is bound again, at its own ordinals. `Bind` is thread-safe.
- **The row reader is the reads and nothing else**: typed getters at the layout's ordinals, a NULL test only on a nullable member, the model built.
  No try region, no row counter, no layout check per row. Identity and declared-order layouts use a `static` lambda reading literal ordinals; the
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

- **A model that declares every column's ordinal is trusted.** When every mapped member has `[Column(Order = n)]`, and every one is a `bool`, `byte`,
  `short`, `int`, `long`, `float`, `double`, `decimal`, `DateTime`, `Guid`, `string`, `byte[]` or `object` (or a nullable of one, or an enum over
  `byte`, `short`, `int` or `long`), the generated reader reads those positions and looks at nothing else in the result: no name, type or count, as
  a hand-written reader trusts its ordinals. A model with any other member type (`DateOnly`, `char`, `uint` and so on) is still checked. The runtime map checks the
  declarations and throws when one is untrue. The generated reader instead:
  - gives the value at that position, with no error, where another column of the same type sits there (a swapped or inserted column);
  - fails in the typed read where the column is missing or its type is not the member's (`ValueMappingException`; a provider's own `DbException`
    passes through). There is no converting read (a provider whose typed getters convert, such as SQLite for integers, still converts). A nullable
    member over a NULL cell reads null whatever the column's type, and an `object` member takes any type.

  So a result for such a model must have its columns at the declared positions, with the member's types. A reader that is not a `DbDataReader`,
  `object[]` rows and a converted map use the runtime map, which checks. Pinned by tests.
- **A NULL into a non-nullable reference a cast of `DBNull` does not fit, read by `GetValue`** (`byte[]`, a class, an interface `DBNull`
  does not implement): the runtime map reports `SqlNullValueException` inside, with its NULL message; the generated reader, a plain cast as a
  hand-written reader casts, reports the cast's `InvalidCastException` (same row, same model). Agreeing would cost the generated hot path a NULL
  check, or cost the runtime map its clear NULL message for these types. Pinned by tests.
- **NULL policies are not generated.** A model with `NullPolicy` or `NullValue` is declined to the runtime map (below).

## Use (in this repository)

```xml
<ProjectReference Include="..\..\Source\Generator\Open.Database.Extensions.Generator.csproj"
                  OutputItemType="Analyzer" ReferenceOutputAssembly="false" />
<Import Project="..\..\Source\Generator\build\Open.Database.Extensions.Generator.targets" />
```

`<OdxGenerateMaps>false</OdxGenerateMaps>` switches it off. It needs C# 12 or later.

## Declines to the runtime

Not intercepted (the call runs the runtime map): scalars, tuples, anonymous, abstract, generic or inaccessible types, a model with more than one public constructor
and no parameterless one, overridden or hidden properties, a required member fed by a constructor parameter, a `DataTable` receiver, and a call inside a generic method (`Map<T>()` with an open `T`).
A model that declares a NULL policy is not intercepted either, so the policy is never silently ignored: `NullPolicy` on the type or a base type, `NullPolicy`
or `NullValue` on a property or on a constructor or positional record parameter.

Per result set, handed to the runtime map (never for a trusted model, above): a column whose type has no exact or converting typed read, declared columns that do not match (the runtime then throws its own exception),
and a layout that leaves an init-only or required member without a column. Such a result set reports a failed row as the runtime map does, with its row.

## Tests

`Tests/Open.Database.Extensions.Generator.Tests` compares every intercepted call with `Map(RowMap<T>.Default)` on the same data, on the twin models of
`Tests/Open.Database.Extensions.Generator.Models` (another assembly), and the policy models of its own assembly (the models library references nothing of ODX).
