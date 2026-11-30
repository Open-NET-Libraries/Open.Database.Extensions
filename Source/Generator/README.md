# Open.Database.Extensions.Generator (unpackaged prototype)

A Roslyn incremental source generator that serves a plain `Map<T>()` with generated row readers, through C# interceptors.
It is an **unpackaged prototype**: not packaged, not referenced by Core, and Core builds, tests and ships without it.

## What it does

For each call `x.Map<T>()` with a closed model type `T`, where `x` is an `IExecuteReader`, an `IDbCommand` or an `IDataReader`,
it emits an interceptor `CoreExtensions.Map<T>(x, M_T.Map)`: the existing public overload `Map(RowMap<T>?)`, with one map per model type made by
Core's hidden entry `GeneratedRowMap.Create<T>(Bind)` (for this generator only; not for direct use).

- **Binding.** Core's read loop calls `Bind` once per result set, before the first row. `Bind` matches the reader's names and types against a small
  cache of layouts (or resolves a new one) and returns that layout's row reader, or `null` for a layout it does not serve: the runtime map then serves
  that result set exactly as the default map would. A next result set is bound again, at its own ordinals. `Bind` is thread-safe.
- **The row reader is the reads and nothing else**: typed getters at the layout's ordinals, a NULL test only on a nullable member, the model built.
  No try region, no row counter, no layout check per row. Identity and declared-order layouts use a `static` lambda reading literal ordinals; the
  other layouts use an instance method of the layout (a delegate closed over it). A static lambda taking the layout as an explicit argument would
  need a two-argument row delegate in Core's hidden API and costs 4 more instructions and a push in every read loop, for the same row code.
- **NULL.** A member declared non-nullable (a value type other than `Nullable<T>`, a reference annotated non-nullable) is read with its typed getter
  alone, or a plain cast of `GetValue`, as a hand-written reader reads it: a NULL there throws (the getter, or the cast). Only a type a cast of
  `DBNull` fits (`object`, an interface `DBNull` implements) makes the runtime's check and throws `SqlNullValueException`. A nullable member is
  tested with `IsDBNull` and gets null. Where the source proves the created model holds null in it (an auto-property, no initializer, no declared
  constructor, the type chain in source), a NULL stores nothing (`if (!r.IsDBNull(i)) item.M = ...`); anything else (a model from another assembly included) stores
  the null, so a NULL gives null over an initializer.
- **Errors.** Core's loop reports a failed row as it does for the runtime map: a `ValueMappingException` naming the model type and the 0-based row
  (skipped rows counted, restarting per result set), the exception inside. A `DbException` or a cancellation passes through. Nothing is read from the
  reader after a failure; no member or column is named.

## Known differences from the runtime map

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

Per result set, handed to the runtime map: a column whose type has no exact or converting typed read, declared columns that do not match (the runtime then throws its own exception),
and a layout that leaves an init-only or required member without a column. Such a result set reports a failed row as the runtime map does, with its row.

## Tests

`Tests/Open.Database.Extensions.Generator.Tests` compares every intercepted call with `Map(RowMap<T>.Default)` on the same data, on the twin models of
`Tests/Open.Database.Extensions.Generator.Models` (another assembly), and the policy models of its own assembly (the models library references nothing of ODX).
