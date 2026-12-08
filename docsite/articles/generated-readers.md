# Generated readers

When the build writes the reader and how it differs from the runtime map.

The Core package carries a source generator. A plain `Map<T>()` on a command, a reader or a `DbQuery` gets its row reader written at build time. The call and its terminals are the same, and so are the results except as below. The generated types are marked with `[GeneratedCode]` and excluded from code coverage.

A `Map<T>()` either gets a generated reader or is read by the runtime map described on [Mapping rows to objects](mapping.md). The runtime map is chosen at build time for the cases marked "At build", once for a model type for "Per type", and for each result set, when its rows arrive, for "Per result set". The last column says what to change to get a generated reader.

| Outcome | Case | To get a generated reader |
|---|---|---|
| Generated | `Map<T>()` with no argument on a command, a reader, a `DbQuery`, a `DbQuery<TParams>`, a `DbQueryCall` (values added) or a `DbQueryUsing` (bound with `Using`), none of the cases below applying | Nothing to change |
| At build | A compiler older than .NET SDK 9.0.300 or Visual Studio 17.14 | Use that SDK or Visual Studio, or newer |
| At build | C# language version below 12 | Use C# 12 or later |
| At build | A project that does not list `Open.Database.Extensions.Generated` in `InterceptorsNamespaces` | Import the package's build targets, or add the namespace to `InterceptorsNamespaces` |
| At build | `OdxGenerateMaps` set to false | Remove the setting |
| At build | `Map` given a map or a selector | No fix |
| At build | `CoreExtensions.Map<T>(x)`, the static form | Write `x.Map<T>()` |
| At build | `x?.Map<T>()` | Check `x` for null first, then call `x.Map<T>()` |
| At build | `Map<T>()` inside a generic method, with `T` open | Call it with a closed type |
| At build | An array as the model | Wrap it in a class or record |
| At build | A `DataTable` receiver | No fix |
| At build | `ExecuteOutputAsync<TOut>()`: not a `Map<T>()` call | No fix: always the runtime map |
| At build | A single value as the model (a number, `bool`, `string`, `Guid`, a date or time type, an enum, a nullable value type) | No fix: not a model |
| At build | A tuple, an anonymous type, a `ref struct`, a static class, an interface, a delegate or an abstract type as the model | Use a closed class, struct or record |
| At build | A model that is a dictionary (`IDictionary`, `IReadOnlyDictionary`) or a dynamic object (`IDynamicMetaObjectProvider`) | No fix |
| At build | A model, or the type of a member, that generated code cannot name: not accessible to the project, file-local, behind an extern alias, or `[Obsolete(..., true)]` (also the constructor the generator uses, a property or a setter) | Make it accessible to the project (not file-local, not behind an extern alias), or drop the `[Obsolete(..., true)]` |
| At build | A class with no public constructor; or several public constructors and none without parameters | Give it one public constructor, or a parameterless one |
| At build | The constructor the generator uses has a `ref`, `out`, `in` or pointer parameter, or a parameter of a `ref struct` type | Use ordinary parameters |
| At build | A constructor with `[OverloadResolutionPriority]` | Remove the attribute |
| At build | A `required` field; a `required` property without a public setter; or a `required` property a constructor parameter also feeds | Put `[SetsRequiredMembers]` on the constructor the generator reads (the public parameterless one, else the only public one), or drop `required` |
| At build | An overridden, hidden or ref-returning public property | Declare each public property once, without `override` or `new` |
| At build | A public property of a pointer type, or a settable one of a `ref struct` type | Use an ordinary type; a settable property may carry `[NotMapped]` instead, unless it is a pointer |
| At build | A `char` or `char?` member, also with `[NotMapped]` | Use `string` |
| At build | A `NullPolicy` on the model, a base type, a property or a constructor parameter, or a `NullValue` on a property or a constructor parameter | Drop it, or accept the runtime map |
| At build | A column or ordinal declared wrongly: a blank `[Column]` name, a negative `Order`, or two members with one ordinal or one column name | Correct the declaration |
| At build | `[NotMapped]` on a member that cannot be skipped: a `required` settable property, a property beside `[Column]`, or a property a constructor parameter feeds | Remove `[NotMapped]` |
| Per type | A `partial` model that another source generator added constructors or settable properties to: the generated reader declines once per type | Declare the constructors and properties in your own part of the model |
| Per result set | The declared columns or ordinals do not match the result, or a `required` member has no column | Return the declared columns |
| Per result set | An init-only member has no column in the result | Select a column for it |
| Per result set | The reader is not a `DbDataReader` | Read through a `DbDataReader` |

The "Per type" check reads the built type by reflection when the program runs, with no trim or native AOT annotations, so it cannot help the build: where another generator gives a constructor to a `partial` model that declares none, or adds a `required` property, the generated file does not compile (CS1729, CS7036 or CS9035). Declare the constructor in your part of the model, or switch the generator off. Attributes another generator puts on a `partial` member are not seen either.

To switch the generator off for a project (the setting applies to the project it is in: a library built with the generator keeps its generated readers):

```xml
<PropertyGroup>
  <OdxGenerateMaps>false</OdxGenerateMaps>
</PropertyGroup>
```

## Differences from the runtime map

Unless the model declares every column's ordinal, a generated reader matches the columns by name once per result set; it then reads each member with the provider's getter for the member's type, as a hand-written reader does. Three differences follow:

- **No conversions.** Only what the provider's getter converts is converted: elsewhere the read fails (`ValueMappingException`). What a provider does with a column of another kind (convert, coerce or throw), and the value it then gives, is the provider's: on SQL Server, for one, an `int` member over a `bigint` column fails. The [generator's README](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/Source/Generator/README.md#known-differences-from-the-runtime-map) lists the conversions the runtime map makes that a generated reader does not. Make the member the column's type, store an enum or a `Guid` as text only for a `string` member, or switch the generator off.
- A model whose mapped members **all** declare `[Column(Order = n)]` is trusted. Its reader takes those positions and looks at nothing else in the result: no declared name or column count is checked, and it skips the name match, so its reader does only what a hand-written reader does. Of the cases in the table, the "At build" ones, the "Per type" one and the reader that is not a `DbDataReader` still apply to it; the "Per result set" column checks do not.
- A NULL in a non-nullable member is reported with the provider's or the cast's own exception inside the `ValueMappingException`, where the runtime map may report `SqlNullValueException`.

The name match is the one thing a generated reader does that a hand-written reader, which assumes its columns' positions, does not. It costs about a nanosecond per column, once per result set, not per row.

## Output parameters

Output parameters read into a model (`ExecuteOutputAsync<TOut>()`, see [Output parameters](output-parameters.md)) follow the rules of [Mapping rows to objects](mapping.md): each member is matched to a parameter and the model is built as from a row, always by the runtime map. Two things apply only there: a `decimal` member needs `[Column(TypeName = "decimal(p,s)")]` for the precision and scale it is sent with, a `DateTime` member is sent as `DbType.DateTime2`, and on .NET 10 and later a `DateOnly` as `DbType.Date` and a `TimeOnly` as `DbType.Time`.
