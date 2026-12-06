# Mapping rows to objects

`Map<T>()` reads rows into your classes. It is deferred: nothing runs until you call a terminal such as `ToArrayAsync()`, and rows are mapped as the reader streams.

[!code-csharp[](../samples/Mapping.cs#map_default)]

| Your columns | Write |
|---|---|
| Named like the properties, or the same with underscores (`first_name` for `FirstName`) | `Map<T>()` |
| Read into a positional record, or a class with one public constructor | `Map<T>()`: the constructor is called ([Records and constructors](#records-and-constructors)) |
| Named differently | Declare a `RowMap<T>` once and pass it: `Map<T>(map)` |
| One property must not be read | A pair whose column is the C# `null` (not SQL NULL) in the `RowMap<T>` |
| A property must always be read | Declare it `required` ([`required` and `init` members](#required-and-init-members)) |
| A column can hold NULL | Declare the property nullable (`int?`, `string?`), or give it a [null policy](correct-by-default.md#null-policy): see [NULL in a non-nullable column](correct-by-default.md#null-in-a-non-nullable-column) |
| Your own conversion | `Map(selector)` |

For the shapes this table does not cover, such as a NULL that means an empty string, a value that is not in the row or a row to skip, see [Shaping rows](shaping-rows.md).

## The rules

- **Construction.** A row is built through the type's constructor or from its default value, as the table in [Which types are built through a constructor](#which-types-are-built-through-a-constructor) says, and then its properties are set; any other type throws `InvalidOperationException` at the call, even for an empty result (see [Errors](#errors)).
- **What is set.** The parameters of the constructor, when the type is built through one, and the public instance properties that have a public setter (a record's `init` property included). A parameter and a property of the same name, ignoring case, are one member: it is fed once, through the constructor. Public fields and static properties are not mapped.
- **Matching.** A column is matched to the property or constructor parameter with the same name: exactly, else ignoring case, else ignoring case with the underscores dropped from both (see [snake_case columns map to PascalCase properties](#snake_case-columns-map-to-pascalcase-properties)). A column with no matching member is ignored. A property with no matching column keeps the value its constructor gave it. A parameter with no matching column gets its declared default value, else its default (`0`, `null`). A `NULL` cell follows [the NULL rules](correct-by-default.md#null-in-a-non-nullable-column).
- **Columns named differently.** Declare a `RowMap<T>` once that names the column for a property, or ignores a property (see [Columns named differently](#columns-named-differently)).
- **No other conventions.** The library has no attribute of its own that renames a column. If a column name differs from the property name by more than case and underscores, declare a `RowMap<T>`.

## Records and constructors

A positional record is read with plain `Map<T>()`. This table:

| id | author | title | body |
|---|---|---|---|
| 1 | 42 | Post 1 | Body 1 |
| 2 | 42 | Post 2 | NULL |

is read into this record:

[!code-csharp[](../samples/Models.cs#record_post_model)]

with this call:

[!code-csharp[](../samples/Mapping.cs#map_record)]

The result is `PostRecord(1, 42, "Post 1", "Body 1")` and `PostRecord(2, 42, "Post 2", null)`: each column feeds the constructor parameter of the same name, and a NULL into `string? Body` is `null`. The `long` parameters match what SQLite returns for an `INTEGER` column; an `int` parameter works too, because integers convert.

### Which types are built through a constructor

| The type | How a row is built |
|---|---|
| A class with a public parameterless constructor (it may have other constructors) | `new T()`, then its properties are set. The other constructors are never used |
| A struct with no public constructor, or with a public parameterless one | `new T()`, so a parameterless constructor you wrote runs; then its properties are set |
| A positional record, a record struct, or any class or struct whose only public constructor takes parameters | Through that constructor, then the properties it does not cover are set |
| A class or struct with two or more public constructors and none without parameters | Not mappable: `InvalidOperationException` at the call. Use `Map(selector)`, or make all but one constructor non-public |

A record is a class or struct like any other here: a record with a second public constructor is in the last row, unless the second one is parameterless, which puts it in the first. A constructor whose parameters all have default values still takes parameters, so it never counts as the parameterless one: next to another public constructor it is the last row too.

Only public constructors count. The choice depends on the type alone, never on the columns of a query. Use `Map(selector)` when you need to choose a constructor by the columns.

### How parameters are matched to columns

A constructor parameter is matched like a property: the same three tiers (exact, ignoring case, ignoring case and underscores) over the whole result set, with the same [`RowMap<T>` pairs](#columns-named-differently). A record's positional property and its parameter are one member: its column feeds the constructor once, and the `init` setter of the positional property is never called. The properties the constructor does not cover are set after it, from their own columns:

[!code-csharp[](../samples/Models.cs#record_extra_model)]

[!code-csharp[](../samples/Mapping.cs#map_record_extra)]

### `required` and `init` members

An `init` property is set like any other settable property. A `required` property is set the same way, and it must be fed:

- **A column must feed it, whatever the query** (a `required` property of a base class too). When the column names and types of a query include none for it, the first row throws `ValueMappingException`, with the property, its type, the model and the column that was looked for in the message. A query with no rows never reports it, except through the routes that know the columns before the first row: `ToChannel` and the Dataflow methods ([Channels and Dataflow](channels-and-dataflow.md)).
- **A constructor parameter's default does not feed it.** A `required` property needs its own column, even when a constructor parameter has the same name.
- **A NULL in that column follows [the NULL rules](correct-by-default.md#null-in-a-non-nullable-column)**, as for any other property: the column must be there, and the NULL is judged by the property's type.
- **It cannot be ignored.** A `RowMap<T>` pair with a `null` column for a `required` property throws `ArgumentException` when the map is created.
- **`[SetsRequiredMembers]`.** When the constructor the type is built through carries it, nothing is enforced: the members are ordinary properties.
- **A `required` public field** cannot be set, because fields are never mapped, so the type throws `InvalidOperationException` at the call. Declare it as a property.

[!code-csharp[](../samples/Models.cs#required_model)]

[!code-csharp[](../samples/Mapping.cs#map_required)]

### A missing column and a NULL

A property no column feeds keeps what the constructor or its initializer gave it. A constructor parameter no column feeds takes its declared default value (`int stars = 3` gives `3`), else `default` (`0`, `null`). A NULL cell is a different case: it follows [the NULL rules](correct-by-default.md#null-in-a-non-nullable-column), and a parameter's declared default applies to it only through `[NullPolicy(NullAction.Default)]`:

| The member is declared | A NULL gives a property or a constructor parameter |
|---|---|
| A value type: `int`, `bool`, `DateTime`, an enum | `ValueMappingException`, naming the model and the row |
| A `string` with `<Nullable>enable</Nullable>` | `ValueMappingException`, naming the model and the row |
| `int?`, `string?`, or `[AllowNull]` on a property | `null` (a parameter's declared default is not used: a NULL is a value) |
| A `string` with nullable annotations off, or a type parameter | `null` |
| Any of these, with a [null policy](correct-by-default.md#null-policy) | What the policy says |

[!code-csharp[](../samples/Models.cs#review_model)]

[!code-csharp[](../samples/Mapping.cs#map_ctor_null_column)]

### A `RowMap<T>` for a record

A pair names a member by its property name, so `nameof(PostRecord.Title)` reaches the positional parameter `Title` (for a parameter the case of the name does not matter). A parameter that has no property of its name is named by the parameter itself. A `null` column means the parameter is not read: it takes its declared default, else `default`.

[!code-csharp[](../samples/Mapping.cs#map_record_declared)]

[!code-csharp[](../samples/Mapping.cs#map_record_declared_use)]

### Errors

A type that cannot be mapped throws `InvalidOperationException` at the call, before the query runs, even when the result would be empty. The name in the message is the type's short name:

[!code-csharp[](../samples/Models.cs#ambiguous_constructor_model)]

[!code-csharp[](../samples/Mapping.cs#map_unmappable)]

| The type | Message |
|---|---|
| An interface | `'IPost' cannot be mapped: it is an interface. Map to a class or struct, or use Map(selector).` |
| An abstract class or a delegate | The same, with `it is an abstract class` or `it is a delegate` |
| A dictionary (`Dictionary<,>`, `IDictionary<,>`, `IReadOnlyDictionary<,>`) or a dynamic object (`ExpandoObject`) | ``'Dictionary`2' cannot be mapped: it is a dictionary or a dynamic object, which has no properties to set from the columns. Map to a class or record, use AsDictionaryRows() for the values with their column names, or use Map(selector).`` |
| A single value (`int`, `string`, ...) passed to a method that maps rows to a model (`RowMap<T>`, `ToListAsync<T>`, ...) | `'Int32' is a single value, not a row model. On a command use Map<T>(), which reads the first column; else ExecuteScalar<T>().` |
| No public constructor | `'Post' cannot be mapped: it has no public constructor. Give it a public constructor, or use Map(selector).` |
| Two or more public constructors, none without parameters | `'PostCard' cannot be mapped: it has 2 public constructors, PostCard(String title) and PostCard(String title, String body), and none without parameters. Make one of them non-public, or use Map(selector).` |
| A `required` public field | `'Post' cannot be mapped: its required field 'Title' cannot be set. Make it a property.` |
| A constructor parameter that is `ref`, `in`, `out` or a pointer | `'Post' cannot be mapped: its constructor parameter 'id' is passed by reference or is a pointer. Use Map(selector).` |

## One value per row

On a command, `Map<int>()` reads the first column of each row as one value, and its terminals work as for a row model: `await db.Command(sql).Map<int>().ToArrayAsync(ct)`. For a row model the same terminals map by column name, so `Map<Post>().ToListAsync(ct)` reads rows as `Post`.

[!code-csharp[](../samples/Mapping.cs#map_single_value)]

The rules:

- **Which types.** A primitive, an enum, `string`, `decimal`, `DateTime`, `DateTimeOffset`, `TimeSpan`, `DateOnly`, `TimeOnly`, `Guid`, `byte[]` and a `Nullable<>` of those (`DateOnly` and `TimeOnly` on .NET 10 and later). Not `object`, `char[]`, a provider type such as `SqlInt32`, or a `Stream` (the reader is closed when the terminal returns): use `Map(selector)` for those.
- **The first column, whatever its name.** The other columns are ignored, so select only the one you need.
- **Converted like a property of that type.** When the column type matches, or is an integer that fits (a `long` into an `int` is range-checked; a `short` widens), the value is read with the typed getter and nothing is boxed. Otherwise it is converted: a `decimal` into an `int` rounds, text into a `Guid`, an enum from its name (ignoring case) or its number, a `DateTime` into a `DateTimeOffset`. A value that cannot be converted throws `ValueMappingException`. The reader is chosen once per result set, from the type the first row reports.
- **NULL.** Follows [the NULL rules](correct-by-default.md#null-in-a-non-nullable-column): `Map<int>()` over a NULL throws `ValueMappingException` naming `Int32` and the row, and `Map<int?>()` gives `null`.
- **Read through.** As every `Map` terminal, they read through the later result sets; `command.SingleResult().Map<T>()` stops after the first.

It differs from `ExecuteScalarAsync<T>()`, which returns one value, converted the same way as the column of `Map<T>()` (see [which scalar form](expressive-commands.md#which-scalar-form)).

Pass the token or nothing to the `Async` terminals: the token goes straight after the comparer, or first when there is no comparer (`ToHashSetAsync(ct)`, `ToHashSetAsync(comparer, ct)`).

Errors in the data throw per row: a missing `required` column and an unconvertible value throw `ValueMappingException`, and a constructor that throws is wrapped (see [Values that cannot be mapped](correct-by-default.md#values-that-cannot-be-mapped)).

## snake_case columns map to PascalCase properties

A column named `first_name` feeds the property `FirstName` with no `RowMap<T>` declared. Matching runs in three tiers over the whole result set, so a better match always wins, whatever the order of the columns:

1. The column name equals the property name exactly.
2. The column name equals the property name, ignoring case.
3. The column name without its underscores equals the property name without its underscores, ignoring case.

Within a tier the first matching column wins (two `id` columns from `select a.*, p.*` give the first), one column feeds one property, and a column no tier matches is ignored. A property that tier 1 or 2 has filled is never taken by tier 3: with the columns `q_type` and `QType`, `QType` reads the `QType` column and `q_type` is ignored, in either column order.

Only a property that is matched by name is matched in tier 3. A property that a `RowMap<T>` pairs with a column keeps its exact meaning: it reads that column (exactly or ignoring case) and no other, and a `null` column still means "do not map this property", even if a `q_type` column exists. Underscores are the only difference tier 3 ignores, in either name, so `address_2` matches `Address2` and `http_request` matches `HTTPRequest`.

[!code-csharp[](../samples/Mapping.cs#map_snake_case)]

## Columns named differently

When a column is named differently from its property, declare a `RowMap<T>` once and pass it to every query that reads the model. A map is built from key/value pairs of property name and column name. Write the property name with `nameof`, so the compiler catches a rename; only the column is a string. Properties the map does not mention are still matched to columns by name.

Declare it with the collection syntax, created on first use with the C# 14 `field` keyword and `??=`:

[!code-csharp[](../samples/Mapping.cs#map_declared)]

Pass it to `Map<T>`. The Channel and Dataflow packages take a mapped query ([Channels and Dataflow](channels-and-dataflow.md)), so the map goes to `Map<T>`.

[!code-csharp[](../samples/Mapping.cs#map_declared_use)]

**Other ways to declare it.** All of these make the same map. The constructor takes one pair (no brackets needed) or several, an `ImmutableArray` or any `IEnumerable` of pairs also works, and a map enumerates the pairs it was declared with, so `new RowMap<T>(map)` makes an equal copy. An empty map, `[]`, maps by name like no map at all:

[!code-csharp[](../samples/Mapping.cs#map_declaration_forms)]

Declare the map once and reuse it. A map is immutable and safe to share between threads, and a declared map adds nothing per call beyond a check that the result-set layout matches the one its reader was compiled for.

**When a map is checked.** A map is checked when it is created, which with `field ??=` is at first use. It throws `ArgumentException` for a property or constructor parameter that does not exist (a static property, or one without a public setter that no constructor parameter covers, is not a name either), a null name, a member named twice (a positional record's property and its parameter are one member), an empty column name, a `null` column for a `required` property, and two members that would read the same column. A property name is matched exactly; a constructor parameter's name ignoring case; column names are matched ignoring case:

[!code-csharp[](../samples/Mapping.cs#map_declared_unknown)]

**Ignoring a property.** A pair whose column is the C# `null` (not SQL NULL) means "do not map this property". It is not a no-op: it stops the by-name match (underscore match included), so the property keeps the value its constructor or initializer gave it (else its default), and a constructor parameter takes its declared default (else `default`), even if the result set has a column with that name. The property must exist; the column need not. A `required` property cannot be ignored. Use it for a heavy column you do not want read, a name that collides with another mapping, or a property you fill in elsewhere:

[!code-csharp[](../samples/Mapping.cs#map_declared_ignore)]

The pair's column is a `string?`, so write the `null` as it is, `new(nameof(Person.LastName), null)`: it needs no `!`.

Compilers older than C# 14 have no `field` keyword and need an explicit backing field:

[!code-csharp[](../samples/Mapping.cs#map_declared_backing)]

**One-off queries.** A collection expression or a `new RowMap<T>([...])` written at the call site, or an `ImmutableArray` of pairs passed to the constructor builds a new map, and compiles the row reader, on every call:

[!code-csharp[](../samples/Mapping.cs#map_call_site)]

The cost is measured: building a map takes 0.19 to 0.87 ms, and a call-site map is built again on every call. See [What building a map costs](benchmarks/map-cost.md).

The constructor also takes the pairs as arguments, with no brackets: `Map(new RowMap<T>(pair, pair))`. It is the same one-off and costs the same:

[!code-csharp[](../samples/Mapping.cs#map_pairs)]

## Decorated models

A model can say where its columns are, with the attributes of `System.ComponentModel.DataAnnotations.Schema`. A declaration is a hard instruction: when the result does not say the same, reading it throws, so a query that changed shape fails loudly instead of mapping the wrong column. A model that declares nothing is read by name, as above, and so is every undeclared member of a model that does. One case differs: a [generated reader](#differences-from-the-runtime-map) for a model that declares every ordinal does not check them.

[!code-csharp[](../samples/Models.cs#decorated_model)]

[!code-csharp[](../samples/Mapping.cs#map_decorated)]

- **`[Column("name")]`** reads the column of that name, exactly, else ignoring case. The name is not inferred: no underscore matching, and the property's own name does not stand in. When the result has no such column, `ValueMappingException` names the member and the column, when the row reader is built (the first row of that shape, as for a [`required` member](#required-and-init-members)).
- **`[Column(Order = n)]`** says the column at ordinal `n` is this member's: its `[Column]` name, else the property's own name, exactly or ignoring case (never ignoring underscores: a declaration leaves nothing to infer). Another column there throws `ValueMappingException`, naming the member, the ordinal and what the result has there, and so does a result with fewer than `n + 1` columns. Columns at ordinals no member declares are allowed and ignored. A name and an order can be given together.
- **`[NotMapped]`** removes the member from the map: no column feeds it, whatever it is called, and it keeps its initializer. Declared next to `[Column]`, on a `required` member (unless the constructor has `[SetsRequiredMembers]`) or on a property a constructor parameter sets, it contradicts itself, and so do two members that declare the same ordinal or the same name, and a declaration with an empty name or a negative ordinal (values the attribute itself refuses): the type throws `InvalidOperationException` at the call.
- **On a positional record** the attribute goes on the property, `[property: Column("id", Order = 0)]`, and the constructor parameter reads the same column.

[!code-csharp[](../samples/Mapping.cs#map_decorated_mismatch)]

The check runs once per result set, when its row reader is built, and costs nothing per row. A result set that fails is not remembered as good: it throws every time it comes back, and a good one after it maps. A NULL follows [the same rules](#a-missing-column-and-a-null) for a declared member as for any other. A [`RowMap<T>` pair](#columns-named-differently) overrides the declarations of the member it names, for that map: the pair's column is read (a converter's column the same), a `null` column leaves the member unread, and a `[NotMapped]` member a pair names is mapped. Its own name and order checks do not apply (a type error, above, still throws whatever the map says), and the other members keep their declarations.

The attributes are read by their full name, so a model's own copy of them counts. On netstandard2.0 the package `System.ComponentModel.Annotations` provides them.

## Generated readers

The Core package carries a source generator. A plain `Map<T>()` on a command, a reader or a `DbQuery` gets its row reader written at build time. The call and its terminals are the same, and so are the results except as below.

A `Map<T>()` either gets a generated reader or is read by the runtime map described on this page. The runtime map is chosen at build time for the cases marked "At build", once for a model type for "Per type", and for each result set, when its rows arrive, for "Per result set". The last column says what to change to get a generated reader.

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

### Differences from the runtime map

Unless the model declares every column's ordinal, a generated reader matches the columns by name once per result set; it then reads each member with the provider's getter for the member's type, as a hand-written reader does. Three differences follow:

- **No conversions.** Only what the provider's getter converts is converted: elsewhere the read fails (`ValueMappingException`). What a provider does with a column of another kind (convert, coerce or throw), and the value it then gives, is the provider's: on SQL Server, for one, an `int` member over a `bigint` column fails. The [generator's README](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/Source/Generator/README.md#known-differences-from-the-runtime-map) lists the conversions the runtime map makes that a generated reader does not. Make the member the column's type, store an enum or a `Guid` as text only for a `string` member, or switch the generator off.
- A model whose mapped members **all** declare `[Column(Order = n)]` is trusted. Its reader takes those positions and looks at nothing else in the result: no declared name or column count is checked, and it skips the name match, so its reader does only what a hand-written reader does. Of the cases in the table, the "At build" ones, the "Per type" one and the reader that is not a `DbDataReader` still apply to it; the "Per result set" column checks do not.
- A NULL in a non-nullable member is reported with the provider's or the cast's own exception inside the `ValueMappingException`, where the runtime map may report `SqlNullValueException`.

The name match is the one thing a generated reader does that a hand-written reader, which assumes its columns' positions, does not. It costs about a nanosecond per column, once per result set, not per row.

### Output parameters

Output parameters read into a model (`ExecuteOutputAsync<TOut>()`, see [Output parameters](expressive-commands.md#output-parameters)) follow the rules of this page: each member is matched to a parameter and the model is built as from a row, always by the runtime map. Two things apply only there: a `decimal` member needs `[Column(TypeName = "decimal(p,s)")]` for the precision and scale it is sent with, a `DateTime` member is sent as `DbType.DateTime2`, and on .NET 10 and later a `DateOnly` as `DbType.Date` and a `TimeOnly` as `DbType.Time`.

## Converting a column

Some columns are not the type the model wants: a number the model keeps as text, a timestamp it shows as `HH:mm`, text that needs a trim or a parse. Without a converter you map the row into a type shaped like the table and copy it into the type you want. With one, the map names the member, the column and the conversion, and the rest of the type still maps by name.

`Convert<TColumn, TMember>(member, convert)` returns a new `RowMap<T>` (the one you call it on is unchanged), so it chains. `TColumn` is the type the column is read as, which the delegate receives; `TMember` is what it returns: the member's type, or one assignable to it. It uses the column the map already names for the member (a pair), else the column the member matches by name. `Convert<TColumn, TMember>(member, column, convert)` also names the column: a pair with a converter. Declare the map once, like any other:

[!code-csharp[](../samples/Models.cs#draft_model)]

[!code-csharp[](../samples/Mapping.cs#map_converted)]

[!code-csharp[](../samples/Mapping.cs#map_converted_use)]

- **It runs inside the row reader.** The delegate is called once per row, as the value is read, not in a second pass over a row object. When the column's type is `TColumn` the value is read with the provider's typed getter, so nothing is boxed; when it is not, it is read the way `Map<int>()` reads a single value (an integer converts within its range, and an overflow throws `ValueMappingException`). An exception the delegate throws surfaces as a `ValueMappingException` with the original as its inner exception, like any other failure while reading a value; a database exception and a cancellation pass through unchanged, so catch the wrapper, not `FormatException`. The delegate is the only cost. It works for a property, a constructor parameter and a `required` or `init` member (a `required` member still needs its column).
- **A NULL is not converted.** The delegate is not called for a NULL cell, and the member follows [the NULL rules](correct-by-default.md#null-in-a-non-nullable-column): `null` for a nullable member, `ValueMappingException` for a non-nullable one, unless the type's [null policy](correct-by-default.md#null-policy) covers it (a converter overrides the member's own). A trim or a parse needs no NULL check. A converter that must see NULL asks for a nullable value type as `TColumn` (`int?`, `DateTime?`): it is then called with `null`, and what it returns is the value of the member, a non-nullable member included. A nullable reference type does not do this: `string?` says nothing at run time, so a reference type is never null in a converter.

[!code-csharp[](../samples/Mapping.cs#map_converted_null)]

- **It is checked when you call `Convert`.** It throws `ArgumentException` for a member that does not exist or cannot be set, one that has a converter already (a second `Convert` changes nothing), one the map ignores with a `null` column, a `TMember` that cannot be assigned to the member, and a column another member reads; and `ArgumentNullException` for a `null` argument. With a column, the member must not have a pair already: the first form takes the pair's column.
- **Name the types.** A lambda alone does not say what the column is read as: write `Convert<long, string>(...)`, or give the lambda's parameter a type.
- **Pairs, not delegates, are enumerated.** A map enumerates the pairs it was declared with, and the column of a `Convert` that names one, so `new RowMap<T>(map)` makes a copy without the converters. Call `Convert` on the copy again.

## Terminals

`ToArrayAsync`, `ToListAsync`, `ToImmutableArrayAsync`, `ToDictionaryAsync`, `ToHashSetAsync`, `FirstAsync`, `FirstOrDefaultAsync`, `SingleAsync` and `SingleOrDefaultAsync`. `FirstAsync` and `SingleAsync` throw `InvalidOperationException` when the query returns no row (and `SingleAsync` when it returns more than one); the `OrDefault` forms return `null` (`default` for a value type such as `int`) for no rows. A row whose value is `NULL` is still a row. Prefer `ToArrayAsync` for results you only read: it allocates one exactly sized array, and an empty result is the shared empty array. Use `ToListAsync` when you add to or remove from the result afterwards.

An application declares these queries once and runs them where it needs them, so the queries are declared first, and each call below is shown on them, then written ad hoc, with nothing to declare:

[!code-csharp[](../samples/Defined.cs#defined_queries)]

[!code-csharp[](../samples/Defined.cs#defined_first_single)]

Or, simply expressive, ad hoc:

[!code-csharp[](../samples/Mapping.cs#map_first_single)]

An insert that returns its new id is one `SingleAsync`: no handler, and no check for the row you expect, because it throws unless there is exactly one. The failure is thrown after the connection is released and the later result sets are read, so a failure in one of them comes first.

[!code-csharp[](../samples/Defined.cs#defined_new_id)]

Or, simply expressive, ad hoc:

[!code-csharp[](../samples/Mapping.cs#map_single_insert)]

`ToDictionary` keys the rows by a key selector. Add a value selector to keep something other than the whole row, such as an id-to-text lookup, built in one pass:

[!code-csharp[](../samples/Defined.cs#defined_dictionary)]

Or, simply expressive, ad hoc:

[!code-csharp[](../samples/Mapping.cs#map_dictionary_values)]

For a result that nobody else can change, use `ToImmutableArrayAsync`: it wraps the exactly sized array the read produced, with no second copy on .NET 10 and later (the netstandard builds copy it once). There is no `ToImmutableDictionary` or `ToImmutableHashSet` terminal. For a lookup that cannot change on .NET 8 and later, call `ToFrozenDictionary()` on the result of `ToDictionaryAsync`.

`Skip` and `Take` are part of the query: skipped rows are advanced without being mapped, and reading stops once the take is satisfied. Call `Skip` before `Take`, as the types enforce:

[!code-csharp[](../samples/Defined.cs#defined_page)]

Or, simply expressive, ad hoc:

[!code-csharp[](../samples/Mapping.cs#map_paging)]

To read rows as they arrive, see [Streaming, safely](streaming-safely.md).

Every async terminal takes a `CancellationToken`:

[!code-csharp[](../samples/Mapping.cs#map_dictionary_async)]

An async terminal executes and opens asynchronously but reads the rows with `Read()`; [`AsyncReads()`](async-reads.md) opts one call in to `ReadAsync`.

## Mapping a reader or a command you already have

`Map<T>()` also works on a plain `IDataReader` and on a plain `IDbCommand`. `reader.Map<T>()` returns a `MappedReader<T>` and `command.Map<T>()` returns a `MappedCommand<T>`. Both have the same overloads as the expressive command's `Map` (no argument, a `RowMap<T>`, a selector) and the same terminals, synchronous and asynchronous, including `Skip`, `Take` and `Read`. The rules for mapping `T` are the ones above.

On a reader, the reader is yours. A terminal never opens, closes or disposes it, and never calls `NextResult` on it: it reads the current result set from where the reader stands and stops. To map the next result set, call `NextResult` yourself and map again.

[!code-csharp[](../samples/Mapping.cs#map_reader_view)]

On a command, the terminal opens the connection only if it is closed, and closes it again (`Close`, not `Dispose`) only if it opened it, as an expressive command does. Like a `Map` on an expressive command, it reads through the later result sets, so a failure in a later statement is thrown, and `command.SingleResult().Map<T>()` turns that off. The command is yours: the terminal never disposes it. The asynchronous terminals open and execute asynchronously when the command is a `DbCommand`.

[!code-csharp[](../samples/Mapping.cs#map_command_view)]

A `DataTable` you already have works too: `table.Map<T>()` returns a `MappedTable<T>`, with the same overloads and terminals. Each terminal reads the table through its own `DataTableReader` and disposes it; the table is not changed or cleared, so the view can be read more than once, and there is no connection to open.

[!code-csharp[](../samples/Mapping.cs#map_table_view)]

## Taking over: `Map(selector)`

When the rules are not enough, `Map(Func<IDataRecord, T>)` runs your function for each row. It has the same deferred terminals:

[!code-csharp[](../samples/Mapping.cs#map_selector)]

A mapped query has no `Select`: to shape each row into another type, give `Map` a factory map (`Map(RowMap<TResult>.From(factory))`), or project the list a terminal returns.

A data class can return the mapped query and let each caller pick the terminal:

[!code-csharp[](../samples/Mapping.cs#map_query_factory)]

### Any and count

`AnyAsync` and `CountAsync` answer about the first result set without mapping a row or reading a column. They are on every mapped view and, with no `Map`, on a bound `DbQuery` and an expressive command:

```csharp
static readonly DbQuery PendingPosts = DbQuery.Procedure("GetPendingPosts");

public ValueTask<bool> HasPendingAsync(CancellationToken cancellationToken)
    => PendingPosts.Using(factory)
        .AnyAsync(cancellationToken);
```

```csharp
int count = await command
    .Map<Post>()
    .Skip(10)
    .CountAsync(cancellationToken);
```

- `AnyAsync` stops at the first row, as `FirstAsync` does.
- `CountAsync` reads the rows and counts them here, not in the database. When you write the SQL, `COUNT` or `EXISTS` sends less.
- `Skip` and `Take` apply. There are no predicate forms.
- [The later result sets](correct-by-default.md#results-and-a-failure-after-the-first-one) are treated as for every other terminal.

## Rows without a model

When there is no model class, ask for the rows as they are. `AsObjectArrays()` gives each row as an `object?[]`, one value for each column in order, a database NULL as `null`. `AsDictionaryRows()` gives a `DictionaryRow`, the same values with the column names:

[!code-csharp[](../samples/Migration.cs#migration_objectarrays_after)]

[!code-csharp[](../samples/Migration.cs#migration_mappeddictionaries_after)]

Both are mapped views like `Map<T>()`: the same terminals, `Skip` and `Take`, `SingleResult()`, `AsyncReads()`, `SequentialAccess()` and `UsePool(pool, clearOnReturn)`, and, on a command or a query, the same read through the later result sets. They exist on an expressive command, an `IDbCommand`, a reader you own, a `DataTable` and a `DbQuery` definition. Every column is read once, in order, so they also work with [`SequentialAccess()`](expressive-commands.md#sequential-access-for-very-large-values). The buffers that hold the rows (the chunk arrays) are pooled and are cleared when they go back, whatever `clearOnReturn` says; each row array is yours.

A `DictionaryRow` is a `struct` over the row's values and one list of column names that every row of the result set shares. Its dictionary side covers the distinct names (the first column with a name wins; a name is found exactly, else ignoring case; a missing name throws `KeyNotFoundException`); the ordinal indexer and `FieldCount` reach every column. `ToDictionary()` makes a copy you own. Handing the row to an `IReadOnlyDictionary<string, object?>` boxes it. A result with no rows has no names. It is not a model: `Map<DictionaryRow>()` throws and points here. To keep only some columns, select just those in the query; the column names of a result with no rows come from the reader you own (`GetSchemaTable`, or `GetName` for each of `FieldCount`).

## How it works

The mapping from a result-set shape (column names and column types) to `T` is compiled once and cached, so a repeated query does no reflection and no compilation.

## Trimming and native AOT

Open.Database.Extensions is not marked trimmable, and native AOT is not supported in 11.0. The runtime map (see [Generated readers](#generated-readers)) and `AddParams(...)` read your types and the provider's data reader type by reflection, and the runtime map builds row readers as expression trees. Under native AOT, .NET interprets these expression trees instead of compiling them, so every row the runtime map reads is slower.

If you publish with `PublishTrimmed=true`, keep what ODX reads: the public constructors, properties and fields of every type you pass to `Map<T>()` and of every object you pass to `AddParams`, and the public methods of the provider's data reader type. A model type that is not kept fails at the first query with a message that starts `'Post' cannot be mapped: it has no public constructor.` A reader type that is not kept fails with `Value cannot be null. (Parameter 'method')`.

This keeps all three. Call `TrimRoots.Keep()` once at startup. `Post` and `Args` stand for your own model type and your own `AddParams` object type:

```cs
using System.Diagnostics.CodeAnalysis;
using Microsoft.Data.Sqlite;
using static System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes;

static class TrimRoots
{
    [DynamicDependency(
        PublicConstructors | PublicProperties | PublicFields,
        typeof(Post))]
    [DynamicDependency(
        PublicConstructors | PublicProperties | PublicFields,
        typeof(Args))]
    [DynamicDependency(PublicMethods, typeof(SqliteDataReader))]
    public static void Keep() { }
}
```

It was measured with a trimmed, self-contained publish on .NET 10 (win-x64) and `Microsoft.Data.Sqlite` 10.0.14, whose reader type is `SqliteDataReader`. Other providers and .NET 11 were not run.

With these roots the trimmer reports a few IL2111 warnings; they are expected and the publish works.
