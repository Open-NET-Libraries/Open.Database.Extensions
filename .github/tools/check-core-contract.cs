// Packages that are already published must keep working beside a newer Core: they ask for "this version or later", and they call Core's internals.
//
//   dotnet run --file .github/tools/check-core-contract.cs -- <Core's bin/Release folder>
//
// Every 11.x version of every sibling package is read from nuget.org. Each thing it uses of Core is looked up in the Core built here and compared
// with the Core it was built with:
//   - every type and member it refers to is there, with the same signature, and reaches as far (public, internal, protected);
//   - a type keeps its shape: class, struct or interface, its generic constraints, and it does not become abstract or, if derived from, sealed;
//   - a type it derives from asks it to implement nothing new;
//   - every override it declares still overrides a member that can be overridden.
// It reads metadata, not code. Not seen: a member that changes what it does; a changed constant or default parameter value, which is compiled
// into the caller; a member reached only by reflection; and a type of an application that derives from an abstract class, or implements an interface, of a package.
// When this fails: keep the old member with its old signature and add the new one beside it.
#:property PublishAot=false

using System.Collections.Immutable;
using System.IO.Compression;
using System.Net.Http.Json;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Reflection.PortableExecutable;

const string CoreId = "Open.Database.Extensions.Core";
const string Feed = "https://api.nuget.org/v3-flatcontainer/";
string[] siblings = ["MSSqlClient", "Channel", "Dataflow", "Unions"];

if (args.Length != 1 || !Directory.Exists(args[0]))
{
	Console.Error.WriteLine("Give the folder that holds Core's builds, one folder per target framework: Source/Core/bin/Release after building Source/Core.");
	return 2;
}

string builds = args[0];
using var http = new HttpClient { Timeout = TimeSpan.FromMinutes(2) };
var published = new Dictionary<string, Core>();
int assemblies = 0, problems = 0;

foreach (string sibling in siblings)
{
	string id = $"open.database.extensions.{sibling.ToLowerInvariant()}";
	Versions listed = await http.GetFromJsonAsync<Versions>($"{Feed}{id}/index.json")
		?? throw new InvalidOperationException($"nuget.org gave no version list for {id}. Run the check again.");

	string[] versions = [.. listed.versions.Where(static v => v.StartsWith("11.", StringComparison.Ordinal) && !v.Contains('-'))];
	// Nothing to check is a broken check, not a clean one.
	if (versions.Length == 0)
		Problem($"{id}: nuget.org lists no stable 11.x version, so the package was not checked. Fix the package name or the version filter here.");

	foreach (string version in versions)
	{
		using ZipArchive package = await Download(id, version);
		string[] builtWith = CoreDependencies(package);
		if (builtWith.Length != 1)
		{
			Problem($"{id} {version}: the package asks for {builtWith.Length} versions of Core, not one. Teach this check which one each target takes.");
			continue;
		}

		int read = 0;
		foreach (ZipArchiveEntry entry in package.Entries.Where(static e => e.FullName.EndsWith(".dll", StringComparison.OrdinalIgnoreCase)))
		{
			if (entry.FullName.Split('/') is not ["lib", var framework, _])
			{
				Problem($"{id} {version}: {entry.FullName} is not at lib/<framework>/, so it was not checked. Teach this check that layout.");
				continue;
			}

			// A .NET Framework application takes Core's netstandard2.0 build.
			string coreFramework = framework.StartsWith("net4", StringComparison.Ordinal) ? "netstandard2.0" : framework;
			string path = Path.Combine(builds, coreFramework, CoreId + ".dll");
			if (!File.Exists(path))
			{
				Problem($"{id} {version} {framework}: Core was not built for {coreFramework} ({path}). Build Source/Core for every target first.");
				continue;
			}

			using var current = new Core(File.OpenRead(path));
			Core previous = await Published(builtWith[0], coreFramework);
			read++;
			problems += Check(Read(entry), $"{id} {version} {framework} (built with Core {builtWith[0]})", current, previous);
		}

		if (read == 0) Problem($"{id} {version}: no assembly of the package was checked.");
		assemblies += read;
	}
}

foreach (Core core in published.Values) core.Dispose();

Console.WriteLine($"{assemblies} published assemblies checked, {problems} problems.");
if (problems != 0)
	Console.WriteLine("Core no longer offers what a published package uses. Keep the old member with its old signature and add the new one beside it.");

return problems == 0 ? 0 : 1;

void Problem(string what)
{
	problems++;
	Console.WriteLine($"PROBLEM {what}");
}

async Task<ZipArchive> Download(string id, string version)
	=> new(new MemoryStream(await http.GetByteArrayAsync($"{Feed}{id}/{version}/{id}.{version}.nupkg")), ZipArchiveMode.Read);

async Task<Core> Published(string version, string framework)
{
	string key = $"{version}/{framework}";
	if (published.TryGetValue(key, out Core? core)) return core;
	using ZipArchive package = await Download(CoreId.ToLowerInvariant(), version);
	ZipArchiveEntry entry = package.GetEntry($"lib/{framework}/{CoreId}.dll")
		?? throw new InvalidOperationException($"The published Core {version} has no build for {framework}. Teach this check which build its consumers take.");
	return published[key] = new Core(Read(entry));
}

static MemoryStream Read(ZipArchiveEntry entry)
{
	var copy = new MemoryStream();
	using (Stream stream = entry.Open()) stream.CopyTo(copy);
	copy.Position = 0;
	return copy;
}

// The Core the package was built with: the lower bound of what its target groups ask for.
static string[] CoreDependencies(ZipArchive package)
{
	ZipArchiveEntry entry = package.Entries.Single(static e => !e.FullName.Contains('/') && e.FullName.EndsWith(".nuspec", StringComparison.Ordinal));
	using Stream stream = entry.Open();
	return [.. System.Xml.Linq.XDocument.Load(stream)
		.Descendants()
		.Where(static e => e.Name.LocalName == "dependency" && (string?)e.Attribute("id") == CoreId)
		// "11.1.0", "[11.1.0]" or "[11.1.0, )".
		.Select(static e => e.Attribute("version")!.Value.Trim('[', ']', '(', ')').Split(',')[0].Trim())
		.Distinct(StringComparer.Ordinal)];
}

static int Check(Stream assembly, string label, Core current, Core previous)
{
	using var pe = new PEReader(assembly);
	MetadataReader md = pe.GetMetadataReader();
	string consumer = md.GetString(md.GetAssemblyDefinition().Name);
	var names = new Names();
	int problems = 0, members = 0;

	void Problem(string what)
	{
		problems++;
		Console.WriteLine($"PROBLEM {label}: {what}");
	}

	// The Core type an entity refers to, with what stands for its generic parameters; null for any other type.
	(string Name, string[]? Arguments)? CoreType(EntityHandle handle, string[]? context = null)
	{
		string[]? arguments = null;
		if (handle.Kind == HandleKind.TypeSpecification)
		{
			if (names.Instance(md, (TypeSpecificationHandle)handle, context) is not { } instance) return null;
			(handle, arguments) = instance;
		}

		if (handle.Kind != HandleKind.TypeReference) return null;
		var reference = (TypeReferenceHandle)handle;
		EntityHandle scope = reference;
		while (scope.Kind == HandleKind.TypeReference) scope = md.GetTypeReference((TypeReferenceHandle)scope).ResolutionScope;
		return scope.Kind == HandleKind.AssemblyReference && md.GetString(md.GetAssemblyReference((AssemblyReferenceHandle)scope).Name) == CoreId
			? (names.GetTypeFromReference(md, reference, 0), arguments)
			: null;
	}

	foreach (TypeReferenceHandle handle in md.TypeReferences)
	{
		if (CoreType(handle) is not var (name, _)) continue;
		CoreTypeInfo? now = current.Type(name, consumer), was = previous.Type(name, consumer);
		if (now is null || now.Reach == 0) Problem($"the type is gone or no longer visible: {name}");
		else if (was is null) continue;
		else if (now.Reach < was.Reach) Problem($"the type is visible in fewer places: {name}");
		else if (now.Shape != was.Shape) Problem($"the type changed from {was.Shape} to {now.Shape}: {name}");
		else if (now.Abstract && !was.Abstract) Problem($"the type became abstract: {name}");
	}

	foreach (MemberReferenceHandle handle in md.MemberReferences)
	{
		MemberReference member = md.GetMemberReference(handle);
		if (CoreType(member.Parent) is not var (type, _)) continue;
		members++;
		string signature = member.GetKind() == MemberReferenceKind.Method
			? Names.Method(md.GetString(member.Name), member.DecodeMethodSignature(names, null))
			: md.GetString(member.Name) + " : " + member.DecodeFieldSignature(names, null);
		CoreMember? now = current.Find(type, null, signature, consumer), was = previous.Find(type, null, signature, consumer);
		if (now is null) Problem($"the member is gone or its signature changed: {type} :: {signature}");
		else if (now.Reach == 0 || now.Reach < was?.Reach) Problem($"the member is no longer visible where it was: {type} :: {signature}");
		else if (was is not null && now.Storage != was.Storage) Problem($"the field changed from {was.Storage} to {now.Storage}: {type} :: {signature}");
	}

	foreach (TypeDefinitionHandle handle in md.TypeDefinitions)
	{
		TypeDefinition definition = md.GetTypeDefinition(handle);
		string derived = names.GetTypeFromDefinition(md, handle, 0);
		foreach (EntityHandle parent in Parents(definition))
		{
			if (parent.IsNil || CoreType(parent) is not var (name, _)) continue;
			if (current.Type(name, consumer) is { Sealed: true } && previous.Type(name, consumer) is { Sealed: false })
				Problem($"{derived} derives from {name}, which is now sealed");
		}

		// Only a type that can be created has to implement everything, through any base classes of the package's own.
		// An abstract one (an interface too) may leave a member to those that derive from it.
		if ((definition.Attributes & TypeAttributes.Abstract) == 0)
		{
			foreach (EntityHandle parent in OwnChain(definition).SelectMany(level => Parents(level.Type)))
			{
				if (parent.IsNil || CoreType(parent) is not var (name, _)) continue;
				foreach (string added in current.Unimplemented(name).Except(previous.Unimplemented(name)))
					Problem($"{derived} derives from {name}, which now asks it to implement: {added}");
			}
		}

		// The nearest base class in Core, past any base classes of the package's own.
		(TypeDefinition top, string[]? context) = OwnChain(definition).Last();
		if (top.BaseType.IsNil || CoreType(top.BaseType, context) is not var (root, arguments)) continue;

		foreach (MethodDefinitionHandle methodHandle in definition.GetMethods())
		{
			MethodDefinition method = md.GetMethodDefinition(methodHandle);
			if ((method.Attributes & MethodAttributes.Virtual) == 0 || (method.Attributes & MethodAttributes.NewSlot) != 0) continue;
			string signature = Names.Method(md.GetString(method.Name), method.DecodeSignature(names, null));
			// Not in the older Core: an override of something else, such as ToString.
			if (previous.Find(root, arguments, signature, consumer) is not { Overridable: true }) continue;
			if (current.Find(root, arguments, signature, consumer) is not { Overridable: true, Reach: > 0 })
				Problem($"{derived} overrides a member of {root} that is gone, changed, or can no longer be overridden: {signature}");
		}
	}

	Console.WriteLine($"{label}: {members} Core members, {problems} problems");
	return problems;

	// The type and its base classes of the package's own, generic ones too, each with what stands for its generic parameters.
	IEnumerable<(TypeDefinition Type, string[]? Arguments)> OwnChain(TypeDefinition type)
	{
		string[]? arguments = null;
		while (true)
		{
			yield return (type, arguments);
			EntityHandle parent = type.BaseType;
			if (parent.IsNil) yield break;
			if (parent.Kind == HandleKind.TypeSpecification)
			{
				if (names.Instance(md, (TypeSpecificationHandle)parent, arguments) is not { } instance) yield break;
				(parent, arguments) = instance;
			}
			else
			{
				arguments = null;
			}

			if (parent.Kind != HandleKind.TypeDefinition) yield break;
			type = md.GetTypeDefinition((TypeDefinitionHandle)parent);
		}
	}

	IEnumerable<EntityHandle> Parents(TypeDefinition type)
		=> type
			.GetInterfaceImplementations()
			.Select(i => md.GetInterfaceImplementation(i).Interface)
			.Prepend(type.BaseType);
}

// The names are those of the JSON from nuget.org.
sealed record Versions(string[] versions);

// Reach: 0 not at all, 1 only from a type that derives from the declaring one, 2 from anywhere in the package.
sealed record CoreTypeInfo(int Reach, string Shape, bool Abstract, bool Sealed);

sealed record CoreMember(int Reach, string Storage, bool Overridable);

sealed class Core : IDisposable
{
	readonly PEReader _pe;
	readonly MetadataReader _md;
	readonly Names _names = new();
	readonly HashSet<string> _friends = new(StringComparer.OrdinalIgnoreCase);
	readonly Dictionary<string, TypeDefinitionHandle> _types = new(StringComparer.Ordinal);

	public Core(Stream assembly)
	{
		_pe = new PEReader(assembly);
		_md = _pe.GetMetadataReader();
		foreach (TypeDefinitionHandle handle in _md.TypeDefinitions)
			_types[_names.GetTypeFromDefinition(_md, handle, 0)] = handle;

		foreach (CustomAttributeHandle handle in _md.GetAssemblyDefinition().GetCustomAttributes())
		{
			CustomAttribute attribute = _md.GetCustomAttribute(handle);
			if (attribute.Constructor.Kind != HandleKind.MemberReference) continue;
			MemberReference constructor = _md.GetMemberReference((MemberReferenceHandle)attribute.Constructor);
			if (_md.GetString(_md.GetTypeReference((TypeReferenceHandle)constructor.Parent).Name) != "InternalsVisibleToAttribute") continue;
			BlobReader blob = _md.GetBlobReader(attribute.Value);
			blob.ReadUInt16();
			_friends.Add(blob.ReadSerializedString()!.Split(',')[0]);
		}
	}

	public CoreTypeInfo? Type(string typeName, string consumer)
	{
		if (!_types.TryGetValue(typeName, out TypeDefinitionHandle handle)) return null;
		TypeDefinition type = _md.GetTypeDefinition(handle);
		return new(
			Reach(handle, consumer),
			Shape(type),
			(type.Attributes & TypeAttributes.Abstract) != 0,
			(type.Attributes & TypeAttributes.Sealed) != 0);
	}

	// The member a type or one of its base classes in Core has with this signature.
	public CoreMember? Find(string typeName, string[]? arguments, string signature, string consumer)
	{
		bool friend = _friends.Contains(consumer);
		foreach ((TypeDefinition type, string[]? typeArguments) in Chain(typeName, arguments))
		{
			foreach (MethodDefinitionHandle handle in type.GetMethods())
			{
				MethodDefinition method = _md.GetMethodDefinition(handle);
				if (Signature(method, typeArguments) != signature) continue;
				return new(
					Reach((int)(method.Attributes & MethodAttributes.MemberAccessMask), friend),
					"method",
					(method.Attributes & MethodAttributes.Virtual) != 0 && (method.Attributes & MethodAttributes.Final) == 0);
			}

			foreach (FieldDefinitionHandle handle in type.GetFields())
			{
				FieldDefinition field = _md.GetFieldDefinition(handle);
				if (_md.GetString(field.Name) + " : " + field.DecodeSignature(_names, typeArguments) != signature) continue;
				return new(
					Reach((int)(field.Attributes & FieldAttributes.FieldAccessMask), friend),
					(field.Attributes & FieldAttributes.Literal) != 0 ? "a constant"
						: (field.Attributes & FieldAttributes.Static) != 0 ? "a static field" : "an instance field",
					false);
			}
		}

		return null;
	}

	// What a type that derives from this one, or implements it, has to implement.
	public HashSet<string> Unimplemented(string typeName)
	{
		var missing = new HashSet<string>(StringComparer.Ordinal);
		var implemented = new HashSet<string>(StringComparer.Ordinal);
		var asked = new HashSet<string>(StringComparer.Ordinal);
		foreach ((TypeDefinition type, string[]? arguments) in Chain(typeName, null).Reverse())
		{
			foreach (MethodDefinitionHandle handle in type.GetMethods())
			{
				MethodDefinition method = _md.GetMethodDefinition(handle);
				if ((method.Attributes & MethodAttributes.Abstract) != 0)
				{
					missing.Add(Signature(method, arguments));
					continue;
				}

				implemented.Add(Signature(method, arguments));
				if ((method.Attributes & MethodAttributes.Virtual) != 0 && (method.Attributes & MethodAttributes.NewSlot) == 0)
					missing.Remove(Signature(method, arguments));
			}

			// Explicit implementations, under the signature of the member they implement.
			foreach (MethodImplementationHandle handle in type.GetMethodImplementations())
				implemented.Add(Declared(_md.GetMethodImplementation(handle).MethodDeclaration, arguments));

			foreach (InterfaceImplementationHandle handle in type.GetInterfaceImplementations())
				Ask(_md.GetInterfaceImplementation(handle).Interface, arguments, asked);
		}

		missing.UnionWith(asked.Except(implemented));
		return missing;
	}

	public void Dispose() => _pe.Dispose();

	// A type and its base classes in Core, each with what stands for its generic parameters.
	IEnumerable<(TypeDefinition Type, string[]? Arguments)> Chain(string typeName, string[]? arguments)
	{
		if (!_types.TryGetValue(typeName, out TypeDefinitionHandle handle)) yield break;
		while (true)
		{
			TypeDefinition type = _md.GetTypeDefinition(handle);
			yield return (type, arguments);
			EntityHandle parent = type.BaseType;
			if (parent.IsNil) yield break;
			if (parent.Kind == HandleKind.TypeDefinition)
			{
				(handle, arguments) = ((TypeDefinitionHandle)parent, null);
			}
			else if (parent.Kind == HandleKind.TypeSpecification
				&& _names.Instance(_md, (TypeSpecificationHandle)parent, arguments) is { Type.Kind: HandleKind.TypeDefinition } generic)
			{
				(handle, arguments) = ((TypeDefinitionHandle)generic.Type, generic.Arguments);
			}
			else
			{
				yield break;
			}
		}
	}

	// Every member of an interface of Core and of the interfaces it extends, generic ones too.
	void Ask(EntityHandle handle, string[]? arguments, HashSet<string> asked)
	{
		string[]? own = null;
		if (handle.Kind == HandleKind.TypeSpecification)
		{
			if (_names.Instance(_md, (TypeSpecificationHandle)handle, arguments) is not { } generic) return;
			(handle, own) = generic;
		}

		// An interface from outside Core is not Core's to change.
		if (handle.Kind != HandleKind.TypeDefinition) return;
		TypeDefinition type = _md.GetTypeDefinition((TypeDefinitionHandle)handle);
		foreach (MethodDefinitionHandle methodHandle in type.GetMethods())
		{
			MethodDefinition method = _md.GetMethodDefinition(methodHandle);
			if ((method.Attributes & MethodAttributes.Abstract) != 0) asked.Add(Signature(method, own));
		}

		foreach (InterfaceImplementationHandle parent in type.GetInterfaceImplementations())
			Ask(_md.GetInterfaceImplementation(parent).Interface, own, asked);
	}

	string Declared(EntityHandle handle, string[]? context)
	{
		if (handle.Kind == HandleKind.MethodDefinition)
			return Signature(_md.GetMethodDefinition((MethodDefinitionHandle)handle), null);

		MemberReference member = _md.GetMemberReference((MemberReferenceHandle)handle);
		string[]? arguments = member.Parent.Kind == HandleKind.TypeSpecification
			? _names.Instance(_md, (TypeSpecificationHandle)member.Parent, context)?.Arguments
			: null;
		return Names.Method(_md.GetString(member.Name), member.DecodeMethodSignature(_names, arguments));
	}

	string Signature(MethodDefinition method, string[]? arguments)
		=> Names.Method(_md.GetString(method.Name), method.DecodeSignature(_names, arguments));

	string Shape(TypeDefinition type)
	{
		string baseName = type.BaseType.Kind == HandleKind.TypeReference
			? _md.GetString(_md.GetTypeReference((TypeReferenceHandle)type.BaseType).Name)
			: "";
		string kind = (type.Attributes & TypeAttributes.Interface) != 0 ? "interface"
			: baseName switch
			{
				"ValueType" => "struct",
				// The one instance field of an enum has its underlying type.
				"Enum" => "enum : " + type
					.GetFields()
					.Select(_md.GetFieldDefinition)
					.Single(static f => (f.Attributes & FieldAttributes.Static) == 0)
					.DecodeSignature(_names, null),
				_ => "class",
			};

		IEnumerable<string> parameters = type.GetGenericParameters().Select(handle =>
		{
			GenericParameter parameter = _md.GetGenericParameter(handle);
			IEnumerable<string> constraints = parameter
				.GetConstraints()
				.Select(c => TypeName(_md.GetGenericParameterConstraint(c).Type))
				.Order(StringComparer.Ordinal);
			return $"{(int)parameter.Attributes}:{string.Join("&", constraints)}";
		});

		string list = string.Join(", ", parameters);
		return list.Length == 0 ? kind : $"{kind}<{list}>";
	}

	string TypeName(EntityHandle handle) => handle.Kind switch
	{
		HandleKind.TypeDefinition => _names.GetTypeFromDefinition(_md, (TypeDefinitionHandle)handle, 0),
		HandleKind.TypeReference => _names.GetTypeFromReference(_md, (TypeReferenceHandle)handle, 0),
		_ => _names.GetTypeFromSpecification(_md, null, (TypeSpecificationHandle)handle, 0),
	};

	int Reach(TypeDefinitionHandle handle, string consumer)
	{
		TypeDefinition type = _md.GetTypeDefinition(handle);
		// The type visibilities, as the member access values below.
		int access = (type.Attributes & TypeAttributes.VisibilityMask) switch
		{
			TypeAttributes.Public or TypeAttributes.NestedPublic => 6,
			TypeAttributes.NestedFamORAssem => 5,
			TypeAttributes.NestedFamily => 4,
			TypeAttributes.NotPublic or TypeAttributes.NestedAssembly => 3,
			TypeAttributes.NestedFamANDAssem => 2,
			_ => 1,
		};
		int reach = Reach(access, _friends.Contains(consumer));
		return type.IsNested ? Math.Min(reach, Reach(type.GetDeclaringType(), consumer)) : reach;
	}

	// 1 private, 2 private protected, 3 internal, 4 protected, 5 protected internal, 6 public.
	static int Reach(int access, bool friend) => access switch
	{
		6 => 2,
		5 => friend ? 2 : 1,
		4 => 1,
		3 => friend ? 2 : 0,
		2 => friend ? 1 : 0,
		_ => 0,
	};
}

// A signature as text, the same on both sides: type names without their assembly.
sealed class Names : ISignatureTypeProvider<string, string[]?>
{
	public static string Method(string name, MethodSignature<string> signature)
		=> $"{(signature.Header.IsInstance ? "instance " : "static ")}{signature.ReturnType} {name}`{signature.GenericParameterCount}({string.Join(", ", signature.ParameterTypes)})";

	// The generic type and the arguments of an instantiation such as Base<A, B>; null for any other specification.
	public (EntityHandle Type, string[] Arguments)? Instance(MetadataReader reader, TypeSpecificationHandle handle, string[]? context)
	{
		BlobReader blob = reader.GetBlobReader(reader.GetTypeSpecification(handle).Signature);
		if (blob.ReadSignatureTypeCode() != SignatureTypeCode.GenericTypeInstance) return null;
		blob.ReadCompressedInteger(); // class or struct
		EntityHandle type = blob.ReadTypeHandle();
		var decoder = new SignatureDecoder<string, string[]?>(this, reader, context);
		var arguments = new string[blob.ReadCompressedInteger()];
		for (int i = 0; i < arguments.Length; i++) arguments[i] = decoder.DecodeType(ref blob);
		return (type, arguments);
	}

	public string GetTypeFromDefinition(MetadataReader reader, TypeDefinitionHandle handle, byte rawTypeKind)
	{
		if (rawTypeKind == (byte)SignatureTypeKind.ValueType) return "struct " + GetTypeFromDefinition(reader, handle, 0);

		TypeDefinition type = reader.GetTypeDefinition(handle);
		string name = reader.GetString(type.Name);
		if (type.IsNested) return GetTypeFromDefinition(reader, type.GetDeclaringType(), 0) + "+" + name;
		return type.Namespace.IsNil ? name : reader.GetString(type.Namespace) + "." + name;
	}

	public string GetTypeFromReference(MetadataReader reader, TypeReferenceHandle handle, byte rawTypeKind)
	{
		if (rawTypeKind == (byte)SignatureTypeKind.ValueType) return "struct " + GetTypeFromReference(reader, handle, 0);

		TypeReference type = reader.GetTypeReference(handle);
		string name = reader.GetString(type.Name);
		if (type.ResolutionScope.Kind == HandleKind.TypeReference) return GetTypeFromReference(reader, (TypeReferenceHandle)type.ResolutionScope, 0) + "+" + name;
		return type.Namespace.IsNil ? name : reader.GetString(type.Namespace) + "." + name;
	}

	public string GetTypeFromSpecification(MetadataReader reader, string[]? context, TypeSpecificationHandle handle, byte rawTypeKind)
		=> reader.GetTypeSpecification(handle).DecodeSignature(this, context);

	public string GetPrimitiveType(PrimitiveTypeCode typeCode) => typeCode.ToString();

	public string GetSZArrayType(string elementType) => elementType + "[]";

	public string GetArrayType(string elementType, ArrayShape shape) => elementType + "[" + new string(',', shape.Rank - 1) + "]";

	public string GetByReferenceType(string elementType) => elementType + "&";

	public string GetPointerType(string elementType) => elementType + "*";

	public string GetPinnedType(string elementType) => elementType + " pinned";

	public string GetGenericInstantiation(string genericType, ImmutableArray<string> typeArguments) => genericType + "<" + string.Join(", ", typeArguments) + ">";

	public string GetGenericTypeParameter(string[]? genericContext, int index) => genericContext is null ? "!" + index : genericContext[index];

	public string GetGenericMethodParameter(string[]? genericContext, int index) => "!!" + index;

	public string GetModifiedType(string modifier, string unmodifiedType, bool isRequired) => $"{unmodifiedType} {(isRequired ? "modreq" : "modopt")}({modifier})";

	public string GetFunctionPointerType(MethodSignature<string> signature) => Method("*", signature);
}
