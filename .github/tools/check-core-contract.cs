// Packages that are already published must keep working beside a newer Core: they ask for "this version or later", and they call Core's internals.
//
//   dotnet run --file .github/tools/check-core-contract.cs -- <Core's bin/Release folder>
//
// Every 11.x version of every sibling package is read from nuget.org, and two things are checked against the Core built here:
//   1. every Core type and member its assemblies refer to is still there, with the same signature, and visible to it;
//   2. no Core class or interface it derives from has gained an abstract member since the Core it was built with.
// When this fails: keep the old member with its old signature and add the new one beside it.
#:property PublishAot=false

using System.Collections.Immutable;
using System.IO.Compression;
using System.Net.Http.Json;
using System.Reflection;
using System.Reflection.Metadata;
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

	foreach (string version in listed.versions.Where(static v => v.StartsWith("11.", StringComparison.Ordinal) && !v.Contains('-')))
	{
		using ZipArchive package = await Download(id, version);
		string builtWith = CoreDependency(package);
		foreach (ZipArchiveEntry entry in package.Entries)
		{
			string[] parts = entry.FullName.Split('/');
			if (parts is not ["lib", var framework, var file] || !file.EndsWith(".dll", StringComparison.OrdinalIgnoreCase)) continue;

			// A .NET Framework application takes Core's netstandard2.0 build.
			string coreFramework = framework.StartsWith("net4", StringComparison.Ordinal) ? "netstandard2.0" : framework;
			string path = Path.Combine(builds, coreFramework, CoreId + ".dll");
			if (!File.Exists(path))
			{
				Console.WriteLine($"PROBLEM {id} {version} {framework}: Core was not built for {coreFramework} ({path}). Build Source/Core for every target first.");
				problems++;
				continue;
			}

			using var current = new Core(File.OpenRead(path));
			Core previous = await Published(builtWith, coreFramework);
			assemblies++;
			problems += Check(Read(entry), $"{id} {version} {framework} (built with Core {builtWith})", current, previous);
		}
	}
}

foreach (Core core in published.Values) core.Dispose();

// Nothing read is a broken check, not a clean one.
if (assemblies == 0)
{
	Console.WriteLine("PROBLEM no published assembly was read, so nothing was checked.");
	problems++;
}

Console.WriteLine($"{assemblies} published assemblies checked, {problems} problems.");
if (problems != 0)
	Console.WriteLine("Core no longer offers what a published package uses. Keep the old member with its old signature and add the new one beside it.");

return problems == 0 ? 0 : 1;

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

static string CoreDependency(ZipArchive package)
{
	ZipArchiveEntry entry = package.Entries.Single(static e => !e.FullName.Contains('/') && e.FullName.EndsWith(".nuspec", StringComparison.Ordinal));
	using Stream stream = entry.Open();
	string version = System.Xml.Linq.XDocument.Load(stream)
		.Descendants()
		.First(static e => e.Name.LocalName == "dependency" && (string?)e.Attribute("id") == CoreId)
		.Attribute("version")!
		.Value;
	// "11.1.0", "[11.1.0]" or "[11.1.0, )": the lower bound is the Core it was built with.
	return version.Trim('[', ']', '(', ')').Split(',')[0].Trim();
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

	// The name of the Core type an entity refers to (through a generic instantiation too), or null for any other type.
	string? CoreType(EntityHandle handle)
	{
		if (handle.Kind == HandleKind.TypeSpecification)
		{
			BlobReader blob = md.GetBlobReader(md.GetTypeSpecification((TypeSpecificationHandle)handle).Signature);
			if (blob.ReadSignatureTypeCode() != SignatureTypeCode.GenericTypeInstance) return null;
			blob.ReadCompressedInteger();
			handle = blob.ReadTypeHandle();
		}

		if (handle.Kind != HandleKind.TypeReference) return null;
		var reference = (TypeReferenceHandle)handle;
		for (EntityHandle scope = reference; ; scope = md.GetTypeReference((TypeReferenceHandle)scope).ResolutionScope)
		{
			if (scope.Kind == HandleKind.TypeReference) continue;
			return scope.Kind == HandleKind.AssemblyReference
				&& md.GetString(md.GetAssemblyReference((AssemblyReferenceHandle)scope).Name) == CoreId
					? names.GetTypeFromReference(md, reference, 0)
					: null;
		}
	}

	foreach (TypeReferenceHandle handle in md.TypeReferences)
	{
		if (CoreType(handle) is string name && !current.Offers(name, consumer))
			Problem($"the type is gone or no longer visible: {name}");
	}

	foreach (MemberReferenceHandle handle in md.MemberReferences)
	{
		MemberReference member = md.GetMemberReference(handle);
		if (CoreType(member.Parent) is not string type) continue;
		members++;
		string signature = member.GetKind() == MemberReferenceKind.Method
			? Names.Method(md.GetString(member.Name), member.DecodeMethodSignature(names, null))
			: md.GetString(member.Name) + " : " + member.DecodeFieldSignature(names, null);
		if (current.Find(type, signature, consumer) is string wrong)
			Problem($"{wrong}: {type} :: {signature}");
	}

	foreach (TypeDefinitionHandle handle in md.TypeDefinitions)
	{
		TypeDefinition definition = md.GetTypeDefinition(handle);
		IEnumerable<EntityHandle> parents = definition
			.GetInterfaceImplementations()
			.Select(i => md.GetInterfaceImplementation(i).Interface)
			.Prepend(definition.BaseType);

		foreach (EntityHandle parent in parents)
		{
			if (parent.IsNil || CoreType(parent) is not string name) continue;
			foreach (string added in current.Abstract(name).Except(previous.Abstract(name)))
				Problem($"{names.GetTypeFromDefinition(md, handle, 0)} derives from {name}, which has gained an abstract member: {added}");
		}
	}

	Console.WriteLine($"{label}: {members} Core members, {problems} problems");
	return problems;
}

// The names are those of the JSON from nuget.org.
sealed record Versions(string[] versions);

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

	public bool Offers(string typeName, string consumer)
		=> _types.TryGetValue(typeName, out TypeDefinitionHandle handle) && Visible(handle, consumer);

	// null when the member is there and visible; otherwise what is wrong.
	public string? Find(string typeName, string signature, string consumer)
	{
		if (!_types.TryGetValue(typeName, out TypeDefinitionHandle handle)) return "the declaring type is gone";
		while (true)
		{
			TypeDefinition type = _md.GetTypeDefinition(handle);
			foreach (MethodDefinitionHandle methodHandle in type.GetMethods())
			{
				MethodDefinition method = _md.GetMethodDefinition(methodHandle);
				if (Signature(method) != signature) continue;
				return Visible((int)(method.Attributes & MethodAttributes.MemberAccessMask), consumer) ? null : "the member is no longer visible";
			}

			foreach (FieldDefinitionHandle fieldHandle in type.GetFields())
			{
				FieldDefinition field = _md.GetFieldDefinition(fieldHandle);
				if (_md.GetString(field.Name) + " : " + field.DecodeSignature(_names, null) != signature) continue;
				return Visible((int)(field.Attributes & FieldAttributes.FieldAccessMask), consumer) ? null : "the member is no longer visible";
			}

			if (type.BaseType.Kind != HandleKind.TypeDefinition) return "the member is gone or its signature changed";
			handle = (TypeDefinitionHandle)type.BaseType;
		}
	}

	// The abstract methods of a type and of its bases in Core, whether or not a type between them implements one:
	// the same list is made from the older Core, so only what is new differs.
	public IEnumerable<string> Abstract(string typeName)
	{
		if (!_types.TryGetValue(typeName, out TypeDefinitionHandle handle)) yield break;
		while (true)
		{
			TypeDefinition type = _md.GetTypeDefinition(handle);
			foreach (MethodDefinitionHandle methodHandle in type.GetMethods())
			{
				MethodDefinition method = _md.GetMethodDefinition(methodHandle);
				if (method.Attributes.HasFlag(MethodAttributes.Abstract)) yield return Signature(method);
			}

			if (type.BaseType.Kind != HandleKind.TypeDefinition) yield break;
			handle = (TypeDefinitionHandle)type.BaseType;
		}
	}

	public void Dispose() => _pe.Dispose();

	string Signature(MethodDefinition method)
		=> Names.Method(_md.GetString(method.Name), method.DecodeSignature(_names, null));

	bool Visible(TypeDefinitionHandle handle, string consumer)
	{
		TypeDefinition type = _md.GetTypeDefinition(handle);
		return (type.Attributes & TypeAttributes.VisibilityMask) switch
		{
			TypeAttributes.Public => true,
			TypeAttributes.NestedPublic or TypeAttributes.NestedFamily or TypeAttributes.NestedFamORAssem => Visible(type.GetDeclaringType(), consumer),
			TypeAttributes.NotPublic => _friends.Contains(consumer),
			TypeAttributes.NestedAssembly or TypeAttributes.NestedFamANDAssem => _friends.Contains(consumer) && Visible(type.GetDeclaringType(), consumer),
			_ => false,
		};
	}

	// The access values are the same for methods and fields: 2 private protected, 3 internal, 4 protected, 5 protected internal, 6 public.
	bool Visible(int access, string consumer) => access switch
	{
		4 or 5 or 6 => true,
		2 or 3 => _friends.Contains(consumer),
		_ => false,
	};
}

// A signature as text, the same on both sides: type names without their assembly.
sealed class Names : ISignatureTypeProvider<string, object?>
{
	public static string Method(string name, MethodSignature<string> signature)
		=> $"{(signature.Header.IsInstance ? "instance " : "static ")}{signature.ReturnType} {name}`{signature.GenericParameterCount}({string.Join(", ", signature.ParameterTypes)})";

	public string GetTypeFromDefinition(MetadataReader reader, TypeDefinitionHandle handle, byte rawTypeKind)
	{
		TypeDefinition type = reader.GetTypeDefinition(handle);
		string name = reader.GetString(type.Name);
		if (type.IsNested) return GetTypeFromDefinition(reader, type.GetDeclaringType(), 0) + "+" + name;
		return type.Namespace.IsNil ? name : reader.GetString(type.Namespace) + "." + name;
	}

	public string GetTypeFromReference(MetadataReader reader, TypeReferenceHandle handle, byte rawTypeKind)
	{
		TypeReference type = reader.GetTypeReference(handle);
		string name = reader.GetString(type.Name);
		if (type.ResolutionScope.Kind == HandleKind.TypeReference) return GetTypeFromReference(reader, (TypeReferenceHandle)type.ResolutionScope, 0) + "+" + name;
		return type.Namespace.IsNil ? name : reader.GetString(type.Namespace) + "." + name;
	}

	public string GetTypeFromSpecification(MetadataReader reader, object? context, TypeSpecificationHandle handle, byte rawTypeKind)
		=> reader.GetTypeSpecification(handle).DecodeSignature(this, context);

	public string GetPrimitiveType(PrimitiveTypeCode typeCode) => typeCode.ToString();

	public string GetSZArrayType(string elementType) => elementType + "[]";

	public string GetArrayType(string elementType, ArrayShape shape) => elementType + "[" + new string(',', shape.Rank - 1) + "]";

	public string GetByReferenceType(string elementType) => elementType + "&";

	public string GetPointerType(string elementType) => elementType + "*";

	public string GetPinnedType(string elementType) => elementType + " pinned";

	public string GetGenericInstantiation(string genericType, ImmutableArray<string> typeArguments) => genericType + "<" + string.Join(", ", typeArguments) + ">";

	public string GetGenericTypeParameter(object? genericContext, int index) => "!" + index;

	public string GetGenericMethodParameter(object? genericContext, int index) => "!!" + index;

	public string GetModifiedType(string modifier, string unmodifiedType, bool isRequired) => $"{unmodifiedType} {(isRequired ? "modreq" : "modopt")}({modifier})";

	public string GetFunctionPointerType(MethodSignature<string> signature) => Method("*", signature);
}
