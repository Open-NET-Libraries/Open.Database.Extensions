namespace Open.Database.Extensions;

// What the three result types share inside the package: the DbResult<T> that holds the case, and how to make one of the type from it.
// A helper generic over this reads and makes a result without boxing, and without a layer of its own around what it calls.
interface IResultShape<TSelf, T>
	where TSelf : struct, IResultShape<TSelf, T>
{
	DbResult<T> Core { get; }

	static abstract TSelf Wrap(DbResult<T> core);

	// The message of the exception for a result of this type that was never assigned.
	static abstract string NeverAssignedMessage { get; }
}
