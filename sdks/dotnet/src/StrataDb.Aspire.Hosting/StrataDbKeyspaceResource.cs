namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// A logical StrataDB namespace/keyspace child resource hosted by a <see cref="StrataDbServerResource"/>.
/// </summary>
public class StrataDbKeyspaceResource
    : Resource, IResourceWithParent<StrataDbServerResource>, IResourceWithConnectionString, IResourceWithWaitSupport
{
    public StrataDbKeyspaceResource(
        string name,
        string @namespace,
        string keyspaceName,
        StrataDbServerResource parent)
        : base(name)
    {
        ArgumentNullException.ThrowIfNull(parent);
        ValidateSegment(@namespace, nameof(@namespace));
        ValidateSegment(keyspaceName, nameof(keyspaceName));

        Parent = parent;
        Namespace = @namespace;
        KeyspaceName = keyspaceName;
    }

    public StrataDbServerResource Parent { get; }

    public string Namespace { get; }

    public string KeyspaceName { get; }

    /// <summary>
    /// Connection string expression including the parent HTTP endpoint plus default
    /// <c>Namespace</c> and <c>Keyspace</c> settings.
    /// </summary>
    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"{Parent};Namespace={Namespace};Keyspace={KeyspaceName}");

    private static void ValidateSegment(string value, string paramName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);
        if (value.IndexOfAny([';', '=', '\r', '\n', '\0']) >= 0 || value.Any(char.IsWhiteSpace))
        {
            throw new ArgumentException(
                $"StrataDB {paramName} '{value}' must not contain whitespace, ';', '=', or control characters.",
                paramName);
        }
    }
}
