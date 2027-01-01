namespace Aspire.Hosting;

/// <summary>Default OCI image coordinates for the StrataDB emulator container.</summary>
public static class StrataDbContainerImageDefaults
{
    public const string Registry = "ghcr.io";
    public const string Image = "bradwestness/stratadb-emulator";
    public const string Tag = "1.0.0-rc.1";
}
