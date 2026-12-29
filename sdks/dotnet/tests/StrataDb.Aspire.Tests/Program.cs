using StrataDb.Aspire.Tests;

Console.WriteLine("Running StrataDb.Aspire tests...");
await HostingTests.RunAllAsync();
await ClientIntegrationTests.RunAllAsync();
Console.WriteLine("All StrataDb.Aspire tests passed.");

namespace StrataDb.Aspire.Tests
{
    internal static class Assert
    {
        public static void Equal<T>(T expected, T actual)
        {
            if (!EqualityComparer<T>.Default.Equals(expected, actual))
            {
                throw new InvalidOperationException($"Assertion failed: expected '{expected}', got '{actual}'.");
            }
        }

        public static void True(bool condition, string message)
        {
            if (!condition)
            {
                throw new InvalidOperationException($"Assertion failed: {message}");
            }
        }

        public static void Throws<TException>(Action action) where TException : Exception
        {
            try
            {
                action();
            }
            catch (TException)
            {
                return;
            }
            throw new InvalidOperationException($"Expected {typeof(TException).Name} to be thrown.");
        }
    }
}
