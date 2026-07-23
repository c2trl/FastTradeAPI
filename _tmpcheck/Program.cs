using System.Reflection;
using NATS.Client.JetStream;

var t = typeof(NatsJSPublishConcurrentFuture);
Console.WriteLine($"FullName: {t.FullName}");
Console.WriteLine($"IsClass: {t.IsClass}");
Console.WriteLine($"IsValueType: {t.IsValueType}");
Console.WriteLine($"IsPublic: {t.IsPublic}");
Console.WriteLine($"IsSealed: {t.IsSealed}");
Console.WriteLine($"IsAbstract: {t.IsAbstract}");
Console.WriteLine($"Constructors:");
foreach (var c in t.GetConstructors(BindingFlags.Public | BindingFlags.Instance | BindingFlags.NonPublic))
    Console.WriteLine($"  {c}");
Console.WriteLine($"Properties: {string.Join(", ", t.GetProperties().Select(p => p.Name))}");
