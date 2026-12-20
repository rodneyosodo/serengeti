using System.Runtime.InteropServices;
using Serengeti;

// Run an embedded Serengeti broker (.NET SDK) for benchmark/compare.sh.
string host = "127.0.0.1";
int port = 1883;
for (int i = 0; i < args.Length; i++)
{
    if (args[i] == "--host" && i + 1 < args.Length)
    {
        host = args[++i];
    }
    else if (args[i] == "--port" && i + 1 < args.Length)
    {
        port = int.Parse(args[++i]);
    }
}

using var broker = SerengetiBroker.CreateBuilder()
    .WithHost(host)
    .WithPort(port)
    .Start();
using var stopped = new ManualResetEventSlim(false);
using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
{
    context.Cancel = true;
    stopped.Set();
});
using var sigint = PosixSignalRegistration.Create(PosixSignal.SIGINT, context =>
{
    context.Cancel = true;
    stopped.Set();
});

Console.WriteLine($"listening {broker.Address}");
Console.Out.Flush();
stopped.Wait();
