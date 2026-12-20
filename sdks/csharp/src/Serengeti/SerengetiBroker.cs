using System.Reflection;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace Serengeti;

/// <summary>
/// An in-process Serengeti MQTT broker.
/// Build the native library with <c>cargo build --release -p serengeti-ffi</c>
/// and run from the repository root or set <c>SERENGETI_LIBRARY</c> to the
/// shared library (or a directory containing it).
/// </summary>
public sealed class SerengetiBroker : IDisposable
{
    private const string Library = "serengeti";
    private static readonly object ResolverLock = new();
    private static bool _resolverRegistered;

    private readonly object _gate = new();
    private IntPtr _handle;
    private volatile bool _running;

    /* ---------- public properties ---------- */

    public string Host { get; }
    public int Port { get; }
    public string Address => Host.Contains(':') && !Host.StartsWith('[')
        ? $"[{Host}]:{Port}"
        : $"{Host}:{Port}";
    public bool Running => _running;

    public static string LibraryVersion
    {
        get
        {
            EnsureResolver();
            IntPtr ptr = NativeVersion();
            return ptr == IntPtr.Zero ? string.Empty : Marshal.PtrToStringUTF8(ptr) ?? string.Empty;
        }
    }

    /* ---------- construction ---------- */

    private SerengetiBroker(string configJson)
    {
        EnsureResolver();
        IntPtr handle = NativeBrokerStart(configJson, out IntPtr errorPtr);
        if (handle == IntPtr.Zero)
        {
            string message = "unknown error";
            if (errorPtr != IntPtr.Zero)
            {
                message = Marshal.PtrToStringUTF8(errorPtr) ?? message;
                NativeStringFree(errorPtr);
            }
            throw new InvalidOperationException($"failed to start embedded broker: {message}");
        }
        _handle = handle;
        _running = true;
        Host = Marshal.PtrToStringUTF8(NativeBrokerHost(handle)) ?? string.Empty;
        Port = NativeBrokerPort(handle);
    }

    public static SerengetiBroker Start() => new("{}");

    public static SerengetiBroker Start(string host, int port) =>
        CreateBuilder().WithHost(host).WithPort(port).Start();

    public static SerengetiBroker StartWithJson(string configJson) => new(configJson);

    public static Builder CreateBuilder() => new();

    public sealed class Builder
    {
        private string _host = "127.0.0.1";
        private int _port = 0;
        private string? _authFile;
        private string? _storagePath;
        private int? _bufferSize;
        private int? _socketBacklog;
        private int? _maxReadBufferSize;
        private int? _maxRetainedBufferSize;
        private int? _maxPacketErrors;
        private int? _messageSendTimeout;
        private int? _workerThreads;

        public Builder WithHost(string host) { _host = host; return this; }
        public Builder WithPort(int port) { _port = port; return this; }
        public Builder WithAuthFile(string authFile) { _authFile = authFile; return this; }
        public Builder WithStoragePath(string storagePath) { _storagePath = storagePath; return this; }
        public Builder WithBufferSize(int value) { _bufferSize = value; return this; }
        public Builder WithSocketBacklog(int value) { _socketBacklog = value; return this; }
        public Builder WithMaxReadBufferSize(int value) { _maxReadBufferSize = value; return this; }
        public Builder WithMaxRetainedBufferSize(int value) { _maxRetainedBufferSize = value; return this; }
        public Builder WithMaxPacketErrors(int value) { _maxPacketErrors = value; return this; }
        public Builder WithMessageSendTimeout(int value) { _messageSendTimeout = value; return this; }
        public Builder WithWorkerThreads(int value) { _workerThreads = value; return this; }

        public SerengetiBroker Start()
        {
            var options = new Dictionary<string, object?>
            {
                ["host"] = _host,
                ["port"] = _port,
            };
            if (_authFile != null) options["auth_file"] = _authFile;
            if (_storagePath != null) options["storage_path"] = _storagePath;
            if (_bufferSize.HasValue) options["buffer_size"] = _bufferSize.Value;
            if (_socketBacklog.HasValue) options["socket_backlog"] = _socketBacklog.Value;
            if (_maxReadBufferSize.HasValue) options["max_read_buffer_size"] = _maxReadBufferSize.Value;
            if (_maxRetainedBufferSize.HasValue) options["max_retained_buffer_size"] = _maxRetainedBufferSize.Value;
            if (_maxPacketErrors.HasValue) options["max_packet_errors"] = _maxPacketErrors.Value;
            if (_messageSendTimeout.HasValue) options["message_send_timeout"] = _messageSendTimeout.Value;
            if (_workerThreads.HasValue) options["worker_threads"] = _workerThreads.Value;
            return new SerengetiBroker(JsonSerializer.Serialize(options));
        }
    }

    /* ---------- lifecycle ---------- */

    public void Stop()
    {
        lock (_gate)
        {
            StopLocked();
        }
    }

    private void StopLocked()
    {
        if (!_running || _handle == IntPtr.Zero)
        {
            return;
        }
        int rc = NativeBrokerStop(_handle);
        _running = false;
        if (rc != 0)
        {
            IntPtr error = NativeBrokerLastError(_handle);
            string message = error == IntPtr.Zero
                ? "unknown error"
                : Marshal.PtrToStringUTF8(error) ?? "unknown error";
            throw new InvalidOperationException($"failed to stop embedded broker: {message}");
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            IntPtr handle = _handle;
            if (handle == IntPtr.Zero)
            {
                return;
            }
            try
            {
                if (_running)
                {
                    StopLocked();
                }
            }
            finally
            {
                _running = false;
                _handle = IntPtr.Zero;
                NativeBrokerFree(handle);
            }
        }
    }

    /* ---------- library discovery ---------- */

    private static string LibraryFilename()
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows)) return "serengeti.dll";
        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX)) return "libserengeti.dylib";
        return "libserengeti.so";
    }

    private static List<string> Candidates()
    {
        string filename = LibraryFilename();
        var candidates = new List<string>();
        string? explicitPath = Environment.GetEnvironmentVariable("SERENGETI_LIBRARY");
        if (!string.IsNullOrEmpty(explicitPath))
        {
            string full = Path.GetFullPath(explicitPath);
            candidates.Add(Directory.Exists(full) ? Path.Combine(full, filename) : full);
        }
        foreach (string start in new[] { Directory.GetCurrentDirectory(), AppContext.BaseDirectory })
        {
            var dir = new DirectoryInfo(start);
            for (int depth = 0; dir != null && depth < 8; depth++, dir = dir.Parent)
            {
                candidates.Add(Path.Combine(dir.FullName, "target", "release", filename));
                candidates.Add(Path.Combine(dir.FullName, "target", "debug", filename));
            }
        }
        candidates.Add(Path.Combine(AppContext.BaseDirectory, filename));
        return candidates;
    }

    public static string FindLibrary()
    {
        var candidates = Candidates();
        foreach (string candidate in candidates)
        {
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }
        throw new InvalidOperationException(
            "Could not find " + LibraryFilename() + ". Build it with " +
            "`cargo build --release -p serengeti-ffi` and set SERENGETI_LIBRARY " +
            "to the shared library. Tried: " + string.Join(", ", candidates));
    }

    private static void EnsureResolver()
    {
        lock (ResolverLock)
        {
            if (_resolverRegistered)
            {
                return;
            }
            NativeLibrary.SetDllImportResolver(typeof(SerengetiBroker).Assembly, ResolveLibrary);
            _resolverRegistered = true;
        }
    }

    private static IntPtr ResolveLibrary(string libraryName, Assembly assembly, DllImportSearchPath? searchPath)
    {
        if (libraryName != Library)
        {
            return IntPtr.Zero;
        }
        foreach (string candidate in Candidates())
        {
            if (File.Exists(candidate) && NativeLibrary.TryLoad(candidate, out IntPtr handle))
            {
                return handle;
            }
        }
        foreach (string name in new[] { "serengeti", "libserengeti.so", "libserengeti.dylib", "serengeti.dll" })
        {
            if (NativeLibrary.TryLoad(name, assembly, searchPath, out IntPtr handle))
            {
                return handle;
            }
        }
        return IntPtr.Zero;
    }

    /* ---------- native imports ---------- */

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_broker_start")]
    private static extern IntPtr NativeBrokerStart(
        [MarshalAs(UnmanagedType.LPUTF8Str)] string configJson,
        out IntPtr errorOut);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_broker_port")]
    private static extern ushort NativeBrokerPort(IntPtr broker);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_broker_host")]
    private static extern IntPtr NativeBrokerHost(IntPtr broker);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_broker_last_error")]
    private static extern IntPtr NativeBrokerLastError(IntPtr broker);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_broker_stop")]
    private static extern int NativeBrokerStop(IntPtr broker);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_broker_free")]
    private static extern void NativeBrokerFree(IntPtr broker);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_string_free")]
    private static extern void NativeStringFree(IntPtr value);

    [DllImport(Library, CallingConvention = CallingConvention.Cdecl, EntryPoint = "serengeti_version")]
    private static extern IntPtr NativeVersion();
}
