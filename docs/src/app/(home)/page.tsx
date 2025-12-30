import Link from "next/link";

export default function HomePage() {
  return (
    <div className="flex flex-1 flex-col">
      <div className="relative overflow-hidden border border-dashed p-6 px-4 py-12">
        <h1 className="mb-4 text-xl font-medium">
          High-performance MQTT broker
        </h1>
        <p className="text-muted-foreground">
          Built in Rust with full MQTT 3.1.1 support, authentication, and
          persistent storage.
        </p>
        <div className="mt-6">
          <Link
            href="/docs/getting-started"
            className="inline-flex items-center justify-center rounded-md text-sm font-medium ring-offset-background transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50 border hover:bg-accent hover:text-accent-foreground h-10 px-4 py-2"
          >
            Get Started
          </Link>
        </div>
        <span className="absolute text-xs left-6 bottom-6 text-muted-foreground font-mono">
          Features
        </span>
        <div className="relative ml-auto -mt-12 -mb-16 pointer-events-none select-none w-[400px] min-w-[400px] flex items-center justify-center bg-gradient-to-br from-amber-100/20 to-orange-100/20 dark:from-amber-900/20 dark:to-orange-900/20 rounded-lg border border-dashed p-8">
          <div className="text-center space-y-3">
            <div className="text-6xl font-bold text-primary">🦁</div>
            <div className="text-lg font-semibold">MQTT 3.1.1</div>
            <div className="text-sm text-muted-foreground">
              Full compliance with QoS 0/1/2
            </div>
            <div className="flex gap-2 justify-center text-xs text-muted-foreground font-mono mt-4">
              <span>CONNECT</span>
              <span>•</span>
              <span>PUBLISH</span>
              <span>•</span>
              <span>SUBSCRIBE</span>
            </div>
          </div>
        </div>
      </div>

      <div className="flex gap-4 border border-dashed p-6 mt-6 px-4">
        <div className="w-16 h-16 rounded-lg bg-amber-500/10 flex items-center justify-center flex-shrink-0">
          <svg
            className="w-8 h-8 text-amber-600"
            fill="currentColor"
            viewBox="0 0 24 24"
          >
            <path d="M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm0 18c-4.42 0-8-3.58-8-8s3.58-8 8-8 8 3.58 8 8-3.58 8-8 8z" />
          </svg>
        </div>
        <div>
          <h2 className="text-sm font-medium mb-2">
            Inspired by the African savanna
          </h2>
          <div className="flex items-center gap-2 -mx-1.5">
            <span className="text-xs text-muted-foreground">
              Built with Rust • Event-driven • Production-ready
            </span>
          </div>
        </div>
      </div>

      <div className="mt-6 grid gap-2.5 grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 px-4 pb-12">
        <Link
          href="/docs/getting-started"
          className="group relative aspect-[1.91/1] flex flex-col border border-dashed p-4 transition-all hover:bg-accent"
        >
          <p className="font-mono text-xs mb-2 text-muted-foreground">
            Quick Start
          </p>
          <p className="text-xl font-medium">Get Started</p>
        </Link>

        <Link
          href="/docs/authentication"
          className="group relative aspect-[1.91/1] flex flex-col border border-dashed p-4 transition-all hover:bg-accent"
        >
          <p className="font-mono text-xs mb-2 text-muted-foreground">
            Security
          </p>
          <p className="text-xl font-medium">Authentication</p>
        </Link>

        <Link
          href="/docs/storage"
          className="group relative aspect-[1.91/1] flex flex-col border border-dashed p-4 transition-all hover:bg-accent"
        >
          <p className="font-mono text-xs mb-2 text-muted-foreground">Data</p>
          <p className="text-xl font-medium">Persistent Storage</p>
        </Link>

        <Link
          href="/docs/configuration"
          className="group relative aspect-[1.91/1] flex flex-col border border-dashed p-4 transition-all hover:bg-accent"
        >
          <p className="font-mono text-xs mb-2 text-muted-foreground">Setup</p>
          <p className="text-xl font-medium">Configuration</p>
        </Link>

        <Link
          href="/docs/protocol"
          className="group relative aspect-[1.91/1] flex flex-col border border-dashed p-4 transition-all hover:bg-accent"
        >
          <p className="font-mono text-xs mb-2 text-muted-foreground">Spec</p>
          <p className="text-xl font-medium">MQTT Protocol</p>
        </Link>

        <Link
          href="/docs/architecture"
          className="group relative aspect-[1.91/1] flex flex-col border border-dashed p-4 transition-all hover:bg-accent"
        >
          <p className="font-mono text-xs mb-2 text-muted-foreground">
            Internals
          </p>
          <p className="text-xl font-medium">Architecture</p>
        </Link>
      </div>
    </div>
  );
}
