// Run an embedded Serengeti broker (Node.js SDK) for benchmark/compare.sh.
const path = require("node:path");
const { SerengetiBroker } = require(
	path.resolve(__dirname, "..", "..", "sdks", "node"),
);

function arg(name, fallback) {
	const index = process.argv.indexOf(`--${name}`);
	if (index >= 0 && index + 1 < process.argv.length) {
		return process.argv[index + 1];
	}
	return fallback;
}

const broker = new SerengetiBroker({
	host: arg("host", "127.0.0.1"),
	port: Number(arg("port", "1883")),
});
console.log(`listening ${broker.address}`);

// Keep the event loop alive while the broker thread serves MQTT traffic.
const keepAlive = setInterval(() => {}, 1 << 30);
let closed = false;
function shutdown() {
	if (closed) return;
	closed = true;
	clearInterval(keepAlive);
	broker.close();
	process.exit(0);
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
