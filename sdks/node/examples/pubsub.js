// Embed a Serengeti broker in Node and exchange a QoS 1 message with the
// dependency-free MQTT helper used by the test-suite.
//
//   cargo build --release -p serengeti-ffi
//   node sdks/node/scripts/build-addon.js
//   node sdks/node/examples/pubsub.js

const { SerengetiBroker } = require("../index.js");
const { MiniMqttClient } = require("../test/mqtt-client.js");

async function main() {
  const broker = new SerengetiBroker();
  try {
    console.log(`embedded Serengeti broker listening on ${broker.address}`);
    const subscriber = new MiniMqttClient();
    await subscriber.connect(broker.host, broker.port, "node-example-sub");
    await subscriber.subscribe("demo/#", 1);

    const publisher = new MiniMqttClient();
    await publisher.connect(broker.host, broker.port, "node-example-pub");
    await publisher.publish("demo/hello", Buffer.from("hello from Node.js"), 1);

    const message = await subscriber.nextPublish(3000);
    console.log(
      `received: ${message.topic} = ${message.payload.toString("utf8")}`,
    );
    subscriber.end();
    publisher.end();
  } finally {
    broker.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
