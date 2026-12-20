const test = require("node:test");
const assert = require("node:assert/strict");

const { SerengetiBroker, findLibrary, libraryVersion } = require("../index.js");
const { MiniMqttClient } = require("./mqtt-client.js");

test("library metadata is available", () => {
  assert.ok(findLibrary().length > 0);
  assert.match(libraryVersion(), /^\d+\.\d+\.\d+/);
});

test("embedded broker round-trips MQTT pub/sub", async (t) => {
  const broker = new SerengetiBroker();
  t.after(() => broker.close());
  assert.equal(broker.host, "127.0.0.1");
  assert.ok(broker.port > 0);
  assert.equal(broker.address, `127.0.0.1:${broker.port}`);
  assert.equal(broker.running, true);

  const subscriber = new MiniMqttClient();
  await subscriber.connect(broker.host, broker.port, "node-sdk-sub");
  t.after(() => subscriber.end());
  assert.equal(await subscriber.subscribe("sdk/node", 1), 1);

  const publisher = new MiniMqttClient();
  await publisher.connect(broker.host, broker.port, "node-sdk-pub");
  t.after(() => publisher.end());
  await publisher.publish("sdk/node", Buffer.from("hello from Node"), 1);

  const message = await subscriber.nextPublish(3000);
  assert.equal(message.topic, "sdk/node");
  assert.equal(message.payload.toString("utf8"), "hello from Node");
  assert.equal(message.qos, 1);

  broker.stop();
  assert.equal(broker.running, false);
});

test("retained messages survive across clients", async (t) => {
  const broker = SerengetiBroker.start();
  t.after(() => broker.close());

  const publisher = new MiniMqttClient();
  await publisher.connect(broker.host, broker.port, "node-retain-pub");
  t.after(() => publisher.end());
  await publisher.publish("retained/js", Buffer.from("last value"), 1, true);

  const subscriber = new MiniMqttClient();
  await subscriber.connect(broker.host, broker.port, "node-retain-sub");
  t.after(() => subscriber.end());
  await subscriber.subscribe("retained/js", 0);
  const message = await subscriber.nextPublish(3000);
  assert.equal(message.topic, "retained/js");
  assert.equal(message.payload.toString("utf8"), "last value");
});

test("close releases native resources and is idempotent", () => {
  const broker = new SerengetiBroker();
  broker.close();
  broker.close();
  assert.equal(broker.running, false);
});

test("multiple brokers can coexist on ephemeral ports", () => {
  const first = new SerengetiBroker();
  const second = new SerengetiBroker();
  try {
    assert.notEqual(first.port, second.port);
  } finally {
    first.close();
    second.close();
  }
});

test("invalid options and config are rejected", () => {
  assert.throws(
    () => new SerengetiBroker({ unknownOption: 1 }),
    /unknown SerengetiBroker option/,
  );
  assert.throws(
    () => new SerengetiBroker({ port: 70000 }),
    /invalid config JSON/,
  );
  assert.throws(
    () => new SerengetiBroker({ authFile: "/definitely/missing/auth.json" }),
    /auth/i,
  );
});
