package io.serengeti;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** End-to-end test of the Java Serengeti embedding SDK. */
public final class EmbeddedBrokerTest {

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void testMetadata() {
        check(!SerengetiBroker.findLibrary().isEmpty(), "library path");
        check(
            SerengetiBroker.libraryVersion().matches("\\d+\\.\\d+\\.\\d+.*"),
            "version: " + SerengetiBroker.libraryVersion()
        );
    }

    private static void testPubSubRoundTrip() throws Exception {
        SerengetiBroker broker = SerengetiBroker.start();
        try {
            check(broker.port() > 0, "ephemeral port assigned");
            check("127.0.0.1".equals(broker.host()), "default loopback host");
            check(
                broker.address().equals("127.0.0.1:" + broker.port()),
                "address"
            );

            try (
                MiniMqttClient subscriber = new MiniMqttClient(
                    broker.host(),
                    broker.port()
                );
                MiniMqttClient publisher = new MiniMqttClient(
                    broker.host(),
                    broker.port()
                )
            ) {
                subscriber.connect("java-sdk-sub");
                publisher.connect("java-sdk-pub");
                check(
                    subscriber.subscribe("sdk/java", 1) == 1,
                    "granted qos 1"
                );

                publisher.publish(
                    "sdk/java",
                    "hello from Java".getBytes(StandardCharsets.UTF_8),
                    1,
                    false
                );
                MiniMqttClient.Publish message = subscriber.nextPublish();
                check(message.topic().equals("sdk/java"), "topic");
                check(
                    new String(
                        message.payload(),
                        StandardCharsets.UTF_8
                    ).equals("hello from Java"),
                    "payload"
                );
                check(message.qos() == 1, "qos");
            }

            broker.stop();
            check(!broker.running(), "stopped");
        } finally {
            broker.close();
        }
    }

    private static void testRetainedMessages() throws Exception {
        try (SerengetiBroker broker = SerengetiBroker.start()) {
            try (
                MiniMqttClient publisher = new MiniMqttClient(
                    broker.host(),
                    broker.port()
                )
            ) {
                publisher.connect("java-retain-pub");
                publisher.publish(
                    "retained/java",
                    "last value".getBytes(StandardCharsets.UTF_8),
                    1,
                    true
                );
            }
            try (
                MiniMqttClient subscriber = new MiniMqttClient(
                    broker.host(),
                    broker.port()
                )
            ) {
                subscriber.connect("java-retain-sub");
                subscriber.subscribe("retained/java", 0);
                MiniMqttClient.Publish message = subscriber.nextPublish();
                check(
                    message.topic().equals("retained/java"),
                    "retained topic"
                );
                check(
                    Arrays.equals(
                        message.payload(),
                        "last value".getBytes(StandardCharsets.UTF_8)
                    ),
                    "retained payload"
                );
            }
        }
    }

    private static void testMultipleBrokersAndClose() {
        SerengetiBroker first = SerengetiBroker.start();
        SerengetiBroker second = SerengetiBroker.start();
        try {
            check(first.port() != second.port(), "distinct ephemeral ports");
        } finally {
            first.close();
            second.close();
            first.close(); // idempotent
        }
        check(!first.running(), "closed state");
    }

    private static void testInvalidConfig() {
        boolean threw = false;
        try {
            SerengetiBroker.startWithJson("{\"unknown_field\":1}");
        } catch (IllegalStateException e) {
            threw = e.getMessage().contains("invalid config JSON");
        }
        check(threw, "invalid config should throw");
    }

    private static void testBuilderOptions() throws Exception {
        try (
            SerengetiBroker broker = SerengetiBroker.builder()
                .host("127.0.0.1")
                .port(0)
                .workerThreads(1)
                .start()
        ) {
            check(broker.port() > 0, "builder port");
            try (
                MiniMqttClient client = new MiniMqttClient(
                    broker.host(),
                    broker.port()
                )
            ) {
                client.connect("java-builder-client");
            }
        }
    }

    public static void main(String[] args) throws Exception {
        testMetadata();
        testPubSubRoundTrip();
        testRetainedMessages();
        testMultipleBrokersAndClose();
        testInvalidConfig();
        testBuilderOptions();
        System.out.println("java SDK tests passed");
    }
}
