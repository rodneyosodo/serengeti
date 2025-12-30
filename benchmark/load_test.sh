#!/bin/bash

# MQTT Broker Load Test Script
# Tests throughput, latency, and scalability

set -e

BROKER_HOST="${BROKER_HOST:-localhost}"
BROKER_PORT="${1:-5100}"

echo "========================================="
echo "MQTT Broker Performance Test Suite"
echo "========================================="
echo ""

# Function to check if broker is running
check_broker() {
    if ! nc -z $BROKER_HOST $BROKER_PORT 2>/dev/null; then
        echo "Error: Broker not running on $BROKER_HOST:$BROKER_PORT"
        exit 1
    fi
    echo "✓ Broker is running"
}

# Test 1: Single client throughput
test_single_client() {
    echo ""
    echo "Test 1: Single Client Throughput"
    echo "--------------------------------"

    # Requires mosquitto-clients
    if command -v mosquitto_pub &>/dev/null; then
        echo "Publishing 1,000 messages..."
        START=$(date +%s.%N)
        for i in {1..10000}; do
            echo "message $i" | mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/perf" -s -q 0 &
        done
        wait
        END=$(date +%s.%N)
        DIFF=$(echo "$END - $START" | bc)
        THROUGHPUT=$(echo "1000 / $DIFF" | bc)
        echo "Time: ${DIFF}s"
        echo "Throughput: ${THROUGHPUT} msg/sec"
    else
        echo "⚠ mosquitto_pub not found, skipping"
    fi
}

# Test 2: Multiple clients
test_multiple_clients() {
    echo ""
    echo "Test 2: Multiple Clients (100 clients)"
    echo "---------------------------------------"

    if command -v mosquitto_pub &>/dev/null; then
        echo "100 clients publishing 100 messages each (10,000 total)..."
        START=$(date +%s.%N)

        for client in {1..100}; do
            (
                for msg in {1..100}; do
                    echo "client${client}_msg${msg}" | mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/client${client}" -s -q 0
                done
            ) &
        done
        wait

        END=$(date +%s.%N)
        DIFF=$(echo "$END - $START" | bc)
        THROUGHPUT=$(echo "10000 / $DIFF" | bc)
        echo "Time: ${DIFF}s"
        echo "Throughput: ${THROUGHPUT} msg/sec"
    else
        echo "⚠ mosquitto_pub not found, skipping"
    fi
}

# Test 3: Pub/Sub pattern
test_pubsub() {
    echo ""
    echo "Test 3: Pub/Sub Pattern (1 pub, 10 sub)"
    echo "----------------------------------------"

    if command -v mosquitto_sub &>/dev/null && command -v mosquitto_pub &>/dev/null; then
        # Start 10 subscribers in background
        for i in {1..10}; do
            mosquitto_sub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/pubsub" -C 1000 >/dev/null 2>&1 &
        done

        sleep 1

        echo "Publishing 1,000 messages to 10 subscribers (10,000 deliveries)..."
        START=$(date +%s.%N)

        for i in {1..1000}; do
            echo "broadcast message $i" | mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/pubsub" -s -q 0
        done

        wait

        END=$(date +%s.%N)
        DIFF=$(echo "$END - $START" | bc)
        THROUGHPUT=$(echo "10000 / $DIFF" | bc)
        echo "Time: ${DIFF}s"
        echo "Delivery Throughput: ${THROUGHPUT} msg/sec"
    else
        echo "⚠ mosquitto_sub/pub not found, skipping"
    fi
}

# Test 4: Connection rate
test_connection_rate() {
    echo ""
    echo "Test 4: Connection Rate"
    echo "-----------------------"

    if command -v mosquitto_pub &>/dev/null; then
        echo "Creating 1,000 connections..."
        START=$(date +%s.%N)

        for i in {1..1000}; do
            echo "test" | mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/conn" -s -q 0 &
        done
        wait

        END=$(date +%s.%N)
        DIFF=$(echo "$END - $START" | bc)
        RATE=$(echo "1000 / $DIFF" | bc)
        echo "Time: ${DIFF}s"
        echo "Connection Rate: ${RATE} conn/sec"
    else
        echo "⚠ mosquitto_pub not found, skipping"
    fi
}

# Test 5: Retained message performance
test_retained() {
    echo ""
    echo "Test 5: Retained Messages"
    echo "-------------------------"

    if command -v mosquitto_pub &>/dev/null && command -v mosquitto_sub &>/dev/null; then
        # Publish 1000 retained messages
        echo "Publishing 1000 retained messages..."
        for i in {1..1000}; do
            echo "retained $i" | mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/retained/${i}" -s -q 0 -r
        done

        # Subscribe and measure time to receive all
        START=$(date +%s.%N)
        timeout 5 mosquitto_sub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/retained/#" -C 1000 >/dev/null 2>&1 || true
        END=$(date +%s.%N)
        DIFF=$(echo "$END - $START" | bc)

        echo "Time to receive 1000 retained: ${DIFF}s"

        # Cleanup
        for i in {1..1000}; do
            mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/retained/${i}" -n -r >/dev/null 2>&1
        done
    else
        echo "⚠ mosquitto_sub/pub not found, skipping"
    fi
}

# Test 6: Large payload performance
test_large_payload() {
    echo ""
    echo "Test 6: Large Payload (10KB messages)"
    echo "--------------------------------------"

    if command -v mosquitto_pub &>/dev/null; then
        # Create 10KB payload
        PAYLOAD=$(head -c 10240 /dev/urandom | base64)

        echo "Publishing 1,000 x 10KB messages..."
        START=$(date +%s.%N)

        for i in {1..1000}; do
            echo "$PAYLOAD" | mosquitto_pub -I loadtest -h $BROKER_HOST -p $BROKER_PORT -t "test/large" -s -q 0 &
        done
        wait

        END=$(date +%s.%N)
        DIFF=$(echo "$END - $START" | bc)
        THROUGHPUT=$(echo "1000 / $DIFF" | bc)
        BANDWIDTH=$(echo "1000 * 10240 / $DIFF / 1024 / 1024" | bc)

        echo "Time: ${DIFF}s"
        echo "Throughput: ${THROUGHPUT} msg/sec"
        echo "Bandwidth: ${BANDWIDTH} MB/sec"
    else
        echo "⚠ mosquitto_pub not found, skipping"
    fi
}

# Run all tests
main() {
    check_broker

    test_single_client
    test_multiple_clients
    test_pubsub
    test_connection_rate
    test_retained
    test_large_payload

    echo ""
    echo "========================================="
    echo "All tests completed!"
    echo "========================================="
}

# Run main function
if [ "${BASH_SOURCE[0]}" == "${0}" ]; then
    main
fi
