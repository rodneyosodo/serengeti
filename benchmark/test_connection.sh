#!/bin/bash
# Test MQTT Connection for all brokers in compose.yaml
# Dynamically extracts ports from compose.yaml

COMPOSE_FILE="/home/rodneyosodo/Downloads/files/serengeti/benchmark/compose.yaml"
BROKER_HOST="localhost"
TEST_TOPIC="bench/test"

# Check dependencies
if ! command -v mosquitto_pub &>/dev/null || ! command -v mosquitto_sub &>/dev/null; then
    echo "ERROR: Install mosquitto-clients first:"
    echo "sudo apt install mosquitto-clients"
    exit 1
fi

if ! command -v nc &>/dev/null; then
    echo "ERROR: Install netcat first:"
    echo "sudo apt install netcat"
    exit 1
fi

# Clean up any old background processes
cleanup() {
    pkill -f "mosquitto_sub.*$TEST_TOPIC" 2>/dev/null || true
    pkill -f "mosquitto_pub.*$TEST_TOPIC" 2>/dev/null || true
}
trap cleanup EXIT

# Ensure script can continue even if one broker test fails
set +e

# Extract MQTT ports from compose.yaml
extract_mqtt_ports() {
    if [ ! -f "$COMPOSE_FILE" ]; then
        echo "ERROR: Compose file not found: $COMPOSE_FILE"
        exit 1
    fi

    # Extract only MQTT ports (container port 1883 or mosquitto's 5104)
    # Use awk to properly parse YAML port mappings and filter for MQTT ports
    awk '
	/ports:/ { in_ports = 1; next }
	/^\s+[a-z]/ { in_ports = 0; next }
	in_ports && /51[0-9]{2}:(1883|5104)/ {
		match($0, /51[0-9]{2}/)
		print substr($0, RSTART, RLENGTH)
	}
	' "$COMPOSE_FILE" | sort -n | uniq
}

# Function to check if broker is running
check_broker() {
    local port=$1
    local name=$2
    if ! nc -z $BROKER_HOST $port 2>/dev/null; then
        echo "✗ $name (port $port): Not running"
        return 1
    fi
    echo "✓ $name (port $port): Running"
    return 0
}

# Function to test basic connection
test_connection() {
    local port=$1
    local name=$2

    echo ""
    echo "Testing $name on port $port..."

    # Test 1: Check if port is open
    if ! check_broker $port "$name"; then
        return 1
    fi

    # Test 2: Publish a test message
    if echo "test" | mosquitto_pub -I benchmark -h $BROKER_HOST -p $port -t "$TEST_TOPIC" -q 0 -s >/dev/null 2>&1; then
        echo "✓ $name: Publish successful"
    else
        echo "✗ $name: Publish failed"
        return 1
    fi

    # Test 3: Subscribe and receive message
    timeout 3 mosquitto_sub -I benchmark -h $BROKER_HOST -p $port -t "$TEST_TOPIC" -C 1 -q 0 >/dev/null 2>&1 &
    SUB_PID=$!
    sleep 1

    if echo "test-$(date +%s)" | mosquitto_pub -I benchmark -h $BROKER_HOST -p $port -t "$TEST_TOPIC" -q 0 -s >/dev/null 2>&1; then
        wait $SUB_PID 2>/dev/null
        WAIT_RESULT=$?
        if [ $WAIT_RESULT -eq 0 ]; then
            echo "✓ $name: Subscribe/Pub/Sub successful"
        else
            echo "✗ $name: Subscribe/Pub/Sub failed"
            return 1
        fi
    else
        echo "✗ $name: Publish for subscription failed"
        return 1
    fi

    echo "✓ $name: All tests passed"
}

# Main execution
echo "======================================"
echo "MQTT Connection Test Suite"
echo "======================================"

# Get list of MQTT ports from compose file
MQTT_PORTS=$(extract_mqtt_ports)

if [ -z "$MQTT_PORTS" ]; then
    echo "ERROR: No MQTT ports found in compose file"
    exit 1
fi

# Count total ports
TOTAL_PORTS=$(echo "$MQTT_PORTS" | wc -l)
echo "Found $TOTAL_PORTS MQTT broker(s) to test"
echo "Ports: $MQTT_PORTS"
echo ""

# Map ports to service names
declare -A BROKER_NAMES
BROKER_NAMES[5100]="Serengeti"
BROKER_NAMES[5101]="NanoMQ"
BROKER_NAMES[5104]="Mosquitto"
BROKER_NAMES[5107]="Rumqttd"
BROKER_NAMES[5113]="VerneMQ"
BROKER_NAMES[5118]="HiveMQ"

# Test each broker
PASSED=0
FAILED=0
for port in $MQTT_PORTS; do
    name="${BROKER_NAMES[$port]:-Unknown}"
    if test_connection $port "$name"; then
        PASSED=$((PASSED + 1))
    else
        FAILED=$((FAILED + 1))
    fi
done

echo ""
echo "======================================"
echo "Test Summary"
echo "======================================"
echo "Total brokers: $TOTAL_PORTS"
echo "Passed: $PASSED"
echo "Failed: $FAILED"

if [ $FAILED -eq 0 ]; then
    echo "✓ All tests passed!"
    exit 0
else
    echo "✗ Some tests failed"
    exit 1
fi
