#!/bin/bash
# Benchmark all MQTT brokers in compose.yaml
# Runs load tests on each broker and displays results in a table

COMPOSE_FILE="/home/rodneyosodo/Downloads/files/serengeti/benchmark/compose.yaml"
LOAD_TEST_SCRIPT="/home/rodneyosodo/Downloads/files/serengeti/benchmark/load_test.sh"
OUTPUT_DIR="/tmp/mqtt_benchmark_results"

# Clean up function
cleanup() {
    pkill -f "mosquitto_sub.*bench" 2>/dev/null || true
    pkill -f "mosquitto_pub.*bench" 2>/dev/null || true
}
trap cleanup EXIT

# Extract MQTT ports from compose.yaml
extract_mqtt_ports() {
    if [ ! -f "$COMPOSE_FILE" ]; then
        echo "ERROR: Compose file not found: $COMPOSE_FILE"
        exit 1
    fi

    awk '
	/ports:/ { in_ports = 1; next }
	/^\s+[a-z]/ { in_ports = 0; next }
	in_ports && /51[0-9]{2}:(1883|5104)/ {
		match($0, /51[0-9]{2}/)
		print substr($0, RSTART, RLENGTH)
	}
	' "$COMPOSE_FILE" | sort -n | uniq
}

# Map ports to service names
get_broker_name() {
    local port=$1
    case $port in
    5100) echo "Serengeti" ;;
    5101) echo "NanoMQ" ;;
    5104) echo "Mosquitto" ;;
    5107) echo "Rumqttd" ;;
    5113) echo "VerneMQ" ;;
    5118) echo "HiveMQ" ;;
    *) echo "Unknown" ;;
    esac
}

# Run load test and capture results
run_benchmark() {
    local port=$1
    local name=$2
    local output_file="$OUTPUT_DIR/broker_${port}.txt"

    echo "Benchmarking $name (port $port)..."
    echo "=========================================" >"$output_file"
    echo "Broker: $name" >>"$output_file"
    echo "Port: $port" >>"$output_file"
    echo "=========================================" >>"$output_file"

    # Run the load test and capture output
    if bash "$LOAD_TEST_SCRIPT" "$port" >>"$output_file" 2>&1; then
        echo "✓ $name completed successfully"
        return 0
    else
        echo "✗ $name failed"
        return 1
    fi
}

# Parse results from output file
parse_results() {
    local output_file=$1
    local port=$2

    # Extract metrics using awk ranges (escape / in patterns)
    local single_client_throughput=$(awk '/Test 1: Single Client Throughput/,/Test 2:/' "$output_file" | grep "Throughput:" | head -1 | awk '{print $2}' | tr -d ' msg/sec')
    local multi_client_throughput=$(awk '/Test 2: Multiple Clients/,/Test 3:/' "$output_file" | grep "Throughput:" | head -1 | awk '{print $2}' | tr -d ' msg/sec')
    local pubsub_throughput=$(awk '/Test 3: Pub\/Sub Pattern/,/Test 4:/' "$output_file" | grep "Delivery Throughput:" | head -1 | awk '{print $3}' | tr -d ' msg/sec')
    local connection_rate=$(awk '/Test 4: Connection Rate/,/Test 5:/' "$output_file" | grep "Connection Rate:" | head -1 | awk '{print $3}' | tr -d ' conn/sec')
    local retained_time=$(awk '/Test 5: Retained Messages/,/Test 6:/' "$output_file" | grep "Time to receive" | head -1 | awk '{print $NF}' | tr -d 's')
    local large_payload_throughput=$(awk '/Test 6: Large Payload/,/All tests/' "$output_file" | grep "Throughput:" | head -1 | awk '{print $2}' | tr -d ' msg/sec')
    local large_payload_bandwidth=$(awk '/Test 6: Large Payload/,/All tests/' "$output_file" | grep "Bandwidth:" | head -1 | awk '{print $2}' | tr -d ' MB/sec')

    # Handle missing values (set to "N/A" if not found)
    single_client_throughput=${single_client_throughput:-"N/A"}
    multi_client_throughput=${multi_client_throughput:-"N/A"}
    pubsub_throughput=${pubsub_throughput:-"N/A"}
    connection_rate=${connection_rate:-"N/A"}
    retained_time=${retained_time:-"N/A"}
    large_payload_throughput=${large_payload_throughput:-"N/A"}
    large_payload_bandwidth=${large_payload_bandwidth:-"N/A"}

    echo "$single_client_throughput|$multi_client_throughput|$pubsub_throughput|$connection_rate|$retained_time|$large_payload_throughput|$large_payload_bandwidth"
}

# Print results table
print_table() {
    local headers=("Broker" "Port" "Single Client" "Multi Client" "Pub/Sub" "Conn Rate" "Retained" "Large Msg" "Bandwidth")
    local separator="+----------+------+--------------+--------------+----------+-----------+----------+----------+----------+"

    echo ""
    echo "========================================="
    echo "MQTT Broker Benchmark Results"
    echo "========================================="
    echo ""
    echo "$separator"
    printf "| %-8s | %-4s | %-12s | %-12s | %-8s | %-9s | %-8s | %-8s | %-8s |\n" "${headers[@]}"
    echo "$separator"

    for port in $MQTT_PORTS; do
        local name=$(get_broker_name $port)
        local output_file="$OUTPUT_DIR/broker_${port}.txt"
        local results

        if [ -f "$output_file" ]; then
            results=$(parse_results "$output_file" "$port")
        else
            results="N/A|N/A|N/A|N/A|N/A|N/A|N/A"
        fi

        IFS='|' read -ra METRICS <<<"$results"
        printf "| %-8s | %-4s | %-12s | %-12s | %-8s | %-9s | %-8s | %-8s | %-8s |\n" \
            "$name" "$port" "${METRICS[0]}" "${METRICS[1]}" "${METRICS[2]}" "${METRICS[3]}" "${METRICS[4]}" "${METRICS[5]}" "${METRICS[6]}"
        echo "$separator"
    done
    echo ""
}

# Print CSV format
print_csv() {
    echo "Broker,Port,Single Client Throughput,Multi Client Throughput,Pub/Sub Throughput,Connection Rate,Retained Time,Large Payload Throughput,Bandwidth"

    for port in $MQTT_PORTS; do
        local name=$(get_broker_name $port)
        local output_file="$OUTPUT_DIR/broker_${port}.txt"
        local results

        if [ -f "$output_file" ]; then
            results=$(parse_results "$output_file" "$port")
        else
            results="N/A,N/A,N/A,N/A,N/A,N/A,N/A"
        fi

        IFS='|' read -ra METRICS <<<"$results"
        echo "$name,$port,${METRICS[0]},${METRICS[1]},${METRICS[2]},${METRICS[3]},${METRICS[4]},${METRICS[5]},${METRICS[6]}"
    done
}

# Main execution
echo "========================================="
echo "MQTT Broker Benchmark Suite"
echo "========================================="
echo ""

# Check dependencies
if ! command -v mosquitto_pub &>/dev/null || ! command -v mosquitto_sub &>/dev/null; then
    echo "ERROR: Install mosquitto-clients first:"
    echo "sudo apt install mosquitto-clients"
    exit 1
fi

if [ ! -f "$LOAD_TEST_SCRIPT" ]; then
    echo "ERROR: Load test script not found: $LOAD_TEST_SCRIPT"
    exit 1
fi

# Create output directory
mkdir -p "$OUTPUT_DIR"

# Get list of MQTT ports from compose file
MQTT_PORTS=$(extract_mqtt_ports)

if [ -z "$MQTT_PORTS" ]; then
    echo "ERROR: No MQTT ports found in compose file"
    exit 1
fi

# Count total ports
TOTAL_PORTS=$(echo "$MQTT_PORTS" | wc -l)
echo "Found $TOTAL_PORTS MQTT broker(s) to benchmark"
echo ""

# Benchmark each broker
PASSED=0
FAILED=0
for port in $MQTT_PORTS; do
    name=$(get_broker_name $port)
    if run_benchmark $port "$name"; then
        PASSED=$((PASSED + 1))
    else
        FAILED=$((FAILED + 1))
    fi
done

# Print results
print_table

# Save CSV
CSV_FILE="$OUTPUT_DIR/benchmark_results.csv"
print_csv >"$CSV_FILE"
echo "CSV results saved to: $CSV_FILE"
echo ""

# Summary
echo "========================================="
echo "Benchmark Summary"
echo "========================================="
echo "Total brokers: $TOTAL_PORTS"
echo "Passed: $PASSED"
echo "Failed: $FAILED"
echo ""

if [ $FAILED -eq 0 ]; then
    echo "✓ All benchmarks completed!"
    exit 0
else
    echo "✗ Some benchmarks failed"
    exit 1
fi
