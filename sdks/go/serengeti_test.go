package serengeti

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// Minimal MQTT 3.1.1 client for tests (no external dependencies).
type mqttConn struct {
	conn net.Conn
	mu   sync.Mutex
	next uint16
}

func dialMQTT(host string, port int, clientID string) (*mqttConn, error) {
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("%s:%d", host, port), 2*time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	c := &mqttConn{conn: conn, next: 1}
	body := append([]byte{0, 4, 'M', 'Q', 'T', 'T', 4, 0x02, 0, 60}, mqttString(clientID)...)
	if err := c.send(0x10, body); err != nil {
		conn.Close()
		return nil, err
	}
	_, _, err = c.readPacket()
	if err != nil {
		conn.Close()
		return nil, err
	}
	return c, nil
}

func mqttString(s string) []byte {
	out := make([]byte, 2+len(s))
	binary.BigEndian.PutUint16(out, uint16(len(s)))
	copy(out[2:], s)
	return out
}

func (c *mqttConn) allocID() uint16 {
	id := c.next
	if c.next == 65535 {
		c.next = 1
	} else {
		c.next++
	}
	return id
}

func (c *mqttConn) send(flags byte, body []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	packet := []byte{flags}
	length := len(body)
	for {
		encoded := byte(length % 128)
		length /= 128
		if length > 0 {
			encoded |= 0x80
		}
		packet = append(packet, encoded)
		if length == 0 {
			break
		}
	}
	packet = append(packet, body...)
	_, err := c.conn.Write(packet)
	return err
}

func (c *mqttConn) readPacket() (byte, []byte, error) {
	head := make([]byte, 1)
	if _, err := io.ReadFull(c.conn, head); err != nil {
		return 0, nil, err
	}
	multiplier := 1
	length := 0
	for {
		b := make([]byte, 1)
		if _, err := io.ReadFull(c.conn, b); err != nil {
			return 0, nil, err
		}
		length += int(b[0]&0x7f) * multiplier
		if b[0]&0x80 == 0 {
			break
		}
		multiplier *= 128
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(c.conn, body); err != nil {
		return 0, nil, err
	}
	return head[0], body, nil
}

func (c *mqttConn) subscribe(topic string, qos byte) error {
	id := c.allocID()
	body := make([]byte, 2)
	binary.BigEndian.PutUint16(body, id)
	body = append(body, mqttString(topic)...)
	body = append(body, qos)
	if err := c.send(0x82, body); err != nil {
		return err
	}
	flags, ack, err := c.readPacket()
	if err != nil {
		return err
	}
	if flags>>4 != 9 || len(ack) < 3 || binary.BigEndian.Uint16(ack) != id {
		return fmt.Errorf("unexpected SUBACK: %x", ack)
	}
	return nil
}

func (c *mqttConn) publish(topic string, payload []byte, qos byte, retain bool) error {
	id := c.allocID()
	body := mqttString(topic)
	if qos > 0 {
		idBytes := make([]byte, 2)
		binary.BigEndian.PutUint16(idBytes, id)
		body = append(body, idBytes...)
	}
	body = append(body, payload...)
	flags := byte(0x30) | (qos << 1)
	if retain {
		flags |= 1
	}
	if err := c.send(flags, body); err != nil {
		return err
	}
	if qos > 0 {
		ackFlags, ack, err := c.readPacket()
		if err != nil {
			return err
		}
		if ackFlags>>4 != 4 || len(ack) < 2 || binary.BigEndian.Uint16(ack) != id {
			return fmt.Errorf("unexpected PUBACK: %x", ack)
		}
	}
	return nil
}

func (c *mqttConn) nextPublish() (string, []byte, byte, error) {
	for {
		flags, body, err := c.readPacket()
		if err != nil {
			return "", nil, 0, err
		}
		if flags>>4 != 3 {
			continue
		}
		qos := (flags >> 1) & 3
		if len(body) < 2 {
			return "", nil, 0, fmt.Errorf("short PUBLISH")
		}
		topicLen := int(binary.BigEndian.Uint16(body))
		if len(body) < 2+topicLen {
			return "", nil, 0, fmt.Errorf("short PUBLISH topic")
		}
		topic := string(body[2 : 2+topicLen])
		offset := 2 + topicLen
		if qos > 0 {
			if len(body) < offset+2 {
				return "", nil, 0, fmt.Errorf("short PUBLISH packet id")
			}
			id := binary.BigEndian.Uint16(body[offset:])
			offset += 2
			if qos == 1 {
				ack := make([]byte, 2)
				binary.BigEndian.PutUint16(ack, id)
				if err := c.send(0x40, ack); err != nil {
					return "", nil, 0, err
				}
			}
		}
		return topic, body[offset:], qos, nil
	}
}

func (c *mqttConn) close() {
	_ = c.conn.Close()
}

func TestLibraryVersion(t *testing.T) {
	version := LibraryVersion()
	if !strings.HasPrefix(version, "0.") {
		t.Fatalf("unexpected version %q", version)
	}
}

func TestPubSubRoundTrip(t *testing.T) {
	broker, err := StartDefault()
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	if broker.Port() <= 0 || broker.Host() != "127.0.0.1" {
		t.Fatalf("unexpected endpoint %s", broker.Address())
	}
	if broker.Address() != fmt.Sprintf("127.0.0.1:%d", broker.Port()) {
		t.Fatalf("bad address %q", broker.Address())
	}

	sub, err := dialMQTT(broker.Host(), broker.Port(), "go-sdk-sub")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.close()
	if err := sub.subscribe("sdk/go", 1); err != nil {
		t.Fatal(err)
	}
	pub, err := dialMQTT(broker.Host(), broker.Port(), "go-sdk-pub")
	if err != nil {
		t.Fatal(err)
	}
	defer pub.close()
	if err := pub.publish("sdk/go", []byte("hello from Go"), 1, false); err != nil {
		t.Fatal(err)
	}
	topic, payload, qos, err := sub.nextPublish()
	if err != nil {
		t.Fatal(err)
	}
	if topic != "sdk/go" || string(payload) != "hello from Go" || qos != 1 {
		t.Fatalf("unexpected delivery: %q %q %d", topic, payload, qos)
	}
	if err := broker.Stop(); err != nil {
		t.Fatal(err)
	}
	if broker.Running() {
		t.Fatal("broker still running after Stop")
	}
}

func TestRetainedMessages(t *testing.T) {
	broker, err := StartDefault()
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	pub, err := dialMQTT(broker.Host(), broker.Port(), "go-retain-pub")
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.publish("retained/go", []byte("last value"), 1, true); err != nil {
		t.Fatal(err)
	}
	pub.close()

	sub, err := dialMQTT(broker.Host(), broker.Port(), "go-retain-sub")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.close()
	if err := sub.subscribe("retained/go", 0); err != nil {
		t.Fatal(err)
	}
	topic, payload, _, err := sub.nextPublish()
	if err != nil {
		t.Fatal(err)
	}
	if topic != "retained/go" || !bytes.Equal(payload, []byte("last value")) {
		t.Fatalf("unexpected retained delivery: %q %q", topic, payload)
	}
}

func TestMultipleBrokersAndClose(t *testing.T) {
	first, err := Start(Config{Port: 0, WorkerThreads: 1})
	if err != nil {
		t.Fatal(err)
	}
	second, err := Start(Config{Port: 0, WorkerThreads: 1})
	if err != nil {
		t.Fatal(err)
	}
	if first.Port() == second.Port() {
		t.Fatalf("ephemeral ports collided: %d", first.Port())
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err) // idempotent
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidConfig(t *testing.T) {
	_, err := StartWithJSON(`{"unknown_field":1}`)
	if err == nil || !strings.Contains(err.Error(), "invalid config JSON") {
		t.Fatalf("expected invalid config error, got %v", err)
	}
	_, err = StartWithJSON(`{"port":70000}`)
	if err == nil || !strings.Contains(err.Error(), "invalid config JSON") {
		t.Fatalf("expected port range error, got %v", err)
	}
	_, err = Start(Config{AuthFile: "/definitely/missing/auth.json"})
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "auth") {
		t.Fatalf("expected auth file error, got %v", err)
	}
}
