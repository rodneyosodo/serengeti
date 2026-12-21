// Package serengeti embeds the Serengeti MQTT broker in a Go process.
//
// Build the native library first:
//
//	cargo build --release -p serengeti-ffi
//
// Build or test with cgo pointing at it, for example:
//
//	cd sdks/go
//	CGO_LDFLAGS="-L$PWD/../../target/release -Wl,-rpath,$PWD/../../target/release" go test ./...
//
// or install libserengeti in a standard linker/library path.
package serengeti

/*
#cgo CFLAGS: -I${SRCDIR}
#cgo LDFLAGS: -lserengeti
#include <stdlib.h>
#include "serengeti.h"
*/
import "C"

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"unsafe"
)

// Config holds embedded broker options. Zero values use the broker defaults.
type Config struct {
	// Host is the interface to listen on (default "127.0.0.1"; "0.0.0.0"
	// exposes the broker on the network).
	Host string
	// Port is the TCP port; 0 asks the OS for a free port.
	Port uint16
	// AuthFile is an optional path to a Serengeti auth/ACL JSON file.
	AuthFile string
	// StoragePath is an optional Redb path for persistent retained messages.
	// An empty string keeps retained messages in memory.
	StoragePath string
	// BufferSize is the socket send/receive buffer size in bytes.
	BufferSize uint64
	// SocketBacklog is the TCP listen backlog.
	SocketBacklog int64
	// MaxReadBufferSize is the maximum buffered incoming packet size.
	MaxReadBufferSize uint64
	// MaxRetainedBufferSize is the maximum cumulative retained-delivery
	// buffer size for a client.
	MaxRetainedBufferSize uint64
	// MaxPacketErrors is the number of malformed packets tolerated before
	// disconnecting a client.
	MaxPacketErrors uint64
	// MessageSendTimeout is the QoS 1/2 send timeout in seconds.
	MessageSendTimeout uint64
	// WorkerThreads is the number of Tokio runtime worker threads; 0 picks
	// half the available CPUs (minimum 1).
	WorkerThreads uint64
}

type wireConfig struct {
	Host                  string `json:"host,omitempty"`
	Port                  uint16 `json:"port,omitempty"`
	AuthFile              string `json:"auth_file,omitempty"`
	StoragePath           string `json:"storage_path,omitempty"`
	BufferSize            uint64 `json:"buffer_size,omitempty"`
	SocketBacklog         int64  `json:"socket_backlog,omitempty"`
	MaxReadBufferSize     uint64 `json:"max_read_buffer_size,omitempty"`
	MaxRetainedBufferSize uint64 `json:"max_retained_buffer_size,omitempty"`
	MaxPacketErrors       uint64 `json:"max_packet_errors,omitempty"`
	MessageSendTimeout    uint64 `json:"message_send_timeout,omitempty"`
	WorkerThreads         uint64 `json:"worker_threads,omitempty"`
}

// Broker is a running in-process MQTT broker.
type Broker struct {
	mu      sync.Mutex
	handle  *C.SerengetiBroker
	host    string
	port    int
	running bool
}

// Start starts a broker from Config. Port 0 asks the OS for a free port;
// read it with Port().
func Start(cfg Config) (*Broker, error) {
	raw, err := json.Marshal(wireConfig{
		Host:                  cfg.Host,
		Port:                  cfg.Port,
		AuthFile:              cfg.AuthFile,
		StoragePath:           cfg.StoragePath,
		BufferSize:            cfg.BufferSize,
		SocketBacklog:         cfg.SocketBacklog,
		MaxReadBufferSize:     cfg.MaxReadBufferSize,
		MaxRetainedBufferSize: cfg.MaxRetainedBufferSize,
		MaxPacketErrors:       cfg.MaxPacketErrors,
		MessageSendTimeout:    cfg.MessageSendTimeout,
		WorkerThreads:         cfg.WorkerThreads,
	})
	if err != nil {
		return nil, fmt.Errorf("encode config: %w", err)
	}
	return StartWithJSON(string(raw))
}

// StartDefault starts a broker on 127.0.0.1 with an OS-assigned port.
func StartDefault() (*Broker, error) {
	return Start(Config{})
}

// StartWithJSON starts a broker from the raw JSON config accepted by the C ABI.
func StartWithJSON(configJSON string) (*Broker, error) {
	cJSON := C.CString(configJSON)
	defer C.free(unsafe.Pointer(cJSON))

	var cError *C.char
	handle := C.serengeti_broker_start(cJSON, &cError)
	if handle == nil {
		message := "failed to start embedded broker"
		if cError != nil {
			message = C.GoString(cError)
			C.serengeti_string_free(cError)
		}
		return nil, errors.New(message)
	}

	host := C.GoString(C.serengeti_broker_host(handle))
	port := int(C.serengeti_broker_port(handle))
	return &Broker{
		handle:  handle,
		host:    host,
		port:    port,
		running: true,
	}, nil
}

// Host returns the configured bind host.
func (b *Broker) Host() string {
	return b.host
}

// Port returns the actual bound TCP port.
func (b *Broker) Port() int {
	return b.port
}

// Address returns host:port formatted for an MQTT client.
func (b *Broker) Address() string {
	if len(b.host) > 0 && b.host[0] != '[' {
		for _, r := range b.host {
			if r == ':' {
				return fmt.Sprintf("[%s]:%d", b.host, b.port)
			}
		}
	}
	return fmt.Sprintf("%s:%d", b.host, b.port)
}

// Running reports whether the broker has been started and not stopped.
func (b *Broker) Running() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.running
}

func (b *Broker) stopLocked() error {
	if b.handle == nil || !b.running {
		return nil
	}
	rc := C.serengeti_broker_stop(b.handle)
	b.running = false
	if rc != 0 {
		message := "failed to stop embedded broker"
		if cMessage := C.serengeti_broker_last_error(b.handle); cMessage != nil {
			message = C.GoString(cMessage)
		}
		return errors.New(message)
	}
	return nil
}

// Stop gracefully stops the broker. It is safe to call multiple times.
func (b *Broker) Stop() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stopLocked()
}

// Close stops the broker and releases its native handle. It is idempotent.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.handle == nil {
		return nil
	}
	err := b.stopLocked()
	handle := b.handle
	b.handle = nil
	b.running = false
	C.serengeti_broker_free(handle)
	return err
}

// LibraryVersion returns the version string reported by the native library.
func LibraryVersion() string {
	return C.GoString(C.serengeti_version())
}
