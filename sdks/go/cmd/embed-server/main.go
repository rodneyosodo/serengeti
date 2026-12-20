// Run an embedded Serengeti broker (Go SDK) for benchmark/compare.sh.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	serengeti "github.com/rodneyosodo/serengeti/sdks/go"
)

func main() {
	host := flag.String("host", "127.0.0.1", "bind address")
	port := flag.Uint("port", 1883, "bind port")
	flag.Parse()
	if *port == 0 || *port > 65535 {
		fmt.Fprintf(os.Stderr, "invalid port: %d\n", *port)
		os.Exit(1)
	}
	broker, err := serengeti.Start(serengeti.Config{Host: *host, Port: uint16(*port)})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("listening %s\n", broker.Address())

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	if err := broker.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
