package main

import (
	"fmt"

	serengeti "github.com/rodneyosodo/serengeti/sdks/go"
)

func main() {
	broker, err := serengeti.StartDefault()
	if err != nil {
		panic(err)
	}
	defer broker.Close()
	fmt.Printf("embedded Serengeti %s listening on %s\n", serengeti.LibraryVersion(), broker.Address())
	fmt.Println("connect any MQTT client to broker.Host():broker.Port()")
}
