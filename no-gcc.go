package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"

	"github.com/linkedin/goavro/v2"
	"github.com/riferrei/srclient"
	"github.com/segmentio/kafka-go"
)

func main() {
	// Connect to Schema Registry
	schemaRegistry := srclient.CreateSchemaRegistryClient("http://172.18.242.22:6969")

	// Kafka reader config
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"172.18.242.22:19091"},
		Topic:   "file-order",
		GroupID: "golang-avro-consumer",
	})
	defer reader.Close()

	fmt.Println("Listening for Avro messages...")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Error reading message: %v", err)
			continue
		}

		if len(msg.Value) < 5 || msg.Value[0] != 0 {
			log.Println("Invalid Avro message format")
			continue
		}

		schemaID := int(binary.BigEndian.Uint32(msg.Value[1:5]))
		schema, err := schemaRegistry.GetSchema(schemaID)
		if err != nil {
			log.Printf("Schema fetch error (ID %d): %v", schemaID, err)
			continue
		}

		codec, err := goavro.NewCodec(schema.Schema())
		if err != nil {
			log.Printf("Codec creation error: %v", err)
			continue
		}

		native, _, err := codec.NativeFromBinary(msg.Value[5:])
		if err != nil {
			log.Printf("Decode error: %v", err)
			continue
		}

		record, ok := native.(map[string]interface{})
		if !ok {
			log.Println("Decoded data is not a valid Avro record")
			continue
		}

		fmt.Println("Received message:")
		fmt.Printf("  Timestamp: %v\n", record["timestamp"])
		fmt.Printf("  Username : %v\n", record["username"])
		fmt.Printf("  StatusId : %v\n", record["statusId"])
		fmt.Println()
	}
}
