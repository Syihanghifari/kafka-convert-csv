package main

import (
	"encoding/binary"
	"fmt"
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/linkedin/goavro"
	"github.com/riferrei/srclient"
)

func main() {
	// 1. Create Kafka Consumer
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "172.18.242.22:19091",
		"group.id":          "golang-avro-consumer",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		log.Fatalf("Kafka consumer error: %s", err)
	}
	defer consumer.Close()

	// 2. Connect to Schema Registry
	schemaRegistryURL := "http://172.18.242.22:6969" // your schema-registry host:port
	schemaClient := srclient.CreateSchemaRegistryClient(schemaRegistryURL)

	// 3. Subscribe to topic
	topic := "file-order"
	err = consumer.SubscribeTopics([]string{topic}, nil)
	if err != nil {
		log.Fatalf("Subscription error: %s", err)
	}

	fmt.Println("Listening for Avro messages...")

	for {
		msg, err := consumer.ReadMessage(-1)
		if err != nil {
			log.Printf("Consumer error: %v", err)
			continue
		}

		// 4. Extract Schema ID (bytes 1-4)
		if len(msg.Value) < 5 || msg.Value[0] != 0 {
			log.Println("Invalid Avro message format")
			continue
		}

		schemaID := int(binary.BigEndian.Uint32(msg.Value[1:5]))
		schema, err := schemaClient.GetSchema(schemaID)
		if err != nil {
			log.Printf("Failed to get schema from registry: %v", err)
			continue
		}

		codec, err := goavro.NewCodec(schema.Schema())
		if err != nil {
			log.Printf("Failed to create codec: %v", err)
			continue
		}

		// 5. Decode Avro payload (from byte 5 onwards)
		native, _, err := codec.NativeFromBinary(msg.Value[5:])
		if err != nil {
			log.Printf("Avro decode error: %v", err)
			continue
		}

		record, ok := native.(map[string]interface{})
		if !ok {
			log.Println("Decoded data not a valid Avro record")
			continue
		}

		// 6. Print the decoded Avro message
		fmt.Println("Received message:")
		fmt.Printf("Timestamp: %v\n", record["timestamp"])
		fmt.Printf("Username: %v\n", record["username"])
		fmt.Printf("Status ID: %v\n", record["statusId"])
	}
}
