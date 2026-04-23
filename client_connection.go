package main

import (
	"encoding/json"
	"fmt"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"go.etcd.io/etcd/pkg/netutil"
	"os"
	"sync"
	"time"
)

var tasks = make(map[int64]*CallObject)
var disconnectProducer *kafka.Producer
var acrProducer *kafka.Producer
var answerProducer *kafka.Producer

var (
	bootstrapServer = "10.220.12.21:9092"
	acrTopic        = "chunk_exited_topic"
	disconnectTopic = "call_release_topic"
	answerTopic     = "call_answer_topic"
)

var mutex sync.Mutex
var (
	messageTypeHeader      = "MESSAGE_TYPE"
)

func Connect() {
	var host, _ = netutil.GetDefaultHost()
	var kafkaConfig = kafka.ConfigMap{
		"bootstrap.servers":   bootstrapServer,
		"client.id":           host,
		"acks":                "all",
		"go.delivery.reports": false,
	}
	var err error
	disconnectProducer, err = kafka.NewProducer(&kafkaConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create disconnect producer: %v\n", err)
		os.Exit(1)
	}
	acrProducer, err = kafka.NewProducer(&kafkaConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create acr producer: %v\n", err)
		os.Exit(1)
	}
	answerProducer, err = kafka.NewProducer(&kafkaConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create answer producer: %v\n", err)
		os.Exit(1)
	}
	go read()
}

func Close() {
	if disconnectProducer != nil {
		disconnectProducer.Flush(1000)
		disconnectProducer.Close()
	}
	if acrProducer != nil {
		acrProducer.Flush(1000)
		acrProducer.Close()
	}
	if answerProducer != nil {
		answerProducer.Flush(1000)
		answerProducer.Close()
	}
}

func writeDisconnect(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		fmt.Printf("error marshaling disconnect: %v\n", err)
		return
	}

	err = disconnectProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &disconnectTopic, Partition: kafka.PartitionAny},
		Value:          data}, nil)
	if err != nil {
		fmt.Print("error occurred producing disconnect: ", err)
	}
}

func writeAcr(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		fmt.Printf("error marshaling acr: %v\n", err)
		return
	}

	err = acrProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &acrTopic, Partition: kafka.PartitionAny},
		Value:          data}, nil)
	if err != nil {
		fmt.Print("error occurred producing acr: ", err)
	}
}

func writeAnswer(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		fmt.Printf("error marshaling answer: %v\n", err)
		return
	}

	err = answerProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &answerTopic, Partition: kafka.PartitionAny},
		Value:          data}, nil)
	if err != nil {
		fmt.Print("error occurred producing answer: ", err)
	}
}

func read() {
	consumerConfig := kafka.ConfigMap{
		"bootstrap.servers"	: bootstrapServer,
		"group.id"	   	: "scheduler_consumer",
		"auto.offset.reset": "earliest",
	}
	consumer, err := kafka.NewConsumer(&consumerConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create consumer: %v\n", err)
		os.Exit(1)
	}
	defer consumer.Close()

	err = consumer.Subscribe("scheduler_topic", nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to subscribe to topic: %v\n", err)
		os.Exit(1)
	}

	for {
		ev := consumer.Poll(100)
		switch e := ev.(type) {
		case *kafka.Message:
			processMessage(e)
		case kafka.Error:
			fmt.Fprintf(os.Stderr, "%% Error: %v\n", e)
			if e.IsFatal() {
				return
			}
		default:
		}
	}
}

func findMessageHeader(key string, message *kafka.Message) ([]byte, bool) {
	headers := message.Headers
	for idx := 0; idx < len(headers); idx++ {
		if headers[idx].Key == key {
			return headers[idx].Value, true
		}
	}
	return nil, false
}

func processMessage(message *kafka.Message) {
	var value, result = findMessageHeader(messageTypeHeader, message)
	if result {
		var messageType = value[0]
		fmt.Printf("scheduler_topic consumed message type %d\n", messageType)
		switch messageType {
		case 0:
			processInitialMessage(message)
		case 1:
			processNextChunkMessage(message)
		case 2:
			processCallReleaseMessage(message)
		default:
			fmt.Printf("Unknown message type %d\n", messageType)
		}
	}
}

func processInitialMessage(message *kafka.Message) {
	initialMessage := InitialMessage{CallStartTime : time.Now().UnixMilli()}
	err := json.Unmarshal(message.Value, &initialMessage)
	if err != nil {
		fmt.Printf("Error occurred during handle initial message: %v\n", err)
		return
	}

	mutex.Lock()
	defer mutex.Unlock()

	// If task already exists, release it first
	if oldCall, ok := tasks[initialMessage.DialogId]; ok {
		releaseCallLocked(oldCall)
	}

	callObject := NewCallObject(initialMessage.DialogId)
	tasks[initialMessage.DialogId] = callObject

	scheduleAnswerTimerLocked(&initialMessage, callObject)
}

func processNextChunkMessage(message *kafka.Message) {
	nextChunkMessage := NextChunkMessage{}
	err := json.Unmarshal(message.Value, &nextChunkMessage)
	if err != nil {
		fmt.Printf("Error occurred during handle next chunk message: %v\n", err)
		return
	}

	scheduleAcrTimerById(nextChunkMessage.ChunkDurationInSeconds, nextChunkMessage.DialogId)
}

func processCallReleaseMessage(message *kafka.Message) {
	releaseCallMessage := CallReleaseMessage{}
	err := json.Unmarshal(message.Value, &releaseCallMessage)
	if err != nil {
		fmt.Printf("Error occurred during handle release call: %v\n", err)
		return
	}

	releaseCallByDialogId(releaseCallMessage.DialogId)
}
