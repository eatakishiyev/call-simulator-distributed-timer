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
var counter = 0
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
	initialMessageType     = 0
	nextChunkMessageType   = 1
	callReleaseMessageType = 2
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
		panic(err)
	}
	acrProducer, err = kafka.NewProducer(&kafkaConfig)
	if err != nil {
		panic(err)
	}
	answerProducer, err = kafka.NewProducer(&kafkaConfig)
	if err != nil {
		panic(err)
	}
	go func() { read() }()

}

func writeDisconnect(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}

	err = disconnectProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &disconnectTopic, Partition: kafka.PartitionAny},
		Value:          data}, nil)
	if err != nil {
		fmt.Print("error occurred ", err)
	}
}

func writeAcr(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}

	err = acrProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &acrTopic, Partition: kafka.PartitionAny},
		Value:          data}, nil)
	acrProducer.Events()
	if err != nil {
		fmt.Print("error occurred ", err)
	}
}

func writeAnswer(v interface{}) {
	data, err := json.Marshal(v)
	if err != nil {
		fmt.Print("error occurred ", err)
	}

	err = answerProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &answerTopic, Partition: kafka.PartitionAny},
		Value:          data}, nil)
	answerProducer.Events()
	if err != nil {
		fmt.Print("error occurred ", err)
	}

}

func read() {
	consumerConfig := kafka.ConfigMap{
		"bootstrap.servers"	: bootstrapServer,
		"group.id"	   	: "scheduler_consumer",
	}
	consumer, err := kafka.NewConsumer(&consumerConfig)
	if err != nil {
		panic(err)
	}

	err = consumer.Subscribe("scheduler_topic", nil)
	if err != nil {
		panic(err)
	}
	var run = true

	for run == true {
		ev := consumer.Poll(5)
		//fmt.Printf("message consumed %s\n",ev)
		switch e := ev.(type) {
		case *kafka.Message:
			processMessage(e)
		case kafka.Error:
			fmt.Fprintf(os.Stderr, "%% Error: %v\n", e)
			run = false
		default:
			//fmt.Printf("error %s\n", run)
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
		fmt.Printf("scheduler_topic consumed %s\n", messageType)
		switch messageType {
		case 0:
			processInitialMessage(message)
		case 1:
			processNextChunkMessage(message)
		case 2:
			processCallReleaseMessage(message)
		default:
			fmt.Printf("Unknown message type %d", messageType)
		}
	}
}

func processInitialMessage(message *kafka.Message) {
	initialMessage := InitialMessage{CallStartTime : time.Now().UnixMilli()}
	err := json.Unmarshal(message.Value, &initialMessage)
	if err != nil {
		fmt.Printf("Error occurred during handle initial message")
		return
	}
	callObject := NewCallObject(initialMessage.DialogId)

	scheduleAnswerTimer(&initialMessage, callObject)
//	scheduleDisconnectTimer(&initialMessage, callObject)

	mutex.Lock()
	defer mutex.Unlock()
	tasks[initialMessage.DialogId] = callObject
}

func processNextChunkMessage(message *kafka.Message) {
	nextChunkMessage := NextChunkMessage{}
	json.Unmarshal(message.Value, &nextChunkMessage)

	//mutex.Lock()
	//defer mutex.Unlock()
	scheduleAcrTimerById(nextChunkMessage.ChunkDurationInSeconds, nextChunkMessage.DialogId)
}

func processCallReleaseMessage(message *kafka.Message) {
	releaseCallMessage := CallReleaseMessage{}
	err := json.Unmarshal(message.Value, &releaseCallMessage)
	if err != nil {
		fmt.Printf("Error occurred during handle release call")
	}
//	fmt.Printf("Release call message received for dialog = %s", releaseCallMessage.DialogId )
//	releaseCallByDialogId(releaseCallMessage.DialogId)
}
