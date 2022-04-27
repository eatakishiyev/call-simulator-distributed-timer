package main

type InitialMessage struct {
	DialogId                 int64 `json:"dialogId"`
	CallStartTime            int64 `json:"callStartTime"`
	AnswerAfterSeconds       int   `json:"answerAfterSeconds"`
	TotalCallDurationSeconds int   `json:"totalCallDurationSeconds"`
	ChunkDurationInSeconds   int   `json:"chunkDurationInSeconds"`
	CallAnsweredTime         int64 `json:"callAnsweredTime"`
}

type NextChunkMessage struct {
	DialogId               int64 `json:"dialogId"`
	ChunkDurationInSeconds int   `json:"chunkDurationInSeconds"`
}

type CallReleaseMessage struct {
	CallStartTime int64 `json:"callStartTime"`
	CallEndTime   int64 `json:"callEndTime"`
	DialogId      int64 `json:"dialogId"`
	TotalUsage    int64 `json:"totalUsage"`
}

type ChunkExitedMessage struct {
	DialogId       int64 `json:"dialogId"`
	Usage          int   `json:"usage"`
	EventTimeStamp int64 `json:"eventTimeStamp"`
}

type AnswerMessage struct {
	DialogId int64 `json:"dialogId"`
}
