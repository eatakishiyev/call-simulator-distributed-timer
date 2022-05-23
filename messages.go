package main

type InitialMessage struct {
	DialogId                 int64 `json:"dialogId"`
	AnswerAfterSeconds       int   `json:"answerAfterSeconds"`
	TotalCallDurationSeconds int   `json:"totalCallDurationSeconds"`
	ChunkDurationInSeconds   int   `json:"chunkDurationInSeconds"`
	CallStartTime            int64 `json:"callStartTime"`
	CallAnsweredTime         int64 `json:"callAnsweredTime"`
}

type NextChunkMessage struct {
	DialogId               int64 `json:"dialogId"`
	ChunkDurationInSeconds int   `json:"chunkDurationInSeconds"`
}

type CallReleaseMessage struct {
	DialogId   int64 `json:"dialogId"`
	TotalUsage int64 `json:"totalUsage"`
}

type ChunkExitedMessage struct {
	DialogId       int64 `json:"dialogId"`
	Usage          int   `json:"usage"`
	EventTimeStamp int64 `json:"eventTimeStamp"`
}

type AnswerMessage struct {
	DialogId int64 `json:"dialogId"`
}
