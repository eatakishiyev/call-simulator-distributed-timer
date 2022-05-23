package main

import (
	"fmt"
	"sync"
	"time"
)

type CallObject struct {
	DialogId               int64
	ApplyChargingStartTime int64
	AnswerTimer            *time.Timer
	ACRTimer               *time.Timer
	CallDurationTimer      *time.Timer
	mutex                  sync.Mutex
}

func NewCallObject(dialogId int64) *CallObject {
	var callObject = &CallObject{DialogId: dialogId}
	return callObject
}

func scheduleAnswerTimer(initialMessage *InitialMessage, callObject *CallObject) *time.Timer {
	callObject.mutex.Lock()
	defer callObject.mutex.Unlock()

	callObject.AnswerTimer = time.AfterFunc(time.Duration(initialMessage.AnswerAfterSeconds)*time.Second,
		func() {
			initialMessage.CallAnsweredTime = time.Now().UnixMilli()
			var answerMessage = &AnswerMessage{DialogId: initialMessage.DialogId}
			writeAnswer(answerMessage)
			scheduleAcrTimer(initialMessage.ChunkDurationInSeconds, callObject)
			scheduleDisconnectTimer(initialMessage, callObject)
		})
	return callObject.AnswerTimer
}

func scheduleAcrTimerById(duration int, dialogId int64) {
	mutex.Lock()
	defer mutex.Unlock()
	callObject, f := tasks[dialogId]
	if f {
		scheduleAcrTimer(duration, callObject)
	}
}

func scheduleAcrTimer(duration int, callObject *CallObject) *time.Timer {
	callObject.mutex.Lock()
	defer callObject.mutex.Unlock()

	callObject.ApplyChargingStartTime = time.Now().UnixMilli()
	callObject.ACRTimer = time.AfterFunc(time.Duration(duration)*time.Millisecond, func() {
		var now = time.Now().UnixMilli()
		var usage = (now - callObject.ApplyChargingStartTime) / 100
		var chunkExitedMessage = ChunkExitedMessage{DialogId: callObject.DialogId, Usage: int(usage), EventTimeStamp: now}
		writeAcr(chunkExitedMessage)
	})
	return callObject.ACRTimer
}

func scheduleDisconnectTimer(initialMessage *InitialMessage, callObject *CallObject) *time.Timer {
	callObject.mutex.Lock()
	defer callObject.mutex.Unlock()

	callObject.CallDurationTimer = time.AfterFunc(time.Duration(initialMessage.TotalCallDurationSeconds)*time.Second,
		func() {
			var now = time.Now().UnixMilli()
			var usage = (now - initialMessage.CallAnsweredTime) / 100
			var callReleaseMessage = CallReleaseMessage{DialogId: callObject.DialogId, TotalUsage: usage}
			writeDisconnect(callReleaseMessage)
			releaseCall(callObject)
		})
	return callObject.CallDurationTimer
}

func releaseCallByDialogId(dialogId int64) {
	mutex.Lock()
	defer mutex.Unlock()

	var callObject, f = tasks[dialogId]
	if f {
		releaseCall(callObject)
	}
}

func releaseCall(callObject *CallObject) {
	callObject.mutex.Lock()
	defer callObject.mutex.Unlock()

	fmt.Printf("AnswerTimer=%v\n", callObject.AnswerTimer)
	fmt.Printf("CalldurationTimer=%v\n", callObject.CallDurationTimer)
	fmt.Printf("ACRTimer=%v\n", callObject.ACRTimer)
	if callObject.AnswerTimer != nil {
		callObject.AnswerTimer.Stop()
	}
	if callObject.CallDurationTimer != nil {
		callObject.CallDurationTimer.Stop()
	}
	if callObject.ACRTimer != nil {
		callObject.ACRTimer.Stop()
	}
	mutex.Lock()
	defer mutex.Unlock()
	delete(tasks, callObject.DialogId)
}
