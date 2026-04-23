package main

import (
	"time"
	"fmt"
)

type CallObject struct {
	DialogId               int64
	ApplyChargingStartTime int64
	AnswerTimer            *time.Timer
	ACRTimer               *time.Timer
	CallDurationTimer      *time.Timer
}

func NewCallObject(dialogId int64) *CallObject {
	var callObject = &CallObject{DialogId: dialogId}
	return callObject
}

func scheduleAnswerTimer(initialMessage *InitialMessage, callObject *CallObject) *time.Timer {
	mutex.Lock()
	defer mutex.Unlock()
	return scheduleAnswerTimerLocked(initialMessage, callObject)
}

func scheduleAnswerTimerLocked(initialMessage *InitialMessage, callObject *CallObject) *time.Timer {
	fmt.Printf("Answer timer scheduled %v\n", time.Duration(initialMessage.AnswerAfterSeconds)*time.Second)
	callObject.AnswerTimer = time.AfterFunc(time.Duration(initialMessage.AnswerAfterSeconds)*time.Second,
		func() {
			mutex.Lock()
			defer mutex.Unlock()

			// Check if call is still active
			if _, ok := tasks[callObject.DialogId]; !ok {
				return
			}

			initialMessage.CallAnsweredTime = time.Now().UnixMilli()
			var answerMessage = &AnswerMessage{DialogId: initialMessage.DialogId}
			writeAnswer(answerMessage)

			scheduleAcrTimerLocked(initialMessage.ChunkDurationInSeconds, callObject)
			scheduleDisconnectTimerLocked(initialMessage, callObject)
		})
	return callObject.AnswerTimer
}

func scheduleAcrTimerById(duration int, dialogId int64) {
	mutex.Lock()
	defer mutex.Unlock()
	callObject, f := tasks[dialogId]
	if f {
		scheduleAcrTimerLocked(duration, callObject)
	}
}

func scheduleAcrTimerLocked(duration int, callObject *CallObject) *time.Timer {
	fmt.Printf("ACR Timer scheduled %v\n", time.Duration(duration)*time.Second)

	// Stop existing timer if any
	if callObject.ACRTimer != nil {
		callObject.ACRTimer.Stop()
	}

	callObject.ApplyChargingStartTime = time.Now().UnixMilli()
	callObject.ACRTimer = time.AfterFunc(time.Duration(duration)*time.Second, func() {
		mutex.Lock()
		defer mutex.Unlock()

		// Check if call is still active
		if _, ok := tasks[callObject.DialogId]; !ok {
			return
		}

		var now = time.Now().UnixMilli()
		var usage = (now - callObject.ApplyChargingStartTime) / 1000
		var chunkExitedMessage = ChunkExitedMessage{DialogId: callObject.DialogId, Usage: int(usage), EventTimeStamp: now}
		writeAcr(chunkExitedMessage)
	})
	return callObject.ACRTimer
}

func scheduleDisconnectTimerLocked(initialMessage *InitialMessage, callObject *CallObject) *time.Timer {
	fmt.Printf("Disconnect timer scheduled %v\n", time.Duration(initialMessage.TotalCallDurationSeconds)*time.Second)

	// Stop existing timer if any
	if callObject.CallDurationTimer != nil {
		callObject.CallDurationTimer.Stop()
	}

	callObject.CallDurationTimer = time.AfterFunc(time.Duration(initialMessage.TotalCallDurationSeconds)*time.Second,
		func() {
			mutex.Lock()
			defer mutex.Unlock()

			// Check if call is still active
			if _, ok := tasks[callObject.DialogId]; !ok {
				return
			}

			var now = time.Now().UnixMilli()
			var usage = (now - initialMessage.CallAnsweredTime) / 1000
			var callReleaseMessage = CallReleaseMessage{DialogId: callObject.DialogId, TotalUsage: usage}
			writeDisconnect(callReleaseMessage)
			releaseCallLocked(callObject)
		})
	return callObject.CallDurationTimer
}

func releaseCallByDialogId(dialogId int64) {
	fmt.Printf("Releasing call By Id %d\n", dialogId)
	mutex.Lock()
	defer mutex.Unlock()

	var callObject, f = tasks[dialogId]
	if f {
		releaseCallLocked(callObject)
	}
}

func releaseCall(callObject *CallObject) {
	mutex.Lock()
	defer mutex.Unlock()
	releaseCallLocked(callObject)
}

func releaseCallLocked(callObject *CallObject) {
	fmt.Printf("Releasing call %d\n", callObject.DialogId)

	if callObject.AnswerTimer != nil {
		callObject.AnswerTimer.Stop()
		callObject.AnswerTimer = nil
	}
	if callObject.CallDurationTimer != nil {
		callObject.CallDurationTimer.Stop()
		callObject.CallDurationTimer = nil
	}
	if callObject.ACRTimer != nil {
		callObject.ACRTimer.Stop()
		callObject.ACRTimer = nil
	}

	delete(tasks, callObject.DialogId)
	fmt.Printf("Task %d deleted from tasks map\n", callObject.DialogId)
}
