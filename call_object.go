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
	fmt.Printf("Answer timer scheduled %s\n", time.Duration(initialMessage.AnswerAfterSeconds)*time.Second)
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
	//mutex.Lock()
	//defer mutex.Unlock()
	fmt.Printf("ACR Timer scheduled %s\n", time.Duration(duration)*time.Millisecond)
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
	//mutex.Lock()
	//defer mutex.Unlock()
	fmt.Printf("Disconnect timer scheduled %s\n", time.Duration(initialMessage.TotalCallDurationSeconds)*time.Second)
	callObject.CallDurationTimer = time.AfterFunc(time.Duration(initialMessage.TotalCallDurationSeconds)*time.Second,
		func() {
			var now = time.Now().UnixMilli()
			var usage = (now - initialMessage.CallAnsweredTime)/100
			var callReleaseMessage = CallReleaseMessage{DialogId: callObject.DialogId, TotalUsage: usage}
			writeDisconnect(callReleaseMessage)
			releaseCall(callObject)
		})
	return callObject.CallDurationTimer
}

func releaseCallByDialogId(dialogId int64){
	fmt.Print("Releasing call By Id\n")
	//mutex.Lock()
	//defer mutex.Unlock()

	//var callObject,f =tasks[dialogId]
	//if f{
	//	releaseCall(callObject)
	//}
}

func releaseCall(callObject *CallObject) {
	fmt.Printf("Releasing call %s\n",callObject)
	mutex.Lock()
	defer mutex.Unlock()
	//if callObject.AnswerTimer != nil{
	//	callObject.AnswerTimer.Stop()
	//}
	//if callObject.CallDurationTimer != nil{
	//	callObject.CallDurationTimer.Stop()
	//}
	//if callObject.ACRTimer != nil{
	//	callObject.ACRTimer.Stop()
	//}
	fmt.Print("Locking general mutex\n")
	fmt.Print("General mutex locked\n")
	delete(tasks, callObject.DialogId)
	fmt.Print("task deleted from tasks map\n")
}
