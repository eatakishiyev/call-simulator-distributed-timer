package main

import (
	"os"
	"os/signal"
	"sync"
	"syscall"
	"fmt"
)

func main() {
	Connect()
	defer Close()

	fmt.Println("Scheduler started...")

	wg := sync.WaitGroup{}
	wg.Add(1)

	// Handle graceful shutdown
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		fmt.Println("Shutting down...")
		wg.Done()
	}()

	wg.Wait()
}
