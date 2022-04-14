package main

import (
	"sync"
)

func main() {
	Connect()
	wg := sync.WaitGroup{}
	wg.Add(1)
	wg.Wait()
}
