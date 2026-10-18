package main

import (
	"fmt"
	"sort"
	"sync"
)

func RunPipeline(cmds ...cmd) {
	workersCnt := len(cmds)
	channels := make([]chan interface{}, workersCnt+1)

	for i := range channels {
		channels[i] = make(chan interface{})
	}
	close(channels[0])

	wg := &sync.WaitGroup{}
	for i := range workersCnt {
		wg.Go(func() {
			cmds[i](channels[i], channels[i+1])
			close(channels[i+1])
		})
	}

	wg.Wait()
}

func SelectUsers(in, out chan interface{}) {
	seen := make(map[uint64]bool)
	mu := &sync.Mutex{}
	wg := &sync.WaitGroup{}

	for val := range in {
		email, ok := val.(string)
		if !ok {
			fmt.Printf("Expected type: string, received: %T\n", val)
			continue
		}

		wg.Go(func() {
			user := GetUser(email)
			mu.Lock()
			if !seen[user.ID] {
				seen[user.ID] = true
				mu.Unlock()
				out <- user
			} else {
				mu.Unlock()
			}
		})
	}

	wg.Wait()
}

func SelectMessages(in, out chan interface{}) {
	flush := func(users []User) {
		msgIds, err := GetMessages(users...)
		if err != nil {
			return
		}

		for _, id := range msgIds {
			out <- id
		}
	}

	wg := &sync.WaitGroup{}
	batch := make([]User, 0, GetMessagesMaxUsersBatch)
	for val := range in {
		user, ok := val.(User)
		if !ok {
			fmt.Printf("Expected type: User, received: %T\n", val)
			continue
		}

		batch = append(batch, user)

		if len(batch) == GetMessagesMaxUsersBatch {
			users := batch
			batch = make([]User, 0, GetMessagesMaxUsersBatch)
			wg.Go(func() { flush(users) })

		}
	}

	if len(batch) > 0 {
		users := batch
		wg.Go(func() { flush(users) })
	}

	wg.Wait()
}

func CheckSpam(in, out chan interface{}) {
	wg := &sync.WaitGroup{}
	locker := make(chan struct{}, HasSpamMaxAsyncRequests)
	for val := range in {
		msgId, ok := val.(MsgID)
		if !ok {
			fmt.Printf("Expected type: MsgId, received: %T\n", val)
			continue
		}

		locker <- struct{}{}
		wg.Go(func() {
			isSpam, err := HasSpam(msgId)
			<-locker
			if err == nil {
				out <- MsgData{ID: msgId, HasSpam: isSpam}
			}
		})
	}

	wg.Wait()
}

func CombineResults(in, out chan interface{}) {
	msgsData := make([]MsgData, 0)
	for val := range in {
		msgData, ok := val.(MsgData)
		if !ok {
			fmt.Printf("Expected type: MsgData, received: %T\n", val)
			continue
		}

		msgsData = append(msgsData, msgData)
	}

	sort.Slice(msgsData, func(i, j int) bool {
		a := msgsData[i]
		b := msgsData[j]
		if a.HasSpam != b.HasSpam {
			return a.HasSpam
		}

		return a.ID < b.ID
	})

	for _, data := range msgsData {
		resStr := fmt.Sprintf("%v %v", data.HasSpam, data.ID)
		out <- resStr
	}
}
