package main

import (
	"errors"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type queue struct {
	messages []string
	mtx      sync.Mutex
	chs      []chan string
}

func (q *queue) get(timeout int) (string, error) {
	q.mtx.Lock()
	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		q.mtx.Unlock()
		return msg, nil
	}
	if timeout <= 0 {
		q.mtx.Unlock()
		return "", errors.New("not found")
	}
	ch := make(chan string, 1)
	q.chs = append(q.chs, ch)
	q.mtx.Unlock()
	select {
	case msg := <-ch:
		return msg, nil
	case <-time.After(time.Duration(timeout) * time.Second):
		q.mtx.Lock()
		for i, w := range q.chs {
			if w == ch {
				q.chs = append(q.chs[:i], q.chs[i+1:]...)
				break
			}
		}
		q.mtx.Unlock()
		return "", errors.New("not found")
	}
}
func (q *queue) put(msg string) {
	q.mtx.Lock()
	defer q.mtx.Unlock()
	if len(q.chs) > 0 {
		ch := q.chs[0]
		q.chs = q.chs[1:]
		ch <- msg
		return
	}
	q.messages = append(q.messages, msg)
}

var queues = map[string]*queue{}
var queuesMtx sync.Mutex

func getQueue(name string) *queue {
	queuesMtx.Lock()
	defer queuesMtx.Unlock()
	if value, ok := queues[name]; ok {
		return value
	}
	q := &queue{}
	queues[name] = q
	return q
}
func handler(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	q := getQueue(name)
	switch r.Method {
	case http.MethodGet:
		time := r.URL.Query().Get("timeout")
		if time == "" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte("set timeout"))
			return
		}
		timeout, err := strconv.Atoi(time)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte("failed to write timeout"))
			return
		}
		msg, err := q.get(timeout)
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(err.Error()))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(msg))
	case http.MethodPut:
		value := r.URL.Query().Get("v")
		if value == "" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte("set name"))
			return
		}
		q.put(value)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(""))
	}
}
func main() {
	port := "8080"
	if len(os.Args) > 1 {
		port = os.Args[1]
	}
	http.HandleFunc("/", handler)
	http.ListenAndServe(":"+port, nil)
}
