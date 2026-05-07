package testask

import (
	"container/list"
	"context"
	"flag"
	"fmt"
	"net/http"
	"sync"
	"time"
)

var Queue *queue

func main() {
	port := flag.Int("port", 8080, "Server port")
	flag.Parse()

	Queue = newQueue()
	mux := http.NewServeMux()
	addr := fmt.Sprintf(":%d", *port)

	mux.HandleFunc("PUT /{queue}", put)
	mux.HandleFunc("GET /{queue}", get)

	http.ListenAndServe(addr, mux)
}

type queue struct {
	items map[string]*list.List
	mutex sync.Mutex
	wait  chan struct{}
}

func newQueue() *queue {
	return &queue{
		items: map[string]*list.List{},
		wait:  make(chan struct{}),
	}
}

func (q *queue) push(queueName string, message string) {
	q.mutex.Lock()

	queue, ok := q.items[queueName]
	if !ok {
		queue = list.New()
		q.items[queueName] = queue
	}

	queue.PushBack(message)
	q.mutex.Unlock()

	select {
	case q.wait <- struct{}{}:
	default:
	}
}

func (q *queue) get(ctx context.Context, queueName string) (message string, err error) {
	for {
		q.mutex.Lock()

		queue, ok := q.items[queueName]
		if ok && queue.Len() > 0 {
			elem := queue.Front()
			msg := elem.Value.(string)

			queue.Remove(elem)
			if queue.Len() < 1 {
				delete(q.items, queueName)
			}

			q.mutex.Unlock()
			return msg, nil
		}

		q.mutex.Unlock()

		select {
		case <-q.wait:
			continue
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

func put(w http.ResponseWriter, r *http.Request) {
	message := r.URL.Query().Get("v")
	name := r.PathValue("queue")

	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	Queue.push(name, message)
	w.WriteHeader(http.StatusOK)
}

func get(w http.ResponseWriter, r *http.Request) {
	timeoutStr := r.URL.Query().Get("timeout")
	timeout, err := time.ParseDuration(timeoutStr)
	if err != nil {
		timeout = time.Second * 5
	}

	name := r.PathValue("queue")
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	message, err := Queue.get(ctx, name)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte(message))
}
