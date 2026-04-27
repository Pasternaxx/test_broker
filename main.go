package main

import (
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// queue хранит состояние одной именованной очереди.
// Все операции с сообщениями и ожидающими клиентами защищены одним мьютексом.
type queue struct {
	mu      sync.Mutex
	msgs    []string      // Хранилище сообщений (FIFO)
	waiters []chan string // Очередь каналов ожидающих GET-запросов (гарантирует FIFO для получателей)
}

// sync.Map находит или создаёт очередь без ручных блокировок.
var qs sync.Map

func main() {
	port := flag.Int("p", 8080, "port")
	flag.Parse()
	http.HandleFunc("/", handler)
	http.ListenAndServe(fmt.Sprintf(":%d", *port), nil)
}

// handler обрабатывает PUT и GET запросы для именованных очередей.
func handler(w http.ResponseWriter, r *http.Request) {
	// Извлекаем имя очереди из пути
	name := strings.Trim(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(400)
		return
	}

	// Атомарно получаем существующую очередь или создаём новую
	v, _ := qs.LoadOrStore(name, &queue{})
	q := v.(*queue)

	// === PUT /queue?v=message ===
	if r.Method == http.MethodPut {
		val := r.URL.Query().Get("v")
		if val == "" {
			w.WriteHeader(400)
			return
		}

		q.mu.Lock()
		// Если есть ожидающий потребитель — отдаём сообщение напрямую (минуя хранилище).
		// Это гарантирует, что первый запросивший получит сообщение первым.
		if len(q.waiters) > 0 {
			q.waiters[0] <- val
			q.waiters = q.waiters[1:]
		} else {
			// Иначе сохраняем в очередь для последующих GET-запросов
			q.msgs = append(q.msgs, val)
		}
		q.mu.Unlock()
		w.WriteHeader(200)
		return
	}

	// === GET /queue?timeout=N ===
	if r.Method == http.MethodGet {
		t, _ := strconv.Atoi(r.URL.Query().Get("timeout")) // 0 или пусто = не ждать
		q.mu.Lock()
		// Если сообщения уже есть, забираем первое и сразу возвращаем 200
		if len(q.msgs) > 0 {
			m := q.msgs[0]
			q.msgs = q.msgs[1:]
			q.mu.Unlock()
			w.Write([]byte(m))
			return
		}

		// Сообщений нет: регистрируем буферизованный канал ожидания и отпускаем блокировку.
		// Буфер size=1 предотвращает дедлок, если потребитель отменит ожидание по таймауту.
		ch := make(chan string, 1)
		q.waiters = append(q.waiters, ch)
		q.mu.Unlock()

		// Блокирующее ожидание: либо придёт сообщение, либо истечёт таймаут
		select {
		case m := <-ch:
			w.Write([]byte(m))
		case <-time.After(time.Duration(t) * time.Second):
			// Таймаут: аккуратно удаляем свой канал из списка ожидающих под блокировкой
			q.mu.Lock()
			for i, c := range q.waiters {
				if c == ch {
					q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
					break
				}
			}
			q.mu.Unlock()
			w.WriteHeader(404)
		}
		return
	}
	w.WriteHeader(405) // Метод не поддерживается
}
