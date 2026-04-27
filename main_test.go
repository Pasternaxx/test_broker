package main

import (
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// очищает хранилище
func reset() { qs = sync.Map{} }

// request отправляет запрос в обработчик без реального HTTP-сервера.
func request(method, target string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	handler(w, httptest.NewRequest(method, target, nil))
	return w
}

// TestPutAndBasicGet проверяет базовый PUT/GET и FIFO для сообщений
func TestPutAndBasicGet(t *testing.T) {
	t.Cleanup(reset)

	if c := request("PUT", "/q?v=msg1").Code; c != 200 {
		t.Fatalf("PUT expected 200, got %d", c)
	}
	if c := request("PUT", "/q?v=msg2").Code; c != 200 {
		t.Fatalf("PUT expected 200, got %d", c)
	}

	r1 := request("GET", "/q")
	if r1.Code != 200 || r1.Body.String() != "msg1" {
		t.Fatalf("GET1: expected 200/msg1, got %d/%s", r1.Code, r1.Body.String())
	}

	r2 := request("GET", "/q")
	if r2.Code != 200 || r2.Body.String() != "msg2" {
		t.Fatalf("GET2: expected 200/msg2, got %d/%s", r2.Code, r2.Body.String())
	}

	r3 := request("GET", "/q")
	if r3.Code != 404 {
		t.Fatalf("GET3 on empty: expected 404, got %d", r3.Code)
	}
}

// TestPutMissingV проверяет валидацию параметра ?v=
func TestPutMissingV(t *testing.T) {
	t.Cleanup(reset)
	if c := request("PUT", "/q").Code; c != 400 {
		t.Fatalf("PUT without v: expected 400, got %d", c)
	}
}

// TestGetWithTimeoutSuccess проверяет доставку сообщения ожидающему клиенту
func TestGetWithTimeoutSuccess(t *testing.T) {
	t.Cleanup(reset)
	done := make(chan struct{})

	// Запускаем ожидающий GET в горутине
	go func() {
		r := request("GET", "/wait?q=timeout&timeout=2")
		if r.Code == 200 && r.Body.String() == "delayed" {
			done <- struct{}{}
		}
	}()

	time.Sleep(50 * time.Millisecond) // даём горутине зарегистрироваться в waiters
	request("PUT", "/wait?v=delayed")

	select {
	case <-done: // успех
	case <-time.After(time.Second * 3):
		t.Fatal("GET с таймаутом не получил сообщение вовремя")
	}
}

// TestGetWithTimeoutExpired проверяет возврат 404 по истечении таймаута
func TestGetWithTimeoutExpired(t *testing.T) {
	t.Cleanup(reset)
	start := time.Now()
	r := request("GET", "/empty?timeout=1")
	elapsed := time.Since(start)

	if r.Code != 404 {
		t.Fatalf("expected 404 on timeout, got %d", r.Code)
	}
	if elapsed < 900*time.Millisecond {
		t.Fatalf("request returned too early, expected ~1s wait, got %v", elapsed)
	}
}

// TestFIFOForWaiters проверяет, что сообщение получает первый ожидающий
func TestFIFOForWaiters(t *testing.T) {
	t.Cleanup(reset)
	res := make(chan *httptest.ResponseRecorder, 2)

	// Два клиента ждут сообщение одновременно
	go func() { res <- request("GET", "/fifo?timeout=2") }()
	go func() { res <- request("GET", "/fifo?timeout=2") }()

	time.Sleep(50 * time.Millisecond) // гарантируем регистрацию обоих в waiters
	request("PUT", "/fifo?v=only_one")

	r1 := <-res
	r2 := <-res

	if r1.Code != 200 || r1.Body.String() != "only_one" {
		t.Fatalf("First waiter expected 200/only_one, got %d/%s", r1.Code, r1.Body.String())
	}
	// Второй клиент должен получить 404 (сообщение уже ушло первому)
	if r2.Code != 404 {
		t.Fatalf("Second waiter expected 404, got %d", r2.Code)
	}
}

// TestInvalidPath проверяет ответ на пустой путь
func TestInvalidPath(t *testing.T) {
	t.Cleanup(reset)
	if c := request("GET", "/").Code; c != 400 {
		t.Fatalf("GET /: expected 400, got %d", c)
	}
	if c := request("PUT", "/").Code; c != 400 {
		t.Fatalf("PUT /: expected 400, got %d", c)
	}
}
