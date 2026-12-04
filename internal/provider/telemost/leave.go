package telemost

import (
	"sync"
	"time"

	"github.com/bogdanfinn/websocket"

	"github.com/samosvalishe/free-turn-proxy/internal/logx"
)

const (
	pingInterval   = 20 * time.Second
	maxReconnectIn = 30 * time.Second
)

// heldCall держит гостя в конференции, пока подключён VPN: открытый сигнальный
// WebSocket GOLOOM с пингами и переподключением при обрыве. При переподключении
// заново входит в конференцию и обновляет TURN-реквизиты через onCreds.
// Leave закрывает соединение - гость выходит из встречи (явное отключение).
type heldCall struct {
	rejoin  func() (TurnCredentials, *websocket.Conn, error)
	onCreds func(TurnCredentials)
	log     logx.Logger

	done chan struct{}
	stop chan struct{}

	mu       sync.Mutex
	ws       *websocket.Conn
	leaving  bool
	stopOnce sync.Once
}

// hold оборачивает уже открытый ws (из joinCall) и держит его живым в фоне.
func hold(ws *websocket.Conn, rejoin func() (TurnCredentials, *websocket.Conn, error), onCreds func(TurnCredentials), log logx.Logger) *heldCall {
	h := &heldCall{
		rejoin:  rejoin,
		onCreds: onCreds,
		log:     log,
		done:    make(chan struct{}),
		stop:    make(chan struct{}),
		ws:      ws,
	}
	go h.run(ws)
	return h
}

func (h *heldCall) run(ws *websocket.Conn) {
	defer close(h.done)
	backoff := time.Second
	for {
		h.serve(ws)

		h.mu.Lock()
		h.ws = nil
		leaving := h.leaving
		h.mu.Unlock()
		_ = ws.Close()
		if leaving {
			return
		}

		// Соединение оборвалось сам по себе: переподключаемся и обновляем креды.
		select {
		case <-h.stop:
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxReconnectIn)

		creds, newWS, err := h.rejoin()
		if err != nil {
			h.log.Infof("[Telemost] Hold call: rejoin failed: %v", err)
			continue
		}
		backoff = time.Second
		h.onCreds(creds)
		h.mu.Lock()
		if h.leaving {
			h.mu.Unlock()
			_ = newWS.Close()
			return
		}
		h.ws = newWS
		h.mu.Unlock()
		ws = newWS
		h.log.Debugf("[Telemost] Hold call: reconnected, credentials refreshed")
	}
}

// serve читает соединение до обрыва и шлёт пинги, чтобы GOLOOM держал участника.
func (h *heldCall) serve(ws *websocket.Conn) {
	done := make(chan struct{})
	defer close(done)
	go func() {
		t := time.NewTicker(pingInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				_ = ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
			}
		}
	}()
	for {
		if _, _, err := ws.ReadMessage(); err != nil {
			return
		}
	}
}

// Leave выводит гостя из конференции: закрывает ws и останавливает фон. Идемпотентно.
func (h *heldCall) Leave() error {
	h.mu.Lock()
	if h.leaving {
		h.mu.Unlock()
		<-h.done
		return nil
	}
	h.leaving = true
	ws := h.ws
	h.mu.Unlock()

	h.stopOnce.Do(func() { close(h.stop) })
	if ws != nil {
		_ = ws.Close()
	}
	<-h.done
	return nil
}
