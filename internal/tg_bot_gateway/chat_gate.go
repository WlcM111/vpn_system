package tg_bot_gateway

import (
	"context"
	"sync"
	"time"
)

// ============================================================================
// Очередь и ограничение частоты одного чата.
//
// Сообщения одного человека обрабатываются по одному: состояние разговора
// (выбранный тариф) общее. Лишние нажатия отбрасываются ещё до очереди — иначе
// один человек занял бы все соединения, по которым Telegram доставляет
// сообщения остальных.
// ============================================================================

const (
	// gateBurst нажатий подряд проходят сразу, дальше — по одному в gateRefill.
	// Человеку этого хватает с запасом, а автомату — нет.
	gateBurst  = 20
	gateRefill = time.Second
	// gateIdle — через сколько после последнего сообщения чат забывается.
	gateIdle = 10 * time.Minute
)

// gateVerdict — что делать с сообщением.
type gateVerdict int

const (
	gatePass gateVerdict = iota
	// gateWarn — отбросить и один раз сказать об этом.
	gateWarn
	gateDrop
)

type chatGates struct {
	mu    sync.Mutex
	chats map[int64]*chatGate
	// updates — номера недавних событий: если ответ боту не дошёл до Telegram,
	// событие приходит ещё раз.
	updates map[int]time.Time
	now     func() time.Time
}

type chatGate struct {
	queue sync.Mutex
	// Остальное защищает chatGates.mu.
	tokens  float64
	refill  time.Time
	warned  bool
	holders int
}

func newChatGates() *chatGates {
	return &chatGates{chats: map[int64]*chatGate{}, updates: map[int]time.Time{}, now: time.Now}
}

// repeated сообщает, что событие с этим номером уже обработано или
// обрабатывается.
func (g *chatGates) repeated(updateID int) bool {
	if updateID == 0 {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.updates[updateID]; ok {
		return true
	}
	g.updates[updateID] = g.now()
	return false
}

// enter ждёт очереди чата. При verdict != gatePass обрабатывать сообщение не
// нужно и leave == nil.
func (g *chatGates) enter(chatID int64) (leave func(), verdict gateVerdict) {
	g.mu.Lock()
	now := g.now()
	c := g.chats[chatID]
	if c == nil {
		c = &chatGate{tokens: gateBurst, refill: now}
		g.chats[chatID] = c
	}
	c.tokens = min(gateBurst, c.tokens+now.Sub(c.refill).Seconds()/gateRefill.Seconds())
	c.refill = now
	if c.tokens < 1 {
		verdict = gateDrop
		if !c.warned {
			c.warned, verdict = true, gateWarn
		}
		g.mu.Unlock()
		return nil, verdict
	}
	c.tokens--
	if c.tokens >= gateBurst/2 {
		c.warned = false
	}
	c.holders++
	g.mu.Unlock()

	c.queue.Lock()
	return func() {
		c.queue.Unlock()
		g.mu.Lock()
		c.holders--
		g.mu.Unlock()
	}, gatePass
}

// clean забывает чаты, которые давно молчат, и номера старых событий. Чат, где
// кто-то обрабатывается или ждёт очереди, остаётся.
func (g *chatGates) clean() {
	g.mu.Lock()
	defer g.mu.Unlock()
	old := g.now().Add(-gateIdle)
	for id, c := range g.chats {
		if c.holders == 0 && c.refill.Before(old) {
			delete(g.chats, id)
		}
	}
	for id, at := range g.updates {
		if at.Before(old) {
			delete(g.updates, id)
		}
	}
}

func (g *chatGates) cleanLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.clean()
		}
	}
}
