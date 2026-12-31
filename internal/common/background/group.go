// Package background ведёт фоновую работу сервиса, которую при остановке нужно
// довести до конца, а не оборвать вместе с процессом.
package background

import (
	"context"
	"log/slog"
	"sync"
)

// Group — работа, которой дожидаются перед выходом. Нулевое значение готово к
// использованию.
//
// Для консьюмеров Kafka это важнее всего: пока Reader не закрыт, брокер считает
// его живым ещё 30 секунд и не отдаёт его партиции новому процессу. Оплаты,
// пробные периоды и выдача ключей стояли бы столько после каждого перезапуска.
type Group struct{ wg sync.WaitGroup }

// Go запускает run в отдельной горутине.
func (g *Group) Go(run func()) { g.wg.Go(run) }

// Wait ждёт, пока вся работа закончится, но не дольше контекста.
func (g *Group) Wait(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		slog.Warn("background work did not finish in time, stopping anyway")
	}
}
