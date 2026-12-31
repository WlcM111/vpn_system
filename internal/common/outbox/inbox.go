package outbox

import (
	"fmt"

	commonkafka "vpn-platform/internal/common/kafka"
)

// MessageID — ключ, по которому сервис узнаёт повторную доставку сообщения.
//
// Порядок — от смысла к транспорту: номер команды, оплаты или заказа узнаёт
// повтор, даже если событие опубликовали заново. Когда их нет, подходит номер
// события outbox. Последний вариант — место сообщения в Kafka вместе с его
// временем: без времени ключ повторился бы, если журнал Kafka создан заново
// (offset снова идут с нуля), и новые события молча пропускались бы как уже
// обработанные.
func MessageID(msg commonkafka.Message, commandID, paymentID, orderID, eventType string) string {
	switch {
	case commandID != "":
		return commandID
	case paymentID != "":
		return paymentID + ":" + eventType
	case orderID != "":
		return orderID + ":" + eventType
	}
	if id := commonkafka.EventID(msg); id != "" {
		return "event:" + id
	}
	return fmt.Sprintf("%s:%s:%d:%d:%d", msg.Topic, msg.Key, msg.Partition, msg.Offset, msg.Time.UnixMilli())
}
