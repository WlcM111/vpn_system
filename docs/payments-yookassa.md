# Оплата через YooKassa («Способ 2» в боте)

Документ для того, кто сопровождает биллинг. YooKassa доступна **только в
боте**: сайт её не предлагает, а billing отклоняет такую команду с сайта. Про
«Способ 1» — [payments-platega.md](payments-platega.md).

Источник: https://yookassa.ru/developers/using-api/webhooks (проверено
28.12.2026).

## Почему «Способ 2» не работал

1. Приём был выключен рубильником `YOOKASSA_CHECKOUT_ENABLED`: `false` стоял по
   умолчанию и в compose, и в примере `.env`. Бот отвечал, что способ пока
   недоступен, и до YooKassa дело не доходило.
2. При включённой проверке адресов (`YOOKASSA_ENFORCE_IP_CHECK=true`) billing
   сверял адрес шлюза Docker, а не отправителя, и отклонил бы все уведомления.
   Теперь адрес берётся из `X-Real-IP`, который ставит nginx.
3. Статус из уведомления записывался в заказ до проверки у YooKassa, отмена не
   проверялась совсем, сумма, валюта и номер заказа не сверялись.
4. Потерянное уведомление означало потерянную оплату: сверки, как у Platega, не
   было.

## Путь платежа

```
бот: тариф → «Способ 2»
  → billing.commands: CreateSubscriptionCheckoutCommand{payment_provider: "yookassa"}
  → POST /v3/payments (Idempotence-Key — из id команды) → ссылка пользователю
  → уведомление POST /webhooks/yookassa/<секрет>  ─┐
  → воркер сверки (каждые 30 с)                    ─┴→ GET /v3/payments/{id}
  → succeeded и совпали сумма, валюта, номер заказа:
      paid_at + BillingPaymentSucceededEvent — одной транзакцией
  → user-subscription: начисление (идемпотентно по payment_id)
```

Уведомления YooKassa не подписаны, поэтому они ничего не доказывают: каждое
лишь указывает, какой платёж перепроверить. Возврат человека на страницу после
оплаты тоже ничего не подтверждает.

## Гарантии

| Ситуация | Что происходит |
|---|---|
| Уведомление пришло дважды, поздно или не по порядку | решает ответ GET; подписка выдаётся один раз |
| Поддельное уведомление | GET отвечает прежним статусом, заказ не меняется |
| Уведомление потерялось | сверка: каждую минуту первые 15 минут, затем раз в 5 минут, 30 минут и 6 часов, всего 7 дней |
| Другая сумма, валюта или номер заказа | `review_required`: доступ не выдаётся, человеку — сообщение о проверке |
| Отмена | записывается только после подтверждения у YooKassa |
| `YOOKASSA_CHECKOUT_ENABLED=false` | новых счетов нет; уведомления, сверка и возвраты по прежним платежам работают |

## Настройка

| Переменная | Назначение |
|---|---|
| `YOOKASSA_SHOP_ID`, `YOOKASSA_SECRET_KEY` | ключи магазина |
| `YOOKASSA_WEBHOOK_TOKEN` | секретная часть адреса уведомлений |
| `YOOKASSA_CHECKOUT_ENABLED` | приём новых платежей; читают billing-service и tg-bot-gateway |
| `YOOKASSA_ENFORCE_IP_CHECK` | принимать уведомления только с адресов YooKassa |
| `YOOKASSA_RETURN_URL` | куда вернуть человека после оплаты |

В кабинете YooKassa (Интеграция → HTTP-уведомления):

- адрес `https://<PUBLIC_DOMAIN>/webhooks/yookassa/<YOOKASSA_WEBHOOK_TOKEN>`;
- события `payment.succeeded` и `payment.canceled`.

`scripts/check_web.sh` проверяет ключи запросом `GET /v3/me`, состояние
магазина и доступность адреса уведомлений. Он же показывает, включены ли чеки по
54-ФЗ: House VPN данные чека не передаёт, и магазин, который их требует,
отклонит создание платежа.

## Ручные действия

Заказы, ждущие решения:

```sql
SELECT order_id, telegram_id, payment_id, amount_value, currency, review_reason, created_at
FROM payments
WHERE provider = 'yookassa' AND status = 'review_required'
ORDER BY created_at DESC;
```

Сверьте заказ с кабинетом YooKassa:

- расхождение возникло по нашей ошибке и она исправлена — верните заказ на
  сверку, доступ выдастся, как только данные совпадут:

  ```sql
  UPDATE payments SET status = 'pending', review_reason = '', next_check_at = now(), updated_at = now()
  WHERE order_id = '<order_id>' AND provider = 'yookassa' AND status = 'review_required' AND paid_at IS NULL;
  ```

- иначе — верните деньги в кабинете YooKassa и оставьте статус как есть.
