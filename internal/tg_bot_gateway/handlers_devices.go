package tg_bot_gateway

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"strconv"
	"strings"
	"time"

	kafkacontracts "vpn-platform/internal/contracts/kafka"
	"vpn-platform/internal/devices"
	"vpn-platform/internal/plans"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// ============================================================================
// Раздел «Управление устройствами».
//
// Два похожих действия означают разное, и бот каждый раз это проговаривает:
//   отключить — устройство теряет доступ, место свободно, цена прежняя;
//   удалить из подписки — мест становится меньше, цена ниже со следующей оплаты.
// Правила и сами действия — internal/devices, они общие с сайтом.
//
// Экраны сменяют друг друга в одном сообщении. Данные кнопки:
//   d            раздел: список и три действия
//   d:a          добавить место; d:a:new и d:a:ext — перейти к оплате
//   d:p          удалить место; d:p:drop — удалить, d:p:keep — вернуть
//   d:o          какое устройство отключить; d:o:<номер> — отключить
//   d:b:<номер>  вернуть отключённое
// ============================================================================

const (
	cbDevices = "d"

	// Значения ChatState.PendingPlan, когда оплачивается не тариф.
	pendingPlace  = "extra_device"
	pendingExtend = "extend_devices"

	// listedDevices — сколько устройств перечисляет текст: длиннее сообщение
	// Telegram не примет. Кнопки есть у всех.
	listedDevices = 20
)

func devicesUnavailable() screen {
	return screen{text: "Список устройств сейчас недоступен. Попробуйте ещё раз через минуту.", mode: "HTML"}
}

// handleDevices открывает раздел новым сообщением.
func (a *App) handleDevices(ctx context.Context, chatID int64, state *ChatState) {
	state.Step = StepMainMenu
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	accountID, ok := a.account(ctx, chatID)
	if !ok {
		return
	}
	v, err := a.loadDevices(ctx, accountID)
	if err != nil {
		log.Printf("[tg-bot] load devices failed account=%d: %v", accountID, err)
		a.sendText(chatID, serviceBusyText, mainMenuKeyboard())
		return
	}
	a.sendScreen(chatID, a.devicesScreen(v, ""))
}

func (a *App) loadDevices(ctx context.Context, accountID int64) (*devices.View, error) {
	if a.pgPool == nil {
		return nil, errors.New("no database")
	}
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return devices.Load(queryCtx, a.pgPool, a.placePricing, accountID, time.Now().UTC())
}

// handleDevicesCallback выполняет кнопку раздела.
func (a *App) handleDevicesCallback(ctx context.Context, cq *tgbotapi.CallbackQuery, chatID int64, state *ChatState) {
	accountID, ok := a.account(ctx, chatID)
	if !ok {
		a.answerCallback(cq.ID, "")
		return
	}
	show := func(s screen) { a.editScreen(chatID, cq.Message.MessageID, s) }
	parts := strings.Split(cq.Data, ":")
	section, arg := "", ""
	if len(parts) > 1 {
		section = parts[1]
	}
	if len(parts) == 3 {
		arg = parts[2]
	}
	known := map[string]bool{"": len(parts) == 1, "a": len(parts) <= 3, "p": len(parts) <= 3, "o": len(parts) <= 3, "b": len(parts) == 3}[section]
	if !known {
		a.answerCallback(cq.ID, staleCallbackText)
		return
	}

	var note, toast string
	var done *devices.Device
	switch {
	case (section == "o" || section == "b") && arg != "":
		id, err := strconv.ParseInt(arg, 10, 64)
		if err != nil {
			a.answerCallback(cq.ID, staleCallbackText)
			return
		}
		act := devices.Disconnect
		if section == "b" {
			act = devices.Restore
		}
		done, err = act(ctx, a.pgPool, accountID, id, devices.ActorBot)
		if text, handled := deviceRefusal(err); handled {
			done, note, toast = nil, text, text
		} else if err != nil {
			log.Printf("[tg-bot] device action failed account=%d data=%q: %v", accountID, cq.Data, err)
			a.answerCallback(cq.ID, serviceBusyText)
			return
		}
	case section == "p" && arg != "":
		if arg != "drop" && arg != "keep" {
			a.answerCallback(cq.ID, staleCallbackText)
			return
		}
		p, err := devices.SetRenewal(ctx, a.pgPool, accountID, arg == "keep", devices.ActorBot)
		switch {
		case errors.Is(err, devices.ErrNoPlace):
			note = "Здесь уже всё так, как вы просите."
		case err != nil:
			log.Printf("[tg-bot] place action failed account=%d data=%q: %v", accountID, cq.Data, err)
			a.answerCallback(cq.ID, serviceBusyText)
			return
		case arg == "keep":
			note = "✅ Место возвращено: оно снова войдёт в следующую оплату."
		case p.PaidUntil.After(time.Now()):
			note = "✅ Место удалено из подписки: в следующую оплату оно не войдёт. Пользоваться им можно до " + formatDate(&p.PaidUntil) + " — этот срок уже оплачен."
		default:
			note = "✅ Место удалено из подписки: в следующую оплату оно не войдёт."
		}
	}

	v, err := a.loadDevices(ctx, accountID)
	if err != nil {
		log.Printf("[tg-bot] load devices failed account=%d: %v", accountID, err)
		a.answerCallback(cq.ID, "")
		show(devicesUnavailable())
		return
	}
	a.answerCallback(cq.ID, toast)
	switch section {
	case "":
		show(a.devicesScreen(v, ""))
	case "a":
		switch {
		case arg == "new" && v.AddRefusal == "":
			a.choosePlacePayment(ctx, chatID, state, v, pendingPlace)
		case arg == "ext" && !v.Extend.Empty():
			a.choosePlacePayment(ctx, chatID, state, v, pendingExtend)
		case arg == "" && v.AddRefusal == "" && v.Free() == 0 && v.Extend.Empty():
			// Свободных мест нет, и выбирать не из чего: сразу к оплате.
			a.choosePlacePayment(ctx, chatID, state, v, pendingPlace)
		default:
			show(a.addPlaceScreen(v))
		}
	case "p":
		show(a.dropPlaceScreen(v, note))
	case "o", "b":
		if done != nil {
			show(deviceChangedScreen(v, done))
			return
		}
		show(a.disconnectScreen(v, note))
	}
}

// deviceRefusal — что ответить, когда действие невозможно.
func deviceRefusal(err error) (string, bool) {
	switch {
	case errors.Is(err, devices.ErrNotFound), errors.Is(err, devices.ErrState):
		return "Список успел измениться — вот он сейчас.", true
	case errors.Is(err, devices.ErrNoFreePlace):
		return "Свободных мест нет: сначала отключите другое устройство или добавьте место.", true
	case errors.Is(err, devices.ErrTooOften):
		return "Устройства можно отключать не больше 10 раз в сутки. Попробуйте завтра или напишите в поддержку.", true
	}
	return "", false
}

// devicesScreen — раздел: что подключено и три действия.
func (a *App) devicesScreen(v *devices.View, note string) screen {
	var sb strings.Builder
	sb.WriteString("📱 <b>Управление устройствами</b>\n\n")
	if note != "" {
		sb.WriteString(html.EscapeString(note) + "\n\n")
	}
	writeDevices(&sb, v)
	fmt.Fprintf(&sb, "В тариф входит %s.\n\n"+
		"➕ <b>Добавить</b> — ещё одно место сверх тарифа: +%s.\n"+
		"➖ <b>Удалить из подписки</b> — на одно место меньше: цена снизится со следующей оплаты.\n"+
		"🔌 <b>Отключить</b> — освободить место для другого устройства. Цена не изменится.",
		countDevices(devices.Included), a.placePricing.Rate())
	s := screen{text: sb.String(), mode: "HTML"}
	s.row(dataButton("➕ Добавить новое устройство", "d:a"))
	s.row(dataButton("➖ Удалить устройство из подписки", "d:p"))
	s.row(dataButton("🔌 Отключить одно из устройств", "d:o"))
	return s
}

// writeDevices перечисляет устройства аккаунта.
func writeDevices(sb *strings.Builder, v *devices.View) {
	switch {
	case !v.Live && len(v.Active)+len(v.Waiting) == 0:
		fmt.Fprintf(sb, "Подписка сейчас не действует. В любой тариф и в пробный период входит %s.\n\n", countDevices(devices.Included))
	case len(v.Active) == 0:
		fmt.Fprintf(sb, "Подключено: 0 из %d. Устройство появится здесь само, когда вы добавите на нём подписку.\n\n", v.Limit)
	default:
		fmt.Fprintf(sb, "Подключено: %d из %d.\n", len(v.Active), v.Limit)
		for i, d := range v.Active {
			if i == listedDevices {
				fmt.Fprintf(sb, "…и ещё %d — все есть в списке «Отключить».\n", len(v.Active)-i)
				break
			}
			fmt.Fprintf(sb, "%d. %s\n", i+1, deviceLine(d, v.Now))
		}
		sb.WriteString("\n")
	}
	if n := len(v.Waiting); n > 0 {
		sb.WriteString("Без доступа:\n")
		for i, d := range v.Waiting {
			if i == 5 {
				fmt.Fprintf(sb, "…и ещё %d\n", n-i)
				break
			}
			fmt.Fprintf(sb, "• %s — %s\n", html.EscapeString(d.Name()), waitingReason(v, d))
		}
		sb.WriteString("\n")
	}
	if n := len(v.Places); n > 0 {
		first, same := placesUntil(v)
		fmt.Fprintf(sb, "Мест сверх тарифа: %d, оплачены до %s.", n, first)
		if !same {
			sb.WriteString(" Это ближайший срок: у остальных он позже.")
		}
		if left := v.Leaving(); left > 0 {
			fmt.Fprintf(sb, " Не войдёт в следующую оплату: %d.", left)
		}
		sb.WriteString("\n\n")
	}
	if sharedInUse(v) {
		fmt.Fprintf(sb, "ℹ️ Одно из устройств ещё пользуется прежним общим ключом. Обновите в нём подписку до %s — и оно появится в списке.\n\n", formatDate(&v.SharedUntil))
	}
}

// deviceLine — «iPhone 15 Pro — iOS 18.2 · Happ 3.18.3, код A1B2, был сегодня».
// Название и версии присылает приложение, поэтому текст экранируется.
func deviceLine(d *devices.Device, now time.Time) string {
	line := "<b>" + html.EscapeString(d.Name()) + "</b>"
	var parts []string
	if s := d.Details(); s != "" && s != d.Name() {
		parts = append(parts, html.EscapeString(s))
	}
	if code := d.Code(); code != "" {
		parts = append(parts, "код "+code)
	}
	parts = append(parts, "на связи "+lastUsed(d.LastUsed(), now))
	return line + "\n    " + strings.Join(parts, ", ")
}

// lastUsed — давно ли устройство выходило на связь. Без часов: они зависят от
// часового пояса человека.
func lastUsed(at, now time.Time) string {
	switch d := now.Sub(at); {
	case d < 10*time.Minute:
		return "только что"
	case d < time.Hour:
		return fmt.Sprintf("%d мин назад", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%d ч назад", int(d.Hours()))
	default:
		return plural(int(d.Hours()/24), "день", "дня", "дней") + " назад"
	}
}

// waitingReason — почему устройство без доступа. Место могло появиться позже:
// тогда устройство займёт его само при следующем обновлении подписки.
func waitingReason(v *devices.View, d *devices.Device) string {
	switch {
	case d.Reason == devices.ReasonTrialUsed:
		return "пробный период на нём уже был"
	case d.Reason == devices.ReasonRotated:
		return "нужно добавить новую ссылку"
	case v.Free() > 0:
		return "место есть, обновите на нём подписку"
	}
	return "нет свободного места"
}

// placesUntil — до какого дня оплачены места: ближайший срок и один ли он у всех.
func placesUntil(v *devices.View) (first string, same bool) {
	soonest, last := v.Places[0].PaidUntil, v.Places[0].PaidUntil
	for _, p := range v.Places {
		if p.PaidUntil.Before(soonest) {
			soonest = p.PaidUntil
		}
		if p.PaidUntil.After(last) {
			last = p.PaidUntil
		}
	}
	return formatDate(&soonest), formatDate(&soonest) == formatDate(&last)
}

func sharedInUse(v *devices.View) bool {
	return v.Enforced && v.Shared != nil && v.Shared.LastTrafficAt != nil && v.Now.Sub(*v.Shared.LastTrafficAt) < 3*24*time.Hour
}

func countDevices(n int) string {
	return plural(n, "устройство", "устройства", "устройств")
}

// plural ставит слово в форму, которой требует число: «1 день», «3 дня».
func plural(n int, one, few, many string) string {
	word := many
	switch {
	case n%100 >= 11 && n%100 <= 14:
	case n%10 == 1:
		word = one
	case n%10 >= 2 && n%10 <= 4:
		word = few
	}
	return fmt.Sprintf("%d %s", n, word)
}

// addPlaceScreen — перед оплатой: может быть, платить не нужно или нельзя.
func (a *App) addPlaceScreen(v *devices.View) screen {
	var sb strings.Builder
	s := screen{mode: "HTML"}
	sb.WriteString("➕ <b>Добавить новое устройство</b>\n\n")
	switch v.AddRefusal {
	case devices.RefusalNoSubscription:
		fmt.Fprintf(&sb, "Места для устройств добавляются к платной подписке, а сейчас она не действует. В любой тариф уже входит %s.", countDevices(devices.Included))
		s.row(actionButton("💳 Выбрать тариф", kafkacontracts.TgActionBuy))
	case devices.RefusalTrial:
		fmt.Fprintf(&sb, "Сейчас у вас пробный период, в него входит %s. Места сверх этого добавляются к платной подписке.", countDevices(devices.Included))
		s.row(actionButton("💳 Выбрать тариф", kafkacontracts.TgActionBuy))
	case devices.RefusalGrace:
		sb.WriteString("Последнее продление подписки не прошло. Сначала оплатите её, а потом добавляйте место.")
		s.row(actionButton("💳 Выбрать тариф", kafkacontracts.TgActionBuy))
	case devices.RefusalMax:
		sb.WriteString("У вас уже наибольшее число мест. Чтобы подключить новое устройство, отключите одно из прежних.")
	case devices.RefusalOff:
		sb.WriteString("Число устройств сейчас не ограничено: подключайте новое без доплаты.")
		s.row(actionButton("📲 Подключить устройство", kafkacontracts.TgActionConnect))
	default:
		if free := v.Free(); free > 0 {
			fmt.Fprintf(&sb, "У вас есть свободные места: %d из %d. Новое устройство можно подключить прямо сейчас, доплачивать не нужно.\n\n", free, v.Limit)
			s.row(actionButton("📲 Подключить устройство", kafkacontracts.TgActionConnect))
		}
		if !v.Extend.Empty() {
			first, _ := placesUntil(v)
			fmt.Fprintf(&sb, "Места сверх тарифа кончаются раньше подписки — %s. Их можно продлить до %s за %s ₽.\n\n",
				first, formatDate(&v.Extend.Until), plans.RUB(v.Extend.Minor))
			s.row(dataButton("⏳ Продлить места — "+plans.RUB(v.Extend.Minor)+" ₽", "d:a:ext"))
		}
		fmt.Fprintf(&sb, "Ещё одно место — до конца подписки, %s: %s ₽.", formatDate(&v.Add.Until), plans.RUB(v.Add.Minor))
		s.row(dataButton("➕ Добавить место — "+plans.RUB(v.Add.Minor)+" ₽", "d:a:new"))
	}
	s.row(dataButton("‹ Назад", cbDevices))
	s.text = strings.TrimSpace(sb.String())
	return s
}

// dropPlaceScreen — уменьшить число мест.
func (a *App) dropPlaceScreen(v *devices.View, note string) screen {
	var sb strings.Builder
	s := screen{mode: "HTML"}
	sb.WriteString("➖ <b>Удалить устройство из подписки</b>\n\n")
	if note != "" {
		sb.WriteString(html.EscapeString(note) + "\n\n")
	}
	renewing, leaving := v.Renewing(), v.Leaving()
	if renewing == 0 && leaving == 0 {
		fmt.Fprintf(&sb, "Мест сверх тарифа у вас нет: %s входит в цену, и меньше она стать не может.\n\n"+
			"Нужно освободить место для другого устройства? Отключите одно из подключённых.", countDevices(devices.Included))
		s.row(dataButton("🔌 Отключить одно из устройств", "d:o"))
		s.row(dataButton("‹ Назад", cbDevices))
		s.text = sb.String()
		return s
	}
	fmt.Fprintf(&sb, "Мест сверх тарифа: %d.\n", len(v.Places))
	fmt.Fprintf(&sb, "Войдёт в следующую оплату: %d.\n\n", renewing)
	if renewing > 0 {
		fmt.Fprintf(&sb, "Каждое место — это %s. Удалите одно, и следующая оплата станет на столько же меньше. Уже оплаченный срок останется: до его конца ничего не отключится.\n\n"+
			"Если потом устройств окажется больше, чем мест, без доступа останется добавленное последним. Выбрать самому можно заранее — в «Отключить одно из устройств».",
			a.placePricing.Rate())
		s.row(dataButton("➖ Удалить одно место", "d:p:drop"))
	}
	if leaving > 0 {
		s.row(dataButton("↩️ Вернуть место", "d:p:keep"))
	}
	s.row(dataButton("‹ Назад", cbDevices))
	s.text = strings.TrimSpace(sb.String())
	return s
}

// disconnectScreen — кнопка на каждое подключённое устройство, в порядке
// добавления, а ниже — отключённые, которые можно вернуть.
func (a *App) disconnectScreen(v *devices.View, note string) screen {
	var sb strings.Builder
	s := screen{mode: "HTML"}
	sb.WriteString("🔌 <b>Отключить одно из устройств</b>\n\n")
	if note != "" {
		sb.WriteString(html.EscapeString(note) + "\n\n")
	}
	if len(v.Active) == 0 {
		sb.WriteString("Подключённых устройств нет.")
	} else {
		sb.WriteString("Нажмите на устройство: VPN на нём перестанет работать, а место освободится для другого. Цена подписки не изменится.\n\n")
		for i, d := range v.Active {
			if i == listedDevices {
				break
			}
			fmt.Fprintf(&sb, "%d. %s\n", i+1, deviceLine(d, v.Now))
		}
	}
	for i, d := range v.Active {
		s.row(dataButton(fmt.Sprintf("%d. %s", i+1, buttonName(d)), "d:o:"+strconv.FormatInt(d.ID, 10)))
	}
	if sharedInUse(v) {
		s.row(dataButton("Все устройства со старой ссылкой", "d:o:"+strconv.FormatInt(v.Shared.ID, 10)))
	}
	for i, d := range v.Blocked {
		if i == 5 {
			break
		}
		s.row(dataButton("↩️ Вернуть: "+buttonName(d), "d:b:"+strconv.FormatInt(d.ID, 10)))
	}
	s.row(dataButton("‹ Назад", cbDevices))
	s.text = strings.TrimSpace(sb.String())
	return s
}

// buttonName — подпись кнопки: модель, система и код, по которому различаются
// одинаковые телефоны.
func buttonName(d *devices.Device) string {
	name := []rune(d.Name())
	if len(name) > 28 {
		name = append(name[:27], '…')
	}
	if code := d.Code(); code != "" {
		return string(name) + " · " + code
	}
	return string(name)
}

// deviceChangedScreen — итог: что произошло и что делать дальше.
func deviceChangedScreen(v *devices.View, d *devices.Device) screen {
	s := screen{mode: "HTML"}
	name := html.EscapeString(d.Name())
	id := strconv.FormatInt(d.ID, 10)
	switch {
	case d.Status == devices.StatusActive:
		s.text = "✅ <b>" + name + "</b> снова в подписке.\n\nОткройте на нём приложение и обновите подписку: ключи новые, прежние больше не действуют."
		s.row(dataButton("🔌 Отключить снова", "d:o:"+id))
	case d.Shared():
		s.text = "✅ Старая ссылка отключена. Каждое ваше устройство займёт своё место, когда вы обновите в нём подписку."
		s.row(actionButton("📲 Подключить устройство", kafkacontracts.TgActionConnect))
	default:
		s.text = fmt.Sprintf("✅ <b>%s</b> отключён от подписки.\n\nСвободных мест: %d из %d. На освободившееся место можно подключить другое устройство.", name, v.Free(), v.Limit)
		s.row(actionButton("📲 Подключить другое устройство", kafkacontracts.TgActionConnect))
		s.row(dataButton("↩️ Вернуть "+buttonName(d), "d:b:"+id))
	}
	s.row(dataButton("‹ К устройствам", cbDevices))
	return s
}

// choosePlacePayment запоминает, что оплачивается место, и предлагает способы
// оплаты — те же, что у тарифа.
func (a *App) choosePlacePayment(ctx context.Context, chatID int64, state *ChatState, v *devices.View, what string) {
	now := time.Now().UTC()
	state.Step = StepPaymentMethod
	state.PendingPlan = what
	state.PendingPlanAt = &now
	if err := a.stateStore.Set(ctx, chatID, state); err != nil {
		log.Printf("[tg-bot] failed to save state: %v", err)
	}
	a.sendText(chatID, placePrompt(v, what), paymentMethodKeyboard())
}

func placePrompt(v *devices.View, what string) string {
	if what == pendingExtend {
		return fmt.Sprintf("Продление мест для устройств: %d — до %s, %s ₽.\n\nВыберите способ оплаты 👇",
			len(v.Extend.Charges), formatDate(&v.Extend.Until), plans.RUB(v.Extend.Minor))
	}
	return fmt.Sprintf("Ещё одно место для устройства — до %s, %s ₽.\nПосле оплаты к подписке можно будет подключить %s.\n\nВыберите способ оплаты 👇",
		formatDate(&v.Add.Until), plans.RUB(v.Add.Minor), countDevices(v.Limit+1))
}
