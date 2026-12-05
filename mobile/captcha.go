package mobile

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Капча VK (гости VK WorkSpace) решается человеком: ядро отдаёт хосту страницу VK
// (EventSink.OnCaptcha), хост показывает её и возвращает токен через SubmitCaptcha.
// Автоматического решения нет.

const captchaWait = 3 * time.Minute

var captcha struct {
	mu sync.Mutex
	ch chan string // ждёт токен текущей капчи; nil - капчи нет
}

// SubmitCaptcha передаёт токен подтверждения (success_token со страницы VK).
func SubmitCaptcha(token string) { deliverCaptcha(strings.TrimSpace(token)) }

// CancelCaptcha - пользователь закрыл страницу капчи.
func CancelCaptcha() { deliverCaptcha("") }

func deliverCaptcha(token string) {
	captcha.mu.Lock()
	ch := captcha.ch
	captcha.mu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- token:
	default:
	}
}

// solveCaptchaByHuman - provider.CaptchaSolver для мобильного хоста.
func solveCaptchaByHuman(ctx context.Context, challenge map[string]any) (string, error) {
	raw, _ := challenge["redirect_uri"].(string)
	if !isVKCaptchaURL(raw) {
		return "", errors.New("капча VK без страницы для решения")
	}
	ch := make(chan string, 1)
	captcha.mu.Lock()
	if captcha.ch != nil {
		captcha.mu.Unlock()
		return "", errors.New("капча VK уже открыта")
	}
	captcha.ch = ch
	captcha.mu.Unlock()
	defer func() {
		captcha.mu.Lock()
		captcha.ch = nil
		captcha.mu.Unlock()
		emitCaptcha("", true) // скрыть страницу
	}()
	emitCaptcha(raw, true)
	t := time.NewTimer(captchaWait)
	defer t.Stop()
	select {
	case token := <-ch:
		if token == "" {
			return "", errors.New("капча VK не решена")
		}
		return token, nil
	case <-t.C:
		return "", errors.New("капча VK: время ожидания истекло")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// isVKCaptchaURL: показываем только https-страницу сервисов VK.
func isVKCaptchaURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, d := range []string{"vk.com", "vk.ru", "myteam.mail.ru", "vkteams.com"} {
		if host == d || strings.HasSuffix(host, "."+d) {
			return true
		}
	}
	return false
}
