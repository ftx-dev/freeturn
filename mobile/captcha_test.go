package mobile

import (
	"context"
	"testing"
	"time"
)

func TestCaptchaByHuman(t *testing.T) {
	ch := map[string]any{"redirect_uri": "https://id.vk.ru/not_robot_captcha?session_token=x"}
	go func() {
		for i := 0; i < 100; i++ {
			captcha.mu.Lock()
			open := captcha.ch != nil
			captcha.mu.Unlock()
			if open {
				SubmitCaptcha(" tok ")
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	if tok, err := solveCaptchaByHuman(context.Background(), ch); err != nil || tok != "tok" {
		t.Fatalf("got %q %v", tok, err)
	}
	if _, err := solveCaptchaByHuman(context.Background(), map[string]any{"redirect_uri": "https://evil.example/x"}); err == nil {
		t.Fatal("чужая страница не показывается")
	}
}
