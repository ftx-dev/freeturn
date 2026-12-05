package config

import (
	"reflect"
	"testing"
)

func TestLinksOfProvider(t *testing.T) {
	links := []string{"https://vk.com/call/join/a", "https://ok.ru/videochat/b", "https://telemost.yandex.ru/j/1", "code123"}
	if got := linksOfProvider(ProviderTelemost, links); !reflect.DeepEqual(got, []string{"https://telemost.yandex.ru/j/1", "code123"}) {
		t.Fatalf("telemost: %v", got)
	}
	if got := linksOfProvider(ProviderOK, links[:1]); !reflect.DeepEqual(got, links[:1]) {
		t.Fatalf("нет своих - берём первую: %v", got)
	}
}
