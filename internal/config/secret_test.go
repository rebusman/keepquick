package config_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"keepquick/internal/config"
)

func TestSecret(t *testing.T) {
	secret := config.Secret("never-print-this")
	if secret.Value() != "never-print-this" {
		t.Fatal("Value did not return credential")
	}
	text, err := secret.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(secret)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).InfoContext(t.Context(), "secret", "value", secret)
	for _, value := range []string{
		secret.String(), secret.GoString(), fmt.Sprintf("%v", secret),
		fmt.Sprintf("%+v", secret), fmt.Sprintf("%#v", secret),
		string(text), string(encoded), logs.String(), secret.LogValue().String(),
	} {
		if strings.Contains(value, secret.Value()) || !strings.Contains(value, "***") {
			t.Errorf("unmasked output: %q", value)
		}
	}
}

func TestConfigurationMasksSecrets(t *testing.T) {
	const credential = "private-config-credential"
	bots := config.Bots{
		TelegramToken: credential, VKToken: credential, VKSecret: credential,
		VKConfirmation: credential, DatabaseURL: credential,
	}
	providers := config.Providers{YandexKey: credential, LLMKey: credential}
	for _, value := range []any{bots, providers} {
		for _, format := range []string{"%v", "%+v", "%#v"} {
			if strings.Contains(fmt.Sprintf(format, value), credential) {
				t.Fatal("configuration formatting disclosed a credential")
			}
		}
		encoded, err := json.Marshal(value)
		if err != nil || strings.Contains(string(encoded), credential) {
			t.Fatalf("configuration serialization: %s, %v", encoded, err)
		}
	}
}
