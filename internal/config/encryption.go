package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

const (
	sealingKeyLength      = 32
	defaultSealingKeyPath = "/run/opencluster/credentials/sealing-key"
)

func sealingKey(lookup func(string) (string, bool), defaultPath string) ([]byte, error) {
	raw, err := readSecret(lookup, EnvSealingKeyFile)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		raw, err = os.ReadFile(defaultPath)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, errors.New("credential encryption key file cannot be read")
		}
	}
	trimmed := strings.TrimSpace(string(raw))
	if decoded, decodeErr := base64.StdEncoding.DecodeString(trimmed); decodeErr == nil &&
		len(decoded) == sealingKeyLength {
		return decoded, nil
	}
	if len(raw) == sealingKeyLength {
		return raw, nil
	}
	return nil, fmt.Errorf("%s or %s: the key must be %d bytes, raw or base64-encoded",
		EnvSealingKey, EnvSealingKeyFile, sealingKeyLength)
}
