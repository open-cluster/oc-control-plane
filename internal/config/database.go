package config

import (
	"errors"
	"fmt"
	"strings"
)

// LoadDatabase reads configuration for commands that need only PostgreSQL.
func LoadDatabase(lookup func(string) (string, bool)) (string, error) {
	if file, _ := lookup("OC_CONFIG_FILE"); strings.TrimSpace(file) != "" {
		return "", errors.New("OC_CONFIG_FILE has been retired; set the equivalent OC_* environment variables before upgrading")
	}
	dsn, err := readSecretText(lookup, EnvDatabaseDSNFile)
	if err != nil {
		return "", err
	}
	if dsn == "" {
		return "", fmt.Errorf("%s or %s is required", EnvDatabaseDSN, EnvDatabaseDSNFile)
	}
	return dsn, nil
}
