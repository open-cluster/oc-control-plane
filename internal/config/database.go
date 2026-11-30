package config

import "fmt"

// LoadDatabase reads configuration for commands that need only PostgreSQL.
func LoadDatabase(lookup func(string) (string, bool)) (string, error) {
	effective, err := effectiveLookup(lookup)
	if err != nil {
		return "", err
	}
	return databaseDSN(effective)
}

func databaseDSN(lookup func(string) (string, bool)) (string, error) {
	dsn, err := readSecretText(lookup, EnvDatabaseDSNFile)
	if err != nil {
		return "", err
	}
	if dsn == "" {
		return "", fmt.Errorf("%s or %s is required", EnvDatabaseDSN, EnvDatabaseDSNFile)
	}
	return dsn, nil
}
