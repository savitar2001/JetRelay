package config

import (
	"errors"
	"os"
	"strings"
)

func LoadDB() (string, error) {
	databaseURL, exist := os.LookupEnv("DATABASE_URL")
	if !exist || strings.TrimSpace(databaseURL) == "" {
		return "", errors.New("DATABASE_URL is required")
	}

	return databaseURL, nil
}
