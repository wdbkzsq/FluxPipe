package config

import "os"

type Config struct {
	APIAddr      string
	PostgresDSN  string
	MySQLDSN     string
	KafkaBrokers []string
}

func Load() Config {
	return Config{
		APIAddr:      env("API_ADDR", ":8080"),
		PostgresDSN:  env("POSTGRES_DSN", "postgres://fluxpipe:fluxpipe_dev@localhost:5432/fluxpipe?sslmode=disable"),
		MySQLDSN:     env("MYSQL_DSN", "fluxpipe:fluxpipe_dev@tcp(localhost:3308)/fluxpipe_target?parseTime=true"),
		KafkaBrokers: []string{env("KAFKA_BROKERS", "localhost:9092")},
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
