// Package config reads Korpus settings from flags and the environment.
package config

import (
	"flag"
	"fmt"
	"os"
)

type Config struct {
	DB       string // SQLite file
	KorAddr  string // Kor daemon address, empty to disable
	HTTPAddr string // HTTP gateway address, empty to disable
	Args     []string
}

// Parse reads flags (defaulting to KORPUS_* env vars) from args.
func Parse(args []string) *Config {
	cfg := &Config{}
	fs := flag.NewFlagSet("korpus", flag.ExitOnError)
	fs.StringVar(&cfg.DB, "db", env("KORPUS_DB", "korpus.db"), "SQLite file (KORPUS_DB)")
	fs.StringVar(&cfg.KorAddr, "kor", env("KORPUS_KOR", "127.0.0.1:4730"), "Kor daemon address, empty to disable (KORPUS_KOR)")
	fs.StringVar(&cfg.HTTPAddr, "http", env("KORPUS_HTTP", "127.0.0.1:8897"), "HTTP gateway address, empty to disable (KORPUS_HTTP)")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: korpus [flags]           run the service\n       korpus [flags] backup <dest>  consistent copy of the database")
		fs.PrintDefaults()
	}
	fs.Parse(args)
	cfg.Args = fs.Args()
	return cfg
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
