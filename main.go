// Korpus is a durable, schema-validated record store that runs as a Kor service.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/knoniewicz/kor/client"
	"github.com/knoniewicz/korpus/internal/config"
	"github.com/knoniewicz/korpus/internal/gateway"
	"github.com/knoniewicz/korpus/internal/service"
	"github.com/knoniewicz/korpus/internal/store"
)

func main() {
	cfg := config.Parse(os.Args[1:])

	s, err := store.Open(cfg.DB)
	if err != nil {
		log.Fatal(err)
	}
	defer s.Close()

	if len(cfg.Args) > 0 && cfg.Args[0] == "backup" {
		if len(cfg.Args) != 2 {
			log.Fatal("usage: korpus backup <dest>")
		}
		if err := s.Backup(cfg.Args[1]); err != nil {
			log.Fatal(err)
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.KorAddr != "" {
		c, err := client.Dial(cfg.KorAddr, "korpus")
		if err != nil {
			log.Fatal(err)
		}
		defer c.Close()
		if err := service.Serve(ctx, s, c); err != nil {
			log.Fatal(err)
		}
	}
	if cfg.HTTPAddr != "" {
		srv := &http.Server{Addr: cfg.HTTPAddr, Handler: gateway.New(s)}
		go func() { log.Fatal(srv.ListenAndServe()) }()
	}
	log.Printf("korpus up (db %s, %d types)", cfg.DB, len(s.Types()))
	<-ctx.Done()
}
