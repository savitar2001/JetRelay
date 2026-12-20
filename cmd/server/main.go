package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"app/internal/config"
	appmcp "app/internal/mcp"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const operationTimeout = 10 * time.Second

func main() {
	natsConfig, err := config.LoadNATS()
	if err != nil {
		log.Fatal("load NATS config", err)
	}

	nc, err := nats.Connect(natsConfig.URL)

	if err != nil {
		log.Fatal("connect to NATS fail", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal("create JetStream client: ", err)
	}

	databaseURL, err := config.LoadDB()
	if err != nil {
		log.Fatal("load DB config: ", err)
	}

	setupCtx, cancelSetup := context.WithTimeout(
		context.Background(),
		operationTimeout,
	)
	defer cancelSetup()

	pool, err := pgxpool.New(setupCtx, databaseURL)
	if err != nil {
		log.Fatal("create database pool: ", err)
	}

	defer pool.Close()

	if err := pool.Ping(setupCtx); err != nil {
		log.Fatal("ping database: ", err)
	}

	mcpServer := appmcp.NewServer()

	appmcp.RegisterTools(mcpServer, js, pool) // 註冊mcp工具

	mux := http.NewServeMux() // 分派路由器
	mux.Handle("/mcp", appmcp.NewHTTPHandler(mcpServer))

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	log.Println("MCP HTTP server listening on :8080")
	log.Fatal(server.ListenAndServe())
}
