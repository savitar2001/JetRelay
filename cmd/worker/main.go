package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"app/internal/agent"
	"app/internal/config"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	missionStreamName = "MISSION"
	missionWorkerName = "MISSION_WORKER"

	retryDelay = time.Second
)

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

	setupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := js.Stream(setupCtx, missionStreamName)
	if err != nil {
		log.Fatal("get MISSION stream: ", err)
	}

	consumer, err := stream.Consumer(setupCtx, missionWorkerName)
	if err != nil {
		log.Fatal("get MISSION_WORKER consumer: ", err)
	}

	shutdownCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	slog.Info("MISSION worker started", "consumer", missionWorkerName)

	// 一次只領一則，處理完才領下一則。不要改用 Consume 或 Messages：兩者會預先領取訊息，
	// 排隊中的訊息沒有 heartbeat，超過 AckWait 就會重送，造成重複執行與誤入 DLQ；
	// 即使設定 PullMaxMessages(1)，NATS 重新連線後仍會多領一則。
	for shutdownCtx.Err() == nil {
		msg, err := consumer.Next(jetstream.FetchContext(shutdownCtx))
		if shutdownCtx.Err() != nil {
			break
		}

		if errors.Is(err, nats.ErrTimeout) {
			continue // 目前沒有任務
		}

		if err != nil {
			if nc.IsClosed() {
				log.Fatal("get next mission: ", err)
			}

			slog.Warn("get next mission; retrying", "error", err)
			select {
			case <-shutdownCtx.Done():
			case <-time.After(retryDelay):
			}
			continue
		}

		handleMission(shutdownCtx, msg, natsConfig.MissionConsumer.AckWait/2, js)
	}

	slog.Info("MISSION worker stopped")
}

func handleMission(ctx context.Context, msg jetstream.Msg, heartbeat time.Duration, js jetstream.JetStream) {
	if err := agent.Process(ctx, msg, heartbeat, js); err != nil {
		slog.Error(
			"process mission failed; message remains unacknowledged",
			"error", err,
			"subject", msg.Subject(),
		)

		return
	}

	if err := msg.Ack(); err != nil {
		slog.Error(
			"ack mission message",
			"error", err,
			"subject", msg.Subject(),
		)

		return
	}

	slog.Info(
		"mission processed and acknowledged",
		"subject", msg.Subject(),
	)
}
