package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"app/internal/config"
	"app/internal/store"
	"app/internal/task"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	missionResultStreamName    = "MISSION_RESULT"
	missionResultCollectorName = "MISSION_RESULT_COLLECTOR"

	missionDLQStreamName   = "MISSION_DLQ"
	missionDLQRecorderName = "MISSION_DLQ_RECORDER"

	missionStreamName       = "MISSION"
	missionTaskRecorderName = "MISSION_TASK_RECORDER"
	missionTaskSubject      = "mission.created.*"

	operationTimeout = 10 * time.Second
)

func main() {
	natsConfig, err := config.LoadNATS()
	if err != nil {
		log.Fatal("load NATS config: ", err)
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

	setupCtx, cancelSetup := context.WithTimeout(
		context.Background(),
		operationTimeout,
	)
	defer cancelSetup()

	resultStream, err := js.Stream(
		setupCtx,
		missionResultStreamName,
	)
	if err != nil {
		log.Fatal("get result stream: ", err)
	}

	collector, err := resultStream.CreateOrUpdateConsumer(
		setupCtx,
		jetstream.ConsumerConfig{
			Durable:       missionResultCollectorName,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			AckPolicy:     jetstream.AckExplicitPolicy,
		},
	)

	if err != nil {
		log.Fatal("create or update result collector consumer: ", err)
	}

	dlqStream, err := js.Stream(setupCtx, missionDLQStreamName)
	if err != nil {
		log.Fatal("get DLQ stream: ", err)
	}

	dlqRecorder, err := dlqStream.CreateOrUpdateConsumer(
		setupCtx,
		jetstream.ConsumerConfig{
			Durable:       missionDLQRecorderName,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			AckPolicy:     jetstream.AckExplicitPolicy,
		},
	)
	if err != nil {
		log.Fatal("create or update DLQ recorder consumer: ", err)
	}

	missionStream, err := js.Stream(setupCtx, missionStreamName)
	if err != nil {
		log.Fatal("get mission stream: ", err)
	}

	taskRecorder, err := missionStream.CreateOrUpdateConsumer(
		setupCtx,
		jetstream.ConsumerConfig{
			Durable:       missionTaskRecorderName,
			FilterSubject: missionTaskSubject,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			AckPolicy:     jetstream.AckExplicitPolicy,
		},
	)
	if err != nil {
		log.Fatal("create or update task recorder consumer: ", err)
	}

	databaseURL, err := config.LoadDB()
	if err != nil {
		log.Fatal("load DB config: ", err)
	}

	pool, err := pgxpool.New(setupCtx, databaseURL)
	if err != nil {
		log.Fatal("create database pool: ", err)
	}

	defer pool.Close()

	if err := pool.Ping(setupCtx); err != nil {
		log.Fatal("ping database: ", err)
	}

	consumerCtx, err := collector.Consume(func(resultMsg jetstream.Msg) {
		if err := resultMessage(pool, resultMsg); err != nil {
			slog.Error("record result failed", "error", err, "subject", resultMsg.Subject())
			return
		}

		ackCtx, cancelAck := context.WithTimeout(context.Background(), operationTimeout)
		defer cancelAck()

		if err := resultMsg.DoubleAck(ackCtx); err != nil {
			slog.Error("ack result message", "error", err)
			return
		}

		slog.Info("result recorded", "subject", resultMsg.Subject())
	})

	if err != nil {
		log.Fatal("start result collector consumer: ", err)
	}
	defer consumerCtx.Stop()

	dlqConsumerCtx, err := dlqRecorder.Consume(func(dlqMsg jetstream.Msg) {
		if err := quarantineMessage(pool, dlqMsg); err != nil {
			slog.Error("record quarantine failed", "error", err, "subject", dlqMsg.Subject())
			return
		}

		ackCtx, cancelAck := context.WithTimeout(context.Background(), operationTimeout)
		defer cancelAck()

		if err := dlqMsg.DoubleAck(ackCtx); err != nil {
			slog.Error("ack DLQ message", "error", err, "subject", dlqMsg.Subject())
			return
		}

		slog.Info("quarantine recorded", "subject", dlqMsg.Subject())
	})
	if err != nil {
		log.Fatal("start DLQ recorder consumer: ", err)
	}
	defer dlqConsumerCtx.Stop()

	taskConsumerCtx, err := taskRecorder.Consume(func(taskMsg jetstream.Msg) {
		if err := taskMessage(pool, taskMsg); err != nil {
			slog.Error("record task failed", "error", err, "subject", taskMsg.Subject())
			return
		}

		ackCtx, cancelAck := context.WithTimeout(context.Background(), operationTimeout)
		defer cancelAck()

		if err := taskMsg.DoubleAck(ackCtx); err != nil {
			slog.Error("ack task message", "error", err, "subject", taskMsg.Subject())
			return
		}

		slog.Info("task recorded", "subject", taskMsg.Subject())
	})
	if err != nil {
		log.Fatal("start task recorder consumer: ", err)
	}
	defer taskConsumerCtx.Stop()

	shutdownCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	slog.Info(
		"recorder started",
		"result_stream", missionResultStreamName,
		"consumer", missionResultCollectorName,
		"dlq_stream", missionDLQStreamName,
		"dlq_consumer", missionDLQRecorderName,
		"task_stream", missionStreamName,
		"task_consumer", missionTaskRecorderName,
	)

	<-shutdownCtx.Done()

	slog.Info("recorder stopped")

}

func resultMessage(
	pool *pgxpool.Pool,
	resultMsg jetstream.Msg,
) error {
	var result task.ResultMessage

	if err := json.Unmarshal(resultMsg.Data(), &result); err != nil {
		if termErr := resultMsg.Term(); termErr != nil {
			slog.Error("terminate result message", "error", termErr, "subject", resultMsg.Subject())
		}
		return fmt.Errorf("decode result: %w", err)
	}

	if result.TaskID == "" || result.ExecutorSessionID == "" {
		if termErr := resultMsg.Term(); termErr != nil {
			slog.Error("terminate result message", "error", termErr, "subject", resultMsg.Subject())
		}
		return errors.New("task_id and executor_session_id are required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()

	if err := store.SaveResult(ctx, pool, result); err != nil {
		return err
	}

	slog.Info("result saved", "task_id", result.TaskID)

	return nil
}

func quarantineMessage(
	pool *pgxpool.Pool,
	dlqMsg jetstream.Msg,
) error {
	quarantineID, taskID, err := decodeQuarantine(dlqMsg.Data())
	if err != nil {
		// 內容不會因為重送而變好，直接終止；原文仍保存在 MISSION_DLQ
		if termErr := dlqMsg.Term(); termErr != nil {
			slog.Error("terminate DLQ message", "error", termErr, "subject", dlqMsg.Subject())
		}
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()

	if err := store.SaveQuarantine(ctx, pool, quarantineID, taskID); err != nil {
		return err
	}

	slog.Info("quarantine saved", "quarantine_id", quarantineID, "task_id", taskID)

	return nil
}

func decodeQuarantine(data []byte) (quarantineID, taskID string, err error) {
	var envelope task.QuarantinedMessage
	if err := json.Unmarshal(data, &envelope); err != nil {
		return "", "", fmt.Errorf("decode DLQ envelope: %w", err)
	}

	if envelope.QuarantineID == "" {
		return "", "", errors.New("quarantine_id is required")
	}

	payload, err := base64.StdEncoding.DecodeString(envelope.PayloadBase64)
	if err != nil {
		return "", "", fmt.Errorf("decode payload of %s: %w", envelope.QuarantineID, err)
	}

	// 只取 task_id：其他欄位格式錯誤時，仍然能記錄是哪個任務被隔離
	var original struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(payload, &original); err != nil {
		return "", "", fmt.Errorf("decode original task of %s: %w", envelope.QuarantineID, err)
	}

	if original.TaskID == "" {
		return "", "", fmt.Errorf("%s has no task_id", envelope.QuarantineID)
	}

	return envelope.QuarantineID, original.TaskID, nil
}

func taskMessage(
	pool *pgxpool.Pool,
	taskMsg jetstream.Msg,
) error {
	taskID, submittedFrom, err := decodeTask(taskMsg.Data())
	if err != nil {
		// 內容不會因為重送而變好，直接終止；原文仍保存在 MISSION
		if termErr := taskMsg.Term(); termErr != nil {
			slog.Error("terminate task message", "error", termErr, "subject", taskMsg.Subject())
		}
		return err
	}

	meta, err := taskMsg.Metadata()
	if err != nil {
		return fmt.Errorf("read metadata of task %s: %w", taskID, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()

	if err := store.SaveTask(ctx, pool, taskID, submittedFrom, meta.Timestamp); err != nil {
		return err
	}

	slog.Info("task saved", "task_id", taskID, "subject", taskMsg.Subject())

	return nil
}

func decodeTask(data []byte) (taskID, submittedFrom string, err error) {
	// 只取需要的欄位：其他欄位格式錯誤時，仍然能記錄任務已送出
	var submitted struct {
		TaskID        string `json:"task_id"`
		SubmittedFrom string `json:"submitted_from"`
	}
	if err := json.Unmarshal(data, &submitted); err != nil {
		return "", "", fmt.Errorf("decode task: %w", err)
	}

	if submitted.TaskID == "" {
		return "", "", errors.New("task_id is required")
	}

	return submitted.TaskID, submitted.SubmittedFrom, nil
}
