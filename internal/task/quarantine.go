package task

import "time"

type QuarantinedMessage struct {
	QuarantineID string    `json:"quarantine_id"`
	QuarantineAt time.Time `json:"quarantine_at"`

	Source QuarantinedSource `json:"source"`

	PayloadBase64 string `json:"payload_base64"`
}

type QuarantinedSource struct {
	Stream      string              `json:"stream"`
	Consumer    string              `json:"consumer"`
	Subject     string              `json:"subject"`
	StreamSeq   uint64              `json:"stream_seq"`
	Deliveries  uint64              `json:"deliveries"`
	PublishedAt time.Time           `json:"published_at"`
	FailedAt    time.Time           `json:"failed_at"`
	Headers     map[string][]string `json:"header,omitempty"`
}
