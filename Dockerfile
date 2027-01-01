FROM golang:1.26.5 AS base

WORKDIR /usr/src/app

COPY go.mod go.sum ./
RUN go mod download

FROM base AS dev

RUN curl -fsSL https://claude.ai/install.sh | bash

ENV PATH="/root/.local/bin:${PATH}"

FROM base AS build

COPY . .

RUN go build -o /output/cmd/ ./cmd/...

FROM debian:trixie-slim AS prod

RUN apt-get update && \
    apt-get install -y curl ca-certificates

RUN useradd -m -s /bin/false -u 10001 app

USER 10001

RUN curl -fsSL https://claude.ai/install.sh | bash -s 2.1.358

COPY --from=build /output/cmd /usr/local/bin

COPY --from=migrate/migrate:v4.18.1 /usr/local/bin/migrate /usr/local/bin/migrate

COPY migrations /usr/local/migrations

ENV PATH="/home/app/.local/bin:${PATH}"

ENV DISABLE_AUTOUPDATER=1