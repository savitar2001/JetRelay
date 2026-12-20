BEGIN;

CREATE TABLE tasks (
    id             text        PRIMARY KEY,
    submitted_from text,
    submitted_at   timestamptz NOT NULL
);

CREATE TABLE task_results (
    executor_session_id text          PRIMARY KEY,
    task_id             text          NOT NULL REFERENCES tasks (id),
    result              text          NOT NULL,
    total_cost_usd      numeric(12,6) NOT NULL,
    num_turns           integer       NOT NULL,
    permission_denials  jsonb         NOT NULL DEFAULT '[]'::jsonb,
    read_at             timestamptz,
    completed_at        timestamptz   NOT NULL
);

CREATE TABLE task_quarantines (
    id      text PRIMARY KEY,
    task_id text NOT NULL
);

CREATE INDEX tasks_submitted_from_idx ON tasks (submitted_from);
CREATE INDEX task_results_task_id_idx ON task_results (task_id);

COMMIT;