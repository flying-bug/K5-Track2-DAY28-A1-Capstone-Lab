#!/bin/bash
# Chỉ chạy khi volume rỗng (cơ chế docker-entrypoint-initdb.d). Đổi schema về sau = migration hoặc xóa volume.
set -euo pipefail

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -v cdc_pw="$CDC_PASSWORD" -v ingest_pw="$INGEST_DB_PASSWORD" -v app_pw="$APP_DB_PASSWORD" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" -v litellm_pw="$LITELLM_DB_PASSWORD" \
  -v langfuse_pw="$LANGFUSE_DB_PASSWORD" -v agent_pw="$AGENT_DB_PASSWORD" <<'SQL'
-- Vai trò tối thiểu quyền
CREATE ROLE cdc         LOGIN REPLICATION PASSWORD :'cdc_pw';
CREATE ROLE ingest      LOGIN PASSWORD :'ingest_pw';
CREATE ROLE agent_app   LOGIN PASSWORD :'app_pw';
CREATE ROLE airflow     LOGIN PASSWORD :'airflow_pw';
CREATE ROLE litellm     LOGIN PASSWORD :'litellm_pw';
CREATE ROLE langfuse    LOGIN PASSWORD :'langfuse_pw';
CREATE ROLE agent_state LOGIN PASSWORD :'agent_pw';

CREATE DATABASE airflow  OWNER airflow;
CREATE DATABASE litellm  OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent    OWNER agent_state;

-- DB capstone: nguồn CRM/ERP + serving
REVOKE ALL ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;

CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving;

CREATE TABLE crm.accounts (
  id           text PRIMARY KEY CHECK (id ~ '^C-[0-9]+$'),
  display_name text NOT NULL,
  region       text NOT NULL,
  segment      text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
  status       text NOT NULL CHECK (status IN ('active','paused','pending')),
  -- không CHECK trần theo phân khúc ở nguồn: contract của pipeline phải bắt được dòng vượt trần
  credit_vnd   bigint NOT NULL CHECK (credit_vnd >= 0),
  updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.orders (
  id         text PRIMARY KEY CHECK (id ~ '^O-[0-9]+$'),
  account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
  status     text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.orders(account_id);

CREATE SEQUENCE erp.credit_request_seq START 1;
CREATE TABLE erp.credit_requests (
  id              text PRIMARY KEY DEFAULT 'R-' || nextval('erp.credit_request_seq'),
  account_id      text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  requested_vnd   bigint NOT NULL CHECK (requested_vnd > 0),
  reason          text NOT NULL,
  status          text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
  idempotency_key text NOT NULL UNIQUE,
  requested_by    text,
  approved_by     text,
  updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.credit_requests(account_id);

-- Bảng phục vụ (pipeline publish ghi vào, agent đọc)
CREATE TABLE serving.account_features (
  account_id          text PRIMARY KEY,
  display_name        text,
  region              text,
  segment             text,
  credit_vnd          bigint,
  confirmed_orders    integer,
  confirmed_total_vnd bigint,
  open_requests       integer,
  gold_version        bigint,
  published_at        timestamptz
);

-- CDC: publication tạo sẵn (Debezium dùng publication.autocreate.mode=disabled)
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;

-- Quyền
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

GRANT USAGE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO ingest;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO ingest;

GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;            -- chỉ INSERT, không UPDATE/DELETE
GRANT USAGE ON SEQUENCE erp.credit_request_seq TO agent_app;
SQL

# DB agent: checkpoint LangGraph; schema public thuộc agent_state
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d agent -c "ALTER SCHEMA public OWNER TO agent_state;"
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d litellm -c "ALTER SCHEMA public OWNER TO litellm;"
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d airflow -c "ALTER SCHEMA public OWNER TO airflow;"
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d langfuse -c "ALTER SCHEMA public OWNER TO langfuse;"
echo "init: roles, databases, schemas, publication OK"
