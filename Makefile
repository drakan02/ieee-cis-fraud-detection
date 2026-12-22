SHELL := /bin/sh
.SHELLFLAGS := -eu -c
.DEFAULT_GOAL := help

RUN_ID ?= live-001
REPLAY_SPEED ?= 1000
REVIEW_K ?= 100
CSV_FILE ?= data/raw/ieee_cis/test_transaction.csv
IDENTITY_CSV ?=
REVIEW_LABELS ?=
export RUN_ID REPLAY_SPEED REVIEW_K CSV_FILE IDENTITY_CSV REVIEW_LABELS

P3_PYTHON ?= .venv/bin/python
export P3_PYTHON
OPS := $(P3_PYTHON) -B -m p3.live_ops
MAVEN ?= mvn

.PHONY: help test docker build-image infra-up build-job submit-job port-forward refresh-scorer monitor view-saved replay pause resume report clear-data reset live reset-live

help:
	@printf '%s\n' \
	  'make help                     Liệt kê các lệnh Make' \
	  'make test                     Chạy bộ kiểm tra Python' \
	  'make docker                   Kiểm tra Docker daemon và Compose' \
	  'make build-image              Build image chấm điểm' \
	  'make infra-up                 Khởi động Kafka, scorer, Cassandra và Flink Session Cluster' \
	  'make build-job                Build JAR Flink' \
	  'make submit-job               Submit hoặc thay job Fraud Detection Pipeline' \
	  'make port-forward             Mở cổng localhost và dashboard' \
	  'make refresh-scorer           Nạp lại bundle đang chọn vào scorer' \
	  'make replay                   Phát CSV theo nhịp timestamp' \
	  'make pause                    Tạm dừng producer' \
	  'make resume                   Tiếp tục producer' \
	  'make monitor                  Khởi động lại dashboard consumer' \
	  'make view-saved               Mở dashboard phiên đã lưu ở chế độ chỉ đọc' \
	  'make report                   In báo cáo phiên hoàn tất' \
	  'make clear-data               Xóa dữ liệu demo, giữ hạ tầng hoạt động' \
	  'make live                     Chạy từ build đến replay' \
	  'make reset                    Dừng và xóa dữ liệu mô phỏng cùng volumes' \
	  'make reset-live               Alias của make reset'

docker build-image infra-up submit-job port-forward refresh-scorer monitor view-saved replay pause resume report clear-data reset:
	@$(OPS) $@

build-job:
	$(MAVEN) -B -ntp -f streaming/pom.xml package

test:
	uv run --locked --extra training --extra live --extra scarff python -m unittest discover -s tests

.PHONY: check integration-bundles live-pilot check-dashboard check-parity check-scarff
check:
	$(P3_PYTHON) -B -m unittest discover -s tests
	$(MAVEN) -B -ntp -f streaming/pom.xml test
	for file in dashboard/*.js tests/*.mjs; do node --check "$$file"; done
	for file in streaming/run-*.sh; do bash -n "$$file"; done
	docker compose -f compose.live.yaml --profile '*' config -q
	S2_CLICKHOUSE_PASSWORD=fixture docker compose -f compose.s1.yaml -f compose.s2.yaml -f compose.s3.yaml config -q

integration-bundles:
	$(P3_PYTHON) -B -m unittest discover -s tests -p 'integration_*.py'
	$(P3_PYTHON) -B -m p3 bundle verify --bundle bundles/live-capacity-history-v2

check-dashboard:
	$(P3_PYTHON) -B -m tests.dashboard_smoke

check-parity:
	$(P3_PYTHON) -B -m p3.replay_parity

check-scarff:
	$(P3_PYTHON) -B -m unittest discover -s tests -p scarff_integration.py

live-pilot:
	$(P3_PYTHON) -B -m p3.live_benchmark

live:
	@$(MAKE) docker
	@$(MAKE) build-image
	@$(MAKE) infra-up
	@$(MAKE) build-job
	@$(MAKE) submit-job
	@$(MAKE) port-forward
	@$(MAKE) replay

reset-live: reset
