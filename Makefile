# Radar Voos BR — atalhos do dia a dia.
#
# Por padrão os comandos de pipeline rodam dentro do container do Airflow.
# Use LOCAL=1 para rodar no Python da máquina (ex.: make run-month ANO=2024 MES=01 LOCAL=1).

COMPOSE ?= docker compose
PYTHON ?= python
SERVICO ?= airflow-scheduler

ifeq ($(LOCAL),1)
RUN := $(PYTHON)
else
RUN := $(COMPOSE) exec -T $(SERVICO) python
endif

ANO ?=
MES ?=
INICIO ?=
FIM ?=

.PHONY: help setup up down logs ps run-month backfill dag-backfill test lint format graficos clean-data

help: ## Lista os comandos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

setup: ## Instala o projeto e as dependências de dev no Python local
	$(PYTHON) -m pip install -e ".[analise,dev]"

.env:
	cp .env.example .env
	@if [ "$$(uname)" = "Linux" ]; then sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env; fi

up: .env ## Sobe Postgres + Airflow (com Spark/Delta) em segundo plano
	mkdir -p data
	$(COMPOSE) up -d --build
	@echo "Airflow em http://localhost:8080 (DAG: radar_voos_mensal)"

down: ## Derruba o ambiente (mantém os dados em ./data)
	$(COMPOSE) down

logs: ## Acompanha os logs do Airflow
	$(COMPOSE) logs -f airflow-scheduler airflow-apiserver

ps: ## Status dos containers
	$(COMPOSE) ps

run-month: ## Pipeline completo de um mês: make run-month ANO=2024 MES=01
	@test -n "$(ANO)" -a -n "$(MES)" || (echo "Uso: make run-month ANO=2024 MES=01" && exit 1)
	$(RUN) -m radar_voos.pipeline run-month --ano $(ANO) --mes $(MES)

backfill: ## Vários meses em sequência: make backfill INICIO=2023-01 FIM=2024-12
	@test -n "$(INICIO)" -a -n "$(FIM)" || (echo "Uso: make backfill INICIO=2023-01 FIM=2024-12" && exit 1)
	$(RUN) -m radar_voos.pipeline backfill --inicio $(INICIO) --fim $(FIM)

dag-backfill: ## Backfill pelo Airflow (aparece na UI): make dag-backfill INICIO=2023-01 FIM=2024-12
	@test -n "$(INICIO)" -a -n "$(FIM)" || (echo "Uso: make dag-backfill INICIO=2023-01 FIM=2024-12" && exit 1)
	$(COMPOSE) exec -T $(SERVICO) airflow dags unpause radar_voos_mensal
	@# --to-date é exclusivo do fim do intervalo: usa o 1º dia do mês seguinte a FIM.
	$(COMPOSE) exec -T $(SERVICO) bash -c 'airflow backfill create --dag-id radar_voos_mensal \
		--from-date $(INICIO)-01 --to-date "$$(date -d "$(FIM)-01 +1 month" +%F)"' 

test: ## Lint + testes (sem internet, usa tests/fixtures)
	$(RUN) -m ruff check .
	$(RUN) -m ruff format --check .
	$(RUN) -m pytest

lint: ## Apenas o lint
	$(RUN) -m ruff check .

format: ## Formata o código
	$(RUN) -m ruff format .
	$(RUN) -m ruff check --fix .

graficos: ## Gera os gráficos do README a partir da camada gold
	$(RUN) analysis/gerar_graficos.py

clean-data: ## Apaga data/ (landing, lake e relatórios)
	rm -rf data
