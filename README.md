# Radar Voos BR ✈️

Lakehouse com todos os voos regulares do Brasil a partir dos dados abertos da ANAC (VRA, Voo Regular Ativo).
O pipeline baixa os CSVs mensais, padroniza layouts que mudaram ao longo dos anos e publica tabelas Delta com pontualidade, atrasos e cancelamentos por companhia, aeroporto, rota e horário.
Serve para responder com dados perguntas como "qual companhia é mais pontual?" ou "qual horário evitar?", e como exemplo de um pipeline de dados reprocessável, testado e orquestrado.

![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF) ![Python](https://img.shields.io/badge/python-3.11-3776AB) ![Spark](https://img.shields.io/badge/Spark-4.2-E25A1C) ![Delta](https://img.shields.io/badge/Delta%20Lake-4.4-00ADD4) ![Airflow](https://img.shields.io/badge/Airflow-3.4-017CEE)

## Arquitetura

```mermaid
flowchart LR
    ANAC[("ANAC / SIROS<br/>VRA_AAAA_MM.csv")] -->|HTTP + retry<br/>tamanho + SHA-256| L["Landing<br/>data/landing/ano=/mes=<br/>+ _manifesto.json"]
    L -->|detecta layout,<br/>encoding e separador| B["Bronze (Delta)<br/>dados crus + linhagem<br/>particionado ano/mes"]
    B -->|schema padrão<br/>tipagem + regras| S["Silver (Delta)<br/>voos<br/>MERGE por id_voo"]
    B -.->|registros inválidos<br/>e duplicados| Q["Quarentena (Delta)<br/>motivo_rejeicao"]
    S --> D["Dimensões<br/>dim_aeroporto<br/>dim_companhia"]
    S --> G["Gold (Delta)<br/>pontualidade · aeroportos<br/>rotas · hora/dia · justificativas"]
    D --> G
    G --> A["analysis/<br/>gráficos PNG"]
    S -. checagens .-> QA["Qualidade<br/>JSON + tabela Delta"]
    G -. checagens .-> QA
    subgraph Airflow["Airflow: DAG radar_voos_mensal"]
      direction LR
      t0[resolver_mes] --> t1[aguardar_publicacao] --> t2[baixar] --> t3[bronze] --> t4[silver] --> t5[checar_silver] --> t6[gold] --> t7[checar_gold]
    end
```

## A fonte de dados (validada com arquivos reais)

Antes de escrever o parser, baixei e inspecionei arquivos de vários anos (2005, 2010, 2015, 2018, 2019, 2020 a 2026) nos dois endereços públicos da ANAC:

| Layout | Onde aparece | Separador / encoding | Particularidades |
|---|---|---|---|
| `siros_v1` | SIROS, 2010 a 2020 | `;` · UTF-8 · LF | 20 colunas; `Referência` em `yyyy-MM-dd` |
| `siros_v2` | SIROS, 2021 em diante | `;` · UTF-8 · CRLF | + coluna `Codeshare`; `Referência` em `dd/MM/yyyy HH:mm:ss` |
| `basico` | SIROS 2000 a 2009 e portal de dados abertos | `,` · ISO-8859-1 (SIROS) ou `;` · UTF-8 com BOM e aspas (portal) | 12 colunas, sem nome de companhia/aeroporto; no portal há uma linha extra `Atualizado em: ...` antes do cabeçalho e datas em `yyyy-MM-dd HH:mm:ss` |

* URL usada pelo pipeline: `https://siros.anac.gov.br/siros/registros/diversos/vra/{ano}/VRA_{ano}_{mes:02d}.csv` (antes de 2010: `VRA_{ano}{mes}.csv`). Ela traz descrição de aeroportos e companhias e a justificativa por extenso, o que alimenta as dimensões.
* Datas e horas: `dd/MM/yyyy HH:mm` no SIROS, `yyyy-MM-dd HH:mm:ss` no portal.
* O layout é detectado pelo cabeçalho (não pelo ano) em [`layouts.py`](src/radar_voos/layouts.py), e cada versão tem um mapeamento de nomes de colunas para o schema padrão. Amostras reais dos quatro formatos estão em [`tests/fixtures`](tests/fixtures).

## Stack e por quê

| Escolha | Motivo |
|---|---|
| **Python 3.11 + PySpark 4.2** | Um mês tem ~90 mil voos e o histórico passa de 20 milhões de linhas; Spark roda igual no notebook e num cluster (EMR/Glue/Databricks). |
| **Delta Lake** em vez de Parquet puro | Transações ACID, `MERGE`, `replaceWhere` por partição, histórico de versões (*time travel*) e evolução de schema. Com Parquet puro, reprocessar um mês exigiria apagar arquivos na mão e um job que falhasse no meio deixaria a tabela inconsistente. |
| **MERGE na silver** | A ANAC republica arquivos antigos (os de 2025 foram regravados em nov/2026). O upsert por `id_voo` torna o reprocessamento idempotente: rodar o mesmo mês duas vezes não duplica nada e só regrava linhas cujo `hash_registro` mudou; voos que sumiram da fonte são apagados (`whenNotMatchedBySourceDelete`, restrito à partição do mês). |
| **Quarentena** | Registro ruim não some e não derruba o pipeline: vai para `silver/quarentena` com o texto original e o `motivo_rejeicao`. Isso fecha a conta `bronze = silver + quarentena`, que é checada a cada execução. |
| **Airflow 3** | Agendamento mensal, sensor que espera a ANAC publicar o mês, retries e backfill com histórico na UI. |
| **Docker Compose** | `make up` sobe Postgres + Airflow com Java, Spark e Delta prontos (JARs baixados no build). |
| **pytest + ruff + GitHub Actions** | Testes rodam com amostras reais em `tests/fixtures`, sem internet. |

## Como rodar do zero

Pré-requisitos: Docker com Compose v2 e `make`. Para rodar fora do Docker: Python 3.11 e Java 17+.

```bash
git clone https://github.com/<seu-usuario>/radar-voos-br.git
```

```bash
cd radar-voos-br
```

1. Suba o ambiente (cria o `.env` a partir do `.env.example` na primeira vez):

```bash
make up
```

2. Abra o Airflow em http://localhost:8080 (ambiente local, sem login). A DAG `radar_voos_mensal` começa pausada.

3. Processe um mês (dentro do container):

```bash
make run-month ANO=2025 MES=01
```

4. Carregue um intervalo de meses:

```bash
make backfill INICIO=2024-01 FIM=2024-12
```

Para o backfill aparecer na UI do Airflow, use `make dag-backfill INICIO=2024-01 FIM=2024-12`. Também dá para disparar a DAG manualmente informando `mes_referencia` (AAAA-MM).

5. Gere os gráficos e rode os testes:

```bash
make graficos
```

```bash
make test
```

6. Desligue tudo (os dados ficam em `./data`):

```bash
make down
```

### Sem Docker

```bash
python3.11 -m venv .venv && source .venv/bin/activate && pip install -e ".[analise,dev]"
```

```bash
make run-month ANO=2025 MES=01 LOCAL=1
```

Todas as configurações ficam em [`config/config.yaml`](config/config.yaml) e podem ser sobrescritas por variáveis `RADAR_<SECAO>_<CHAVE>` no `.env` (ex.: `RADAR_DATA_DIR`, `RADAR_SPARK_DRIVER_MEMORY`).

## Estrutura de pastas

```text
radar-voos-br/
├── analysis/gerar_graficos.py     # lê a gold e gera os PNGs do README
├── config/config.yaml             # URLs, caminhos, Spark, regras e limites de qualidade
├── dags/radar_voos_mensal.py      # DAG mensal do Airflow
├── docker/Dockerfile              # Airflow 3.4 + Java + PySpark + Delta
├── docker-compose.yml
├── docs/img/                      # gráficos gerados
├── src/radar_voos/
│   ├── ingestao.py                # download idempotente (retry, tamanho, SHA-256, manifesto)
│   ├── layouts.py                 # detecção de layout + mapeamento de colunas
│   ├── bronze.py                  # CSV cru -> Delta com metadados de linhagem
│   ├── silver.py                  # padronização, colunas calculadas, quarentena, MERGE
│   ├── dimensoes.py               # dim_aeroporto e dim_companhia
│   ├── gold.py                    # tabelas analíticas
│   ├── qualidade.py               # checagens entre camadas + relatório
│   ├── pipeline.py                # CLI: run-month, backfill, etapa
│   ├── spark.py · config.py · logs.py
├── tests/                         # pytest + fixtures com amostras reais dos 4 formatos
├── .github/workflows/ci.yml       # ruff + pytest
└── Makefile
```

Organização do lake (`data/lake/`):

| Camada | Tabela | Granularidade |
|---|---|---|
| bronze | `voos_vra` | linha do CSV + `arquivo_origem`, `data_ingestao`, `hash_arquivo`, `layout_origem` |
| silver | `voos` | um voo (`id_voo`), com `atraso_partida_min`, `atraso_chegada_min`, `duracao_prevista_min`, `duracao_real_min`, `flag_atrasado`, `flag_cancelado`, `flag_voo_extra` |
| silver | `quarentena` | registro rejeitado + `motivo_rejeicao` + texto original das datas |
| gold | `pontualidade_companhia_mensal` | companhia × mês |
| gold | `ranking_aeroportos_mensal` | aeroporto de origem × mês, com rankings |
| gold | `rotas_mensal` | origem-destino × mês, com rankings |
| gold | `atraso_hora_dia_semana_mensal` | dia da semana × hora × mês (voos domésticos) |
| gold | `justificativas_mensal` | justificativa × categoria (atraso/cancelamento) × mês |
| gold | `dim_aeroporto`, `dim_companhia` | código ICAO |
| qualidade | `execucoes` | uma linha por checagem por execução |

## Qualidade de dados

Duas tasks de checagem rodam em toda execução. Se qualquer checagem **crítica** falhar, a task falha e a gold não é publicada. Cada execução grava um relatório em `data/qualidade/ano=AAAA/mes=MM/*.json` e na tabela Delta `qualidade/execucoes`.

| Etapa | Checagem | Crítica |
|---|---|---|
| silver | `bronze == silver + quarentena` | sim |
| silver | nulos em colunas obrigatórias (`id_voo`, companhia, aeroportos, situação...) | sim |
| silver | `id_voo` único, voo sem nenhum horário de partida, `flag_atrasado` coerente com o atraso | sim |
| silver | % em quarentena > 20% (crítico) / > 5% (alerta) | sim / não |
| gold | percentuais fora de 0-100 em todas as tabelas | sim |
| gold | `% no horário + % atrasado + % cancelado = 100` | sim |
| gold | total da gold concilia com a silver | sim |

Regras de quarentena (a primeira que o registro viola vira o `motivo_rejeicao`): companhia ou aeroporto vazio, data impossível (ex.: `32/01/2019`), sem horário de partida, situação diferente de REALIZADO/CANCELADO, voo realizado sem horário real, data fora do mês de referência (± 31 dias), chegada antes da partida (real ou prevista), atraso implausível (< -12 h ou > 48 h, típico de erro de digitação de data na fonte), duração real > 24 h e registro duplicado.

## Principais insights

Recorte processado de ponta a ponta para este README: **janeiro a março de 2019 e de 2025**, cerca de 505 mil voos (6 meses reais, nos layouts `siros_v1` e `siros_v2`). Só 0,13% das linhas foram para a quarentena (465 com atraso implausível, 208 duplicadas e 9 com outras inconsistências). Para reproduzir: `make backfill INICIO=2019-01 FIM=2019-03`, `make backfill INICIO=2025-01 FIM=2025-03` e `make graficos`.

**1. A taxa de atraso ficou estável, mas os cancelamentos subiram.** No 1º trimestre, 16,1% dos voos programados de 2019 atrasaram mais de 15 minutos, contra 16,0% em 2025. Os cancelamentos passaram de 2,1% para 3,2%. Em 2025 também aparecem 6.492 voos extras (realizados sem horário previsto), que não existiam nos dados de 2019.

![Pontualidade por companhia](docs/img/01_pontualidade_companhias.png)

**2. A Gol foi de pior a melhor entre as três grandes.** A GOL tinha 22,2% de atrasos no 1º tri de 2019 e caiu para 10,4% em 2025, a menor taxa entre as grandes. Azul (12,2% → 15,4%) e LATAM (12,7% → 14,5%) pioraram. A Azul Conecta, braço regional da Azul, tem a maior taxa de cancelamento do recorte (12,9%).

**3. Guarulhos lidera os atrasos entre os aeroportos brasileiros de grande movimento.** 20,7% das partidas programadas em GRU atrasaram, à frente de Salvador (16,8%), Galeão (16,7%) e Congonhas (16,5%).

![Aeroportos com mais atraso](docs/img/02_aeroportos_atraso.png)

**4. A ponte aérea domina a malha.** Congonhas-Santos Dumont e o trecho de volta somam quase 19 mil voos no período, mais que o dobro da terceira rota (Brasília-Congonhas).

![Rotas mais movimentadas](docs/img/03_rotas_movimentadas.png)

**5. Voe cedo.** Nos voos domésticos, partidas entre 4h e 6h atrasam em 6-7% dos casos; a partir das 19h a taxa passa de 21% (23% às 22h). O efeito cascata ao longo do dia é mais forte às quintas e sextas à noite.

![Atraso por hora e dia](docs/img/04_atraso_hora_dia.png)

**6. A conexão de aeronave é a principal justificativa de atraso, e o problema técnico domina os cancelamentos.** Em 2019, "conexão de aeronave" (o avião chegou atrasado do voo anterior) explica 19% dos atrasos justificados e motivos técnico-operacionais explicam 52% dos cancelamentos. Desde 2021 a ANAC não preenche mais esse campo, então não dá para repetir a análise com dados recentes.

![Justificativas](docs/img/05_justificativas.png)

## Decisões técnicas e limitações

* **Critério de atraso:** `flag_atrasado` = partida real mais de 15 minutos depois da prevista, critério usado pela ANAC. Os percentuais da gold usam como base os voos **programados**; voos extras (sem horário previsto, como os de número `Z0872`) são contados à parte em `voos_extras`.
* **Chave do voo:** `id_voo` = SHA-256 de companhia + número + código DI + origem + destino + partida prevista (ou real, para voos extras). Ela é igual entre layouts, então um mesmo voo vindo do SIROS ou do portal gera o mesmo id. Nos arquivos de 2019 havia 86 duplicatas exatas, removidas para a quarentena.
* **Partição pelo mês do arquivo**, não pela data do voo: assim reprocessar um mês mexe só na partição dele, e o `MERGE` pode ser limitado a ela.
* **Fuso horário:** os horários são mantidos como a ANAC publica (a sessão Spark usa UTC para não deslocar nada). Para voos domésticos a distribuição por hora bate com o horário local; para internacionais a ANAC não documenta o fuso de forma consistente, por isso a análise por hora considera só linhas domésticas.
* **Justificativas:** a ANAC deixou de preencher esse campo em 2021, então a tabela de justificativas só tem conteúdo para meses até 2020.
* **Dimensões derivadas do VRA:** nome, cidade, UF e país saem da descrição do aeroporto publicada no próprio VRA (`NOME - CIDADE - UF - BRASIL`). Para meses no layout `basico` não há descrição, e a checagem `aeroportos_sem_descricao` avisa (sem falhar).
* **Spark em modo local** dentro do container do Airflow: suficiente para ~25 MB por mês. Um mês leva ~2-3 min de ponta a ponta num notebook.
* **Semântica do agendamento:** a execução que roda em 01/02 tem `data_interval_start = 01/01` e processa janeiro. Como a ANAC publica com defasagem, o sensor `aguardar_publicacao` verifica a cada 12 h (modo *reschedule*, sem ocupar worker) por até 45 dias.
* **Concorrência:** as tasks que escrevem no Delta usam o pool `spark_delta` (1 slot, criado no `airflow-init`), porque MERGEs concorrentes na mesma tabela gerariam conflito. Não uso `max_active_runs=1` porque o sensor de um mês ainda não publicado ficaria dias segurando a fila e travaria os backfills.
* **Catchup desligado:** subir o ambiente não dispara dezenas de execuções; o histórico é carregado com backfill explícito.
* **Ambiente local sem autenticação** no Airflow (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`). Não use esse compose em produção.

## Próximos passos

* Rodar na AWS: landing e lake no S3, Spark no EMR Serverless ou Glue, Airflow no MWAA e o catálogo das tabelas no Glue Data Catalog (Delta é lido nativamente por Athena).
* Registrar as tabelas num metastore/Unity Catalog em vez de acessar por caminho.
* Enriquecer `dim_aeroporto` com o cadastro de aeródromos da ANAC (coordenadas, para mapas e distâncias de rota).
* `OPTIMIZE`/`ZORDER` e `VACUUM` periódicos na silver.
* Dashboard (Superset ou Metabase) sobre a gold e alertas do relatório de qualidade (Slack/e-mail).
* Testes de contrato do schema da fonte, para detectar cedo uma nova mudança de layout da ANAC.

## Dados

Dados públicos da Agência Nacional de Aviação Civil (ANAC), [Histórico de voos / VRA](https://www.gov.br/anac/pt-br/assuntos/dados-e-estatisticas/historico-de-voos). Este projeto não tem vínculo com a ANAC.
