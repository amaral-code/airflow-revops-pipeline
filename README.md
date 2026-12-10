# Pipeline de RevOps com Airflow · NovaTech

[![CI](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/ci.yml) [![Release](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/release.yml/badge.svg)](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/release.yml)

[English below](#english)

Todo dia às 6h de Brasília, o Airflow extrai a véspera, confere, carrega, roda o [warehouse em dbt](https://github.com/amaral-code/dbt-novatech-warehouse) (07) e manda um resumo por e-mail. As falhas são provocadas de propósito, num Airflow de verdade. Os dados são sintéticos, do [gerador](https://github.com/amaral-code/novatech-data-generator) (01); a NovaTech é fictícia. É o projeto 08 da série.

## Como explicar em 1 minuto

1. **Problema:** um script agendado funciona até o dia em que o banco cai, o arquivo chega pela metade ou alguém roda duas vezes. Aí o número errado chega no painel, ou o e-mail chega dobrado.
2. **Decisão:** Airflow 3.4 com 8 tarefas, separando falha de infraestrutura (tenta de novo, com espera crescente) de dado errado (para na hora e avisa). Alternativas e custo em [docs/decisoes.md](docs/decisoes.md).
3. **Engenharia:** carga numa transação, conferência de volume e de MRR **antes** de publicar, `max_active_runs=1`, um e-mail por dia, dbt do 07 em versão fixa e em ambiente próprio, tudo num `docker compose up`.
4. **Prova:** 5 situações num Airflow de verdade (banco derrubado, arquivo pela metade, o mesmo dia duas vezes) e 11 testes, entre eles voltar no tempo.
5. **O que deu errado:** a conferência do MRR pegava o salto, mas rodava depois da estrela. Com um terço das assinaturas canceladas num dia, o painel já mostrava **R$ 565.395 em vez de R$ 832.766**. E texto no lugar do MRR era tratado como banco fora: 3 tentativas e 14 minutos antes do aviso.

## Onde ele entra

```mermaid
flowchart LR
    G["01 gerador"] -->|"extração do dia"| A["08 Airflow<br/>esta orquestração"]
    A -->|"carga"| B[("bruto")]
    A -->|"dbt por camada"| W["07 warehouse<br/>limpo e estrela"]
    W --> P["consultas e painéis"]
    A -->|"resumo e avisos"| E["e-mail"]
```

## O que rodou e onde

| Peça | Ferramenta | Onde roda | Por quê |
| --- | --- | --- | --- |
| Orquestração | Airflow 3.4 (`standalone`), TaskFlow | Docker local e CI | tentativa, aviso e histórico prontos |
| Transformação | dbt Core 1.12 do projeto 07, em versão fixa | ambiente Python próprio, no mesmo contêiner | as dependências brigam com as do Airflow |
| Bancos | dois PostgreSQL: o do Airflow e o warehouse | Docker | derrubar o warehouse não derruba o Airflow |
| E-mail | Mailpit | Docker, caixa em `localhost:8025` | ver o resumo e os avisos sem servidor de verdade |
| Testes | pytest com PostgreSQL e dbt; `tests/cenarios.py` num Airflow de verdade | CI | 11 testes e 5 situações |
| Entrega | imagem no GHCR | release | a mesma imagem que passou nos cenários |

## Problema

Um script agendado funciona até o dia em que o banco cai, o arquivo chega pela metade ou alguém roda duas vezes. Aí o número errado chega no painel, ou o e-mail chega dobrado.

## Solução

```mermaid
flowchart LR
    D[escolher_dia] --> E[extrair] --> V[conferir_volume] --> C[carregar] --> L[dbt_limpo] --> M[conferir_mrr] --> S[dbt_estrela] --> R[enviar_resumo]
```

| Decisão | Motivo |
| --- | --- |
| Cada tarefa pode repetir | a extração de um dia é sempre igual, e a carga é uma transação só |
| Falha de infraestrutura tenta 3 vezes, com espera crescente | banco fora do ar costuma voltar |
| Dado errado não tenta de novo | continua errado, e o aviso sai na hora |
| Conferência de volume **antes** da carga | tabela vazia ou que encolheu mais de 1% não entra |
| Conferência do MRR **antes** da estrela | o painel lê a estrela; um salto pego depois já teria sido publicado |
| Erro de dado reconhecido pela mensagem do banco | texto no lugar de número não é banco fora, e não se repete |
| `max_active_runs=1` | dois dias ao mesmo tempo disputariam o mesmo schema |
| Um e-mail por dia | só se repete se o texto mudar |
| dbt em ambiente próprio | as dependências dele brigam com as do Airflow |

## Resultado

Cinco situações, rodadas num Airflow 3.4 com [`tests/cenarios.py`](tests/cenarios.py):

| Situação | O que aconteceu |
| --- | --- |
| execução agendada | processou a véspera e mandou 1 e-mail |
| dia pedido à mão (31/08/2026) | 8 tarefas, 1 e-mail |
| o mesmo dia outra vez | 8 tarefas, **nenhum e-mail repetido** |
| tabela de chamados pela metade | parou antes da carga, 1 aviso, nenhuma nova tentativa |
| banco fora do ar | esperou, tentou de novo, terminou e **não deu alarme falso** |

Voltar no tempo também funciona: o fato incremental do 07 não apaga o que veio depois, então o pipeline percebe e o refaz. Rodar 31/08, 01/09 e 31/08 de novo dá os mesmos números do começo.

**Salto de MRR e erro de dado, antes e depois** ([testes](tests/test_pipeline.py)):

| Situação | Antes | Depois |
| --- | --- | --- |
| um terço das assinaturas ativas canceladas no dia, em contas sem movimento (passa por todos os testes do dbt) | pego, mas a estrela já mostrava R$ 565.395 no lugar de R$ 832.766 | pego antes da estrela, que continua em R$ 832.766 |
| texto no lugar do MRR | tratado como banco fora: mais 3 tentativas, 14 minutos somados de espera, antes do aviso | para no `dbt_limpo`, pela regra da fatura do 07 v1.1.0, sem nova tentativa; a conferência do MRR também o reconhece |

O resumo do último dia, 30/11/2026:

```text
NovaTech, resumo de 2026-11-30

MRR: R$ 929.329 em 390 contas
MRR cancelado no dia: R$ 1.290
Oportunidades ganhas: 1 (R$ 22.212 por ano); perdidas: 1
Chamados novos: 5; abertos: 4
```

## Falhas e achados

| O que aconteceu | Como apareceu | O que mudou |
| --- | --- | --- |
| MRR com salto de 32% publicado antes de a conferência parar a execução | teste novo, 10/12 | conferência na camada limpa, antes de `dbt_estrela`; o MRR conferido é o publicado (teste) |
| Texto no MRR passava pela camada limpa e era tratado como banco fora | teste novo | erro de dado do PostgreSQL vira `TestesFalharam`; com o 07 v1.1.0, para já na camada limpa |
| Primeira versão do teste do salto parou na regra "nada depois do cancelamento" do 07 | o próprio teste | o salto foi montado com contas sem movimento no dia, para passar pelo dbt |
| O dbt marcava teste que falhou e dbt que não rodou do mesmo jeito | desenvolvimento (commit `caeb4d8`) | duas exceções: uma tenta de novo, a outra não |

## Limites

- **A extração é simulada** a partir do gerador: não há API, limite de requisição nem dado que chega atrasado.
- **Só o MRR é conferido antes de publicar.** Um salto em outra métrica (negócios ganhos, chamados) passa pelos testes do dbt e chega ao painel. Escrever a estrela em outro schema e trocar no fim protegeria tudo (ver [decisões](docs/decisoes.md)).
- **Erro de dado é reconhecido pelo texto da mensagem** do PostgreSQL. Uma mensagem nova, de outro banco ou versão, volta a ser tratada como infraestrutura.
- **Entre mandar o e-mail e marcar como enviado** há um instante: uma queda ali pode repetir o e-mail.
- **Se o servidor de e-mail cair, o aviso de falha também não sai.** Fica no log da tarefa.
- **`airflow standalone`** serve para uma máquina só. Em produção, cada parte do Airflow roda separada.
- **Os dados acabam em 30/11/2026:** depois disso, o resumo mostra o mesmo estado.

## CI/CD

| Workflow | Quando | O que faz |
| --- | --- | --- |
| CI | push e pull request | ruff, 11 testes com PostgreSQL e dbt, e os 5 cenários no Docker |
| Release | tag `v*` | constrói a imagem, confere a DAG e publica no GHCR com a release |
| Dependabot | todo mês | pull request de dependências, testado pelo CI |

## Como usar

```bash
docker compose up -d --build
# Airflow em http://localhost:8080 e a caixa de e-mail em http://localhost:8025
docker compose exec airflow airflow dags unpause revops_diario
docker compose exec airflow airflow dags trigger revops_diario --conf '{"dia": "2026-08-31"}'
```

As portas abrem só neste computador, e as senhas do `docker-compose.yml` são de teste: não use em servidor.

---

## English

Daily RevOps pipeline for NovaTech, a fictional B2B SaaS (synthetic data), orchestrated with **Apache Airflow 3.4**: extract the previous day, check volume, load, build the [dbt warehouse](https://github.com/amaral-code/dbt-novatech-warehouse) layer by layer, check MRR and email a summary. Project 08 of a series.

**One-minute pitch.** Infrastructure failures retry with backoff; bad data stops at once with one alert. **What went wrong:** the MRR check caught a jump, but ran after the star schema was rebuilt, so with a third of active subscriptions cancelled in one day the dashboard already showed R$ 565,395 instead of R$ 832,766. And text in the MRR column was treated as the database being down (3 retries, 14 minutes, then the alert). The MRR check now reads the clean layer before the star is built, and PostgreSQL data errors are classified as bad data. Decisions and alternatives in `docs/decisoes.md`, incident steps in `docs/runbook.md`.

**Result.** Five situations were exercised on a real Airflow: scheduled run, manual run, the same day twice (no duplicate email), a truncated table (stopped before load, one alert, no retry) and the warehouse down (retried, finished, no false alarm). Going back in time rebuilds the incremental fact and gives the same numbers. Infrastructure failures are retried with exponential backoff; bad data is not. `docker compose up` brings everything, with a local mailbox.

## Licença · License

MIT
