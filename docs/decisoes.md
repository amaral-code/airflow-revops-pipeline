# Decisões

## O que foi decidido

| Decisão | Motivo |
| --- | --- |
| Cada tarefa pode repetir | a extração de um dia é sempre igual, e a carga é uma transação só |
| Falha de infraestrutura tenta 3 vezes, com espera crescente (2, 4 e 8 minutos) | banco fora do ar costuma voltar |
| Dado errado não tenta de novo (`AirflowFailException`) | continua errado, e o aviso sai na hora |
| Erro de dado é reconhecido pela mensagem do PostgreSQL (texto no lugar de número, fora da faixa, restrição, contrato) | o dbt marca como `error`, igual a banco fora (desvio 2) |
| Volume conferido **antes** da carga | tabela vazia ou que encolheu mais de 1% não entra |
| MRR conferido **antes** da estrela, na camada limpa (desvio 1) | o painel lê a estrela; conferir depois era tarde |
| `max_active_runs=1` | dois dias ao mesmo tempo disputariam o mesmo schema bruto |
| Um e-mail por dia, que só se repete se o texto mudar | rodar de novo não pode dobrar o aviso |
| dbt em ambiente Python próprio, com o projeto 07 em versão fixa | as dependências dele brigam com as do Airflow, e uma mudança no 07 não entra sem teste aqui |

## Alternativas e custo

| Pergunta | Escolhido | Alternativas | O que custou a escolha |
| --- | --- | --- | --- |
| Orquestrador | Airflow 3.4 | cron com script; Dagster; Prefect; Step Functions; dbt Cloud | Airflow é o mais pedido no mercado e tem tentativa, aviso e histórico prontos. Pesa: uma imagem de mais de 1 GB e um banco só para ele. Dagster enxerga tabelas (assets) e não tarefas, o que daria a linhagem com o dbt de graça |
| Como rodar o dbt | `subprocess` num ambiente próprio, por camada | Cosmos (uma tarefa por modelo); `BashOperator`; imagem separada com `KubernetesPodOperator` | Por camada dá duas tarefas e não 16, mas o erro vem num texto. Cosmos mostraria cada modelo no Airflow; com 16 modelos não compensou mais uma dependência |
| Onde conferir o MRR | camada limpa, antes da estrela | depois da estrela (como era); escrever a estrela em outro schema e trocar no fim | Conferir na limpa protege o MRR, mas não outras métricas. A troca de schema protegeria tudo, ao custo de mudar o 07 (o schema está no perfil dele) |
| Execução | `airflow standalone` num contêiner | scheduler, api-server e workers separados; MWAA; Astronomer | Serve para uma máquina. Em produção, cada parte roda separada; o MWAA custa por hora, mesmo parado |
| Dado de entrada | extração simulada do gerador, dia a dia | a ingestão real do 05 (S3) | Sem API, sem limite de requisição e sem dado atrasado. Permite voltar no tempo e provocar falhas |

## Desvios

1. **MRR conferido tarde.** O plano era conferir o MRR depois da estrela, comparando com o resumo anterior. Medido em
   10/12/2026: com um terço das assinaturas ativas canceladas no mesmo dia, em contas sem movimento (passa por todos os
   testes do dbt), a conferência pegava o salto, mas a estrela já tinha sido refeita: o painel ia de R$ 832.766 para
   R$ 565.395. A conferência passou para antes da estrela, lendo a camada limpa, e um teste garante que o MRR conferido
   é o mesmo que depois é publicado.
2. **Erro de dado tratado como banco fora.** Com texto no lugar do MRR, a camada limpa passava (são views, e nenhum teste
   lê o MRR) e a estrela falhava com `invalid input syntax for type numeric`. O dbt marca isso como `error`, não como teste
   que falhou, e o pipeline tratava como infraestrutura: mais 3 tentativas, com 14 minutos de espera somados, antes do
   aviso. Agora o erro é reconhecido pela mensagem e não se repete. Com o 07 v1.1.0, a regra da fatura lê o MRR já na
   camada limpa, e o caso para no `dbt_limpo`; a conferência do MRR também o reconhece como dado.
