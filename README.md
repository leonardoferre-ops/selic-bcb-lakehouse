# Selic diária: da API do Banco Central até a gold

Lakehouse da taxa Selic (série SGS 11) no Databricks. A carga baixa o JSON público, guarda o arquivo cru num volume do Unity Catalog e publica bronze, silver e duas tabelas de KPI. A janela é 01/01/2010 a 31/12/2016.

A pergunta que a série responde: **como evoluiu o custo diário do dinheiro, medido pela Selic, entre 2010 e 2016?**

Cada dia útil vem com a data e a taxa em percentual ao dia. `0.032927` significa 0,032927% naquele dia. Fim de semana e feriado não entram: o grão é o dia de divulgação, não o dia de calendário.

| Tabela gold | Pergunta |
| --- | --- |
| `gold_selic_anual` | Qual foi o patamar médio, mínimo e máximo da Selic diária em cada ano entre 2010 e 2016, e quanto a taxa acumulou no ano? |
| `gold_selic_mensal` | Em quais meses a média diária da Selic subiu ou caiu em relação ao mês anterior, e quanto a taxa acumulou no mês? |

A API é pública. A chamada não envia chave nem token. Não há secret scope neste projeto.

## O que chega no fim da execução

- Um JSON cru em `/Volumes/workspace/selic_bcb/landing_selic/raw/sgs_11/01-01-2010_31-12-2016/sgs_11.json`
- `selic_bcb.bronze_selic_sgs11`: os campos `data` e `valor` como texto, mais `_ingested_at` e `_source_file`
- `selic_bcb.silver_selic`: uma linha por dia, com data e taxa tipadas
- `selic_bcb.gold_selic_anual`: uma linha por ano
- `selic_bcb.gold_selic_mensal`: uma linha por mês
- O job `selic_sgs11_lakehouse` no Workflows, com as quatro tarefas em sequência

Na consulta usada aqui, a API devolve 1.760 dias, de 04/01/2010 a 30/12/2016, com taxa entre 0,02726 e 0,052531. O pipeline não fixa esses números: ele compara o arquivo com a resposta ao vivo. Se o Banco Central revisar a série, a conferência usa o corpo novo.

## Arquitetura

```text
API SGS 11
    │
    ▼
landing          volume Unity Catalog, JSON cru em pasta
    │            a tarefa falha se o arquivo lido de volta diferir da API
    ▼
bronze           Auto Loader, arquivo permanece cru
    │            entram só _ingested_at e _source_file
    │            a tarefa falha se data/valor divergirem do arquivo
    ▼
silver           CREATE TABLE com esquema explícito e INSERT OVERWRITE
    │            três regras de data quality antes da gravação
    ▼
gold             duas tabelas SQL, só KPI
```

O job declara essa ordem. Bronze espera landing, silver espera bronze, gold espera silver. Tarefa com falha interrompe as seguintes.

Compute: serverless com `performance_target: STANDARD` e environment version 6. A carga é batch, histórica e pequena; STANDARD é o compute de desenvolvimento, com início em minutos e custo menor. Nenhuma tarefa pede cluster clássico.

## Decisão de gravação

| Camada | Método | Por quê |
| --- | --- | --- |
| Landing | sobrescreve o JSON da janela | o arquivo tem de ser a última resposta da API |
| Bronze | Auto Loader em append, com checkpoint | arquivo novo entra; rerun do mesmo arquivo não duplica linha |
| Silver | `CREATE TABLE` com esquema e `INSERT OVERWRITE` | a janela é fechada e cada execução substitui todas as linhas. Este runtime rejeita lista de colunas em `CREATE OR REPLACE ... AS SELECT`. MERGE fica de fora: não há feed de alteração |
| Gold | `CREATE TABLE` com esquema e `INSERT OVERWRITE` | os KPI são agregados da silver e a tabela é substituída por completo |

Para reprocessar a bronze do zero, apague o checkpoint e a tabela, e rode o job de novo:

```sql
DROP TABLE IF EXISTS workspace.selic_bcb.bronze_selic_sgs11;
```

O checkpoint fica em `/Volumes/workspace/selic_bcb/landing_selic/_checkpoints/`.

## Data quality da silver

As três regras rodam na visão candidata. A tabela só é gravada se as três passarem.

1. **chave_nao_nula.** `data_referencia` preenchida e a carga com pelo menos uma linha. A data é a chave do dia de divulgação.
2. **chave_sem_repeticao.** `COUNT(*) = COUNT(DISTINCT data_referencia)`. Data repetida duplicaria o fator diário na gold.
3. **valor_intervalo_plausivel.** taxa estritamente maior que 0 e estritamente menor que 1, em percentual ao dia. Zero ou negativo não é Selic válida. Um valor igual ou acima de 1 seria pelo menos 1% num único dia, fora do regime desta janela.

O log da tarefa silver imprime `regra`, `PASS` ou `FAIL` e o detalhe (nulos, distintas, mínimo, máximo).

## Pré-requisitos

- Acesso ao workspace Databricks Production, com permissão para criar schema, volume e tabela no catálogo escolhido
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) atual (este projeto foi exercitado com a 1.30)
- Git
- Python 3.11 ou superior, só para o teste local. O job roda no Databricks e não usa este Python
- Perfil OAuth da CLI chamado `production`

A série não pede chave. Não crie secret para ela.

## Instalação

CLI no Windows:

```powershell
winget install Databricks.DatabricksCLI
databricks --version
```

Autentique no workspace Production. Troque o host pelo URL do workspace (a barra de endereço, sem caminho depois do domínio):

```powershell
databricks auth login --host https://<workspace> --profile production
databricks auth profiles
```

Neste workspace o catálogo de trabalho é `workspace`. Ele já está em `targets.dev.variables.catalog`. `system` e `samples` são catálogos internos e não recebem tabela do projeto.

## Clonar e executar

```powershell
git clone https://github.com/leonardoferre-ops/selic-bcb-lakehouse.git
cd selic-bcb-lakehouse
```

Validar, publicar e rodar. `bundle run` faz o deploy do target `dev` e executa o job. O modo development prefixa o nome do job com o usuário e grava os arquivos no workspace desse usuário. O catálogo é o que está no target.

```powershell
databricks bundle validate --strict --target dev --profile production
databricks bundle run selic_sgs11_lakehouse --target dev --profile production
```

O comando acompanha as quatro tarefas até o fim. Landing imprime `LANDING_OK` com o caminho, o tamanho, o SHA-256 e as datas. Bronze imprime `BRONZE_OK`. Silver imprime as três regras. Gold imprime as duas perguntas e as linhas.

Para consultar depois, no SQL editor do workspace:

```sql
SELECT * FROM workspace.selic_bcb.gold_selic_anual ORDER BY ano;
SELECT * FROM workspace.selic_bcb.gold_selic_mensal ORDER BY mes_referencia;
```

`direcao_media` na mensal responde a subida ou a queda: `subiu`, `caiu`, `estavel` ou `sem_base` (janeiro de 2010, sem mês anterior na janela). O acumulado do mês e do ano é o produto dos fatores diários `(1 + taxa/100) - 1`, em percentual. Não é a média vezes a quantidade de dias.

## Estrutura de pastas

```text
databricks.yml                      bundle, variáveis e target dev
resources/
  selic_sgs11.job.yml               job, parâmetros, tarefas e dependências
  selic_bcb.schema.yml              schema no Unity Catalog
  landing_selic.volume.yml          volume managed da landing
src/
  tasks/                            uma tarefa do job por arquivo
  sql/                              CREATE TABLE e a seleção da silver
  selic_lakehouse/                  parâmetros, caminhos, conferência e data quality
tests/test_pipeline.py              testes locais da conferência e das regras
```

## Estrutura mínima do YAML

O job mora em `resources/selic_sgs11.job.yml`. O miolo, com parâmetros, serverless e a ordem das tarefas:

```yaml
resources:
  jobs:
    selic_sgs11_lakehouse:
      name: selic_sgs11_lakehouse
      performance_target: STANDARD
      parameters:
        - name: catalog
          default: ${var.catalog}
        - name: api_url
          default: ${var.api_url}
      environments:
        - environment_key: padrao
          spec:
            environment_version: "6"
      tasks:
        - task_key: landing
          environment_key: padrao
          spark_python_task:
            python_file: ../src/tasks/landing.py
        - task_key: bronze
          depends_on:
            - task_key: landing
        - task_key: silver
          depends_on:
            - task_key: bronze
        - task_key: gold
          depends_on:
            - task_key: silver
```

`catalog`, `schema`, `volume_name`, `api_url`, `data_inicial` e `data_final` são variáveis do bundle e parâmetros do job. Trocar a janela exige a mesma data na URL e nos parâmetros `data_inicial` e `data_final`: a landing recusa dia fora desse intervalo.

## Teste local

Não sobe Spark e não grava no Databricks. Confere a igualdade do arquivo, a URL da série 11, as três regras e a presença de `CREATE TABLE` com `COMMENT` na silver e nas golds.

```powershell
python -m unittest discover -s tests -v
```

## Segredos

A SGS 11 não usa chave. O código não chama `dbutils.secrets`, não lê token e não tem `.env`. Catálogo, schema, volume e URL são parâmetros do bundle.

Para auditar a árvore antes de publicar:

```powershell
git grep -n -i -E "dbutils.secrets|DATABRICKS_TOKEN|api_key|password\s*[:=]|secret_scope" -- . ":(exclude)README.md"
```

O comando não deve imprimir ocorrência.
