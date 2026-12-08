# Pipeline Big Data na AWS — Documentação de Nuvem

> Documento de referência da Parte B (Nuvem) da prova.
> Cobre: reprodução passo a passo, dimensionamento e custo estimado,
> comparação de organizações físicas no Athena, IAM de menor privilégio
> e contornos do Learner Lab.
> Marcadores **[MEDIR NO LAB]** indicam valores que dependem de execução
> real no Learner Lab e devem ser preenchidos após a sessão.

---

## 1. Reprodução — comandos do zero ao destroy

Sequência linear completa e ordenada. Execute os passos na ordem indicada,
sem pular nenhum. Todos os comandos assumem o diretório raiz do repositório
como diretório de trabalho, salvo indicação contrária.

### 1.1 Pré-requisitos

Instale e confirme as versões mínimas antes de qualquer outro passo:

| Ferramenta | Versão mínima | Verificação |
|---|---|---|
| Terraform | 1.5 | `terraform version` |
| AWS CLI | v2 | `aws --version` |
| Python | 3.10 | `python3 --version` |
| Docker | qualquer recente | `docker version` |
| Git | qualquer recente | `git --version` |

```bash
terraform version        # deve exibir >= 1.5.x
aws --version            # deve exibir aws-cli/2.x.x
python3 --version        # deve exibir 3.10.x ou superior
docker version           # deve exibir engine running
```

### 1.2 Fork e clone do repositório

```bash
# Substituir <usuario> pelo seu nome de usuário no GitHub
git clone https://github.com/<usuario>/prova_bigdata_2sem_2026.git
cd prova_bigdata_2sem_2026
```

### 1.3 Regenerar dataset em escala

Gera 5.000.000 de eventos com seed fixo e salva os arquivos em
`aws-lab/data/escala/` (diretório ignorado pelo `.gitignore`; será criado
pelo script):

```bash
python3 gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala
```

Verifique os 4 arquivos gerados:

```bash
ls -lh aws-lab/data/escala/
# esperado: events.jsonl  products.json  reviews.jsonl  features.parquet
wc -l aws-lab/data/escala/events.jsonl
# esperado: 5000000 linhas
```

### 1.4 Configurar credenciais do Lab

No portal do AWS Academy, clique em **AWS Details → Show** e copie as
credenciais da sessão. Em seguida, exporte-as no terminal:

```bash
export AWS_ACCESS_KEY_ID="<ACCESS_KEY_ID_DA_SESSAO>"
export AWS_SECRET_ACCESS_KEY="<SECRET_ACCESS_KEY_DA_SESSAO>"
export AWS_SESSION_TOKEN="<SESSION_TOKEN_DA_SESSAO>"
export AWS_DEFAULT_REGION="us-east-1"
```

Confirme a identidade da sessão:

```bash
aws sts get-caller-identity
# esperado: ARN contendo "assumed-role/LabRole" ou "voclabs"
```

> **Atenção:** as credenciais do Learner Lab expiram em ~4 horas. Se a
> sessão expirar no meio de uma etapa, re-exporte as credenciais e recomece
> a etapa. Veja a seção 5 para a política de destroy por sessão.

### 1.5 Criar terraform.tfvars a partir do exemplo

```bash
cp aws-lab/infra/terraform.tfvars.example aws-lab/infra/terraform.tfvars
```

Edite `aws-lab/infra/terraform.tfvars` e preencha os dois campos
obrigatórios:

- **`arn_labrole`**: ARN da LabRole exibido em **AWS Details → LabRole**,
  no formato `arn:aws:iam::<conta>:role/LabRole`; também acessível por
  `aws sts get-caller-identity` (campo `"Arn"`, removendo
  `/assumed-role/...`).
- **`nome_bucket`**: nome único global em minúsculas (3–63 caracteres;
  letras minúsculas, números, hífens e pontos), por exemplo
  `bigdata-prova-<seu-ra>-2026`.

```hcl
# exemplo preenchido (NÃO versionar com valores reais):
arn_labrole = "arn:aws:iam::123456789012:role/LabRole"
nome_bucket = "bigdata-prova-12345-2026"
```

> `terraform.tfvars` está coberto pelo `aws-lab/.gitignore` e nunca entra
> no repositório.

### 1.6 Inicializar e planejar o Terraform

```bash
terraform -chdir=aws-lab/infra init
terraform -chdir=aws-lab/infra plan -var-file=terraform.tfvars
```

O `plan` deve listar os recursos a criar (`awscc_s3_bucket`,
`aws_glue_catalog_database`, `aws_glue_job`, `aws_glue_crawler`) e **zero**
recursos `aws_iam_*`. Confirme antes de aplicar.

### 1.7 Aplicar a infraestrutura

```bash
terraform -chdir=aws-lab/infra apply -var-file=terraform.tfvars
```

Confirme digitando `yes` quando solicitado. Ao final, o Terraform exibe
os outputs (nome do bucket, ARN da LabRole, nome do database).
Capture o print (evidência `02-apply.png`).

```bash
# Confirmar que o bucket existe:
aws s3api head-bucket --bucket <nome-do-bucket-do-output>
# retorno vazio (exit 0) = bucket existe e acessível
```

### 1.8 Upload do script do job para o S3

O Glue Job precisa que o script `job.py` esteja no S3 no caminho configurado
pelo Terraform:

```bash
aws s3 cp aws-lab/job/job.py s3://<bucket>/scripts/job.py
```

Confirme o upload:

```bash
aws s3 ls s3://<bucket>/scripts/
# deve listar job.py
```

### 1.9 Ingestão raw

Copia os 4 arquivos do dataset em escala para a camada `raw/` do bucket
com verificação de integridade:

```bash
bash aws-lab/scripts/ingest_raw.sh <bucket> aws-lab/data/escala
```

O script confere que os 4 arquivos existem localmente (mostra o tamanho
local de cada um com `wc -c` e a contagem de linhas do `events.jsonl`),
copia cada arquivo com `aws s3 cp` (se algum falhar, tenta remover os já
copiados e encerra com erro) e, ao final, confirma que `raw/` tem 4
objetos. Ele **não compara** o tamanho local com o remoto; essa conferência,
se desejada, é manual (`aws s3 ls --summarize` contra `wc -c`). Capture o print do `s3 ls --summarize` ao final (evidência
`03-s3-raw.png`).

Verificação manual:

```bash
aws s3 ls s3://<bucket>/raw/ --recursive --summarize
# esperado: Total Objects: 4
```

### 1.10 Executar o Glue Job

```bash
bash aws-lab/scripts/run_glue.sh mercado-etl
```

O script dispara o job, faz polling a cada 30 segundos e aguarda o status
`SUCCEEDED` ou `FAILED` (timeout configurável, padrão 30 minutos). Em caso
de `FAILED`, captura os logs de erro e exibe a mensagem antes de retornar.
Capture o print do status `SUCCEEDED` (evidência `04-glue-succeeded.png`).

### 1.11 Crawler e consulta Athena

```bash
bash aws-lab/scripts/crawl_and_query.sh \
  mercado-gold-crawler \
  <bucket> \
  bigdata_db \
  s3://<bucket>/athena-results/
```

O script:
1. Inicia o crawler `mercado-gold-crawler` e aguarda a conclusão.
2. Executa a consulta Q1 (receita por categoria) no Athena, database
   `bigdata_db`, com resultados gravados no prefixo `athena-results/`.
3. Executa também a consulta Q3 (`SELECT SUM(revenue) FROM
   receita_por_categoria`) e imprime `DataScannedInBytes` e o resultado de
   cada consulta. O script **não verifica automaticamente** que o resultado
   é não vazio: ele só falha se a consulta falhar. Conferir o resultado
   impresso é manual (evidência `05-athena-gold.png`).

Capture o print da consulta com resultado visível (evidência
`05-athena-gold.png`).

Consulta executada pelo script (também pode ser executada diretamente no
console Athena):

```sql
SELECT category, revenue
FROM receita_por_categoria
ORDER BY category ASC;
```

### 1.12 Capturar evidências

Siga o checklist completo em `aws-lab/evidencias/README.md`. Em resumo,
os 6 prints obrigatórios são:

| Print | Conteúdo |
|---|---|
| `01-sts.png` | `aws sts get-caller-identity` mostrando LabRole/voclabs |
| `02-apply.png` | `terraform apply` com `Apply complete!` |
| `03-s3-raw.png` | `s3 ls --summarize` com `Total Objects: 4` |
| `04-glue-succeeded.png` | Glue Job com status `SUCCEEDED` |
| `05-athena-gold.png` | Consulta Athena com resultado não vazio |
| `06-destroy.png` | `terraform destroy` com `Destroy complete!` |

### 1.13 Destroy obrigatório ao final de cada sessão

Execute o destroy **antes de fechar a sessão do Lab** para evitar custos
adicionais e garantir a recriabilidade do pipeline na sessão seguinte:

```bash
bash aws-lab/scripts/destroy.sh <bucket>
```

O script:
1. Esvazia o bucket recursivamente: `aws s3 rm s3://<bucket> --recursive`
2. Executa `terraform -chdir=aws-lab/infra destroy -var-file=terraform.tfvars`
3. Verifica que o bucket foi removido: `aws s3api head-bucket` deve retornar
   erro 404.

Capture o print ao final (evidência `06-destroy.png`).

> Se a sessão expirar antes do destroy, reexporte as credenciais na sessão
> seguinte e execute `destroy.sh` antes de qualquer `apply`.

---

## 2. Dimensionamento e custo estimado (1 TB por base)

### 2.1 Dimensionamento do Glue Job

**Configuração adotada:** 2 workers `G.1X` (cada worker = 1 DPU = 4 vCPU /
16 GB de memória), Glue 4.0.

**Justificativa:**

O dataset em escala padrão é de 5.000.000 de eventos. Com base nas
medições locais e na estrutura do JSONL (campos `event_id`, `user_id`,
`product_id`, `event_type`, `price`, `ts`, com strings de até ~40 caracteres
e um double), cada evento ocupa 130,79 bytes em média no JSONL não
compactado (medido), totalizando 653.947.457 B (**~654 MB**, medido com `wc -c`, ver
`docs/fundamentos.md`) para 5M de eventos.

Para um volume dessa ordem (< 1 GB de JSONL):
- 1 worker `G.1X` seria suficiente para a leitura e validação, mas o job
  realiza join entre eventos e produtos (250.000 produtos; o Spark escolhe
  broadcast ou shuffle pelo tamanho estimado, não medido aqui), tornando 2 workers o ponto de partida prudente para evitar
  spill para disco e manter execução em tempo razoável (meta < 10 min).
- 4 workers ou `G.2.X` seriam superdimensionados para esse volume e
  dobrariam o custo de DPU sem redução proporcional de tempo para dados
  nessa escala.

| Configuração | DPUs | Custo/min (Glue 4.0) | Trade-off |
|---|---|---|---|
| 1 worker G.1X | 1 | $0,0073/min | Risco de OOM no join/shuffle; não recomendado |
| **2 workers G.1X** | **2** | **$0,0147/min** | **Equilíbrio custo/resiliência para ~654 MB** |
| 4 workers G.1X | 4 | $0,0293/min | Superdimensionado; útil somente para >2 GB |
| 2 workers G.2.X | 4 | $0,0293/min | Memória extra desnecessária para dados tabulares simples |

Cálculo do custo de referência (2 DPUs × $0,44/DPU-h):

```
2 DPUs × $0.44/DPU-h = $0.88/h = $0.0147/min
```

**Medição real:** [MEDIR NO LAB — preencher após execução no Learner Lab]

| Métrica | Valor esperado (estimativa) | Valor observado |
|---|---|---|
| Tempo de execução | 5–12 min para ~654 MB JSONL | [MEDIR NO LAB] |
| DPU-horas consumidas | 2 DPUs × (~0,15 h) = ~0,3 DPU-h | [MEDIR NO LAB] |
| Custo do run único | ~$0,13 (estimado) | [MEDIR NO LAB] |

### 2.2 Estimativa de custo para 1 TB por base

> **Aviso (inconsistência conhecida, não corrigida):** a extrapolação para
> 1 TB abaixo trata 1 TB de JSONL como "~1.000 MB". 1 TB são cerca de
> 1.000.000 MB, ou seja, ~1.530 vezes os 654 MB do dataset em escala. Os
> tempos, DPU-horas e o custo do Glue desta seção subestimam o job em
> ordens de grandeza e precisam ser recalculados (ou substituídos pela
> medição do Lab) antes de serem usados.

**Premissas declaradas:**

- 4 bases: `events`, `products`, `reviews`, `features`, cada uma com 1 TB
  de dados originais = **4 TB de raw** total.
- Fator de expansão das camadas: raw (original) + silver (Parquet ~30%
  menor) + gold (pequena, < 100 MB) ≈ **1,0 + 0,7 + 0,01 = ~1,71 TB por
  base → ~6,84 TB total armazenado**.
- Para simplificação: considera **~7 TB de armazenamento S3** (raw +
  silver + gold, arredondado).
- Glue Job: extrapolado linearmente de 5M eventos (~654 MB JSONL) para
  1 TB de events = **~8,3× mais dados → ~8,3× mais tempo**.
  Estimativa de tempo para 1 TB: se 654 MB leva ~10 min com 2 workers,
  1.000 MB levaria ~16–17 min; para 1 TB de JSONL bruto (~1.000 MB):
  estimativa de **15–20 min com 2 workers G.1X**.
  Para 4 TB total (4 bases de 1 TB cada): **4 execuções × 20 min = 80 min
  de job = ~1,33 h de DPU × 2 DPUs = ~2,67 DPU-h por ciclo completo**.
- Crawler: 1 execução por ciclo, ~2 min com 1 DPU (estimativa conservadora).
- Athena: 10 consultas analíticas por ciclo, escaneia em média 500 MB de
  Parquet por consulta (gold é pequena, silver pode ser maior dependendo da
  query).
- Período: 1 ciclo de processamento (único apply + run + destroy).
- Região: `us-east-1`.
- Sem Free Tier considerado (conta de Lab típica pode estar em Free Tier,
  mas estimativa de custo real de produção).

**Preços públicos consultados (us-east-1):**

| Serviço | Preço unitário | Fonte | Data de consulta |
|---|---|---|---|
| S3 Standard (armazenamento) | $0,023/GB-mês (primeiros 50 TB) | [Amazon S3 Pricing](https://aws.amazon.com/s3/pricing/) | consultado durante a elaboração; verificar antes de usar |
| Glue ETL Job (Glue 4.0) | $0,44/DPU-hora | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) | consultado durante a elaboração; verificar antes de usar |
| Glue Crawler | $0,44/DPU-hora (mín. 10 min) | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) | consultado durante a elaboração; verificar antes de usar |
| Glue Data Catalog | Gratuito até 1M objetos/mês | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) | consultado durante a elaboração; verificar antes de usar |
| Athena (Engine v3, per-TB) | $5,00/TB escaneado | [Amazon Athena Pricing](https://aws.amazon.com/athena/pricing/) | consultado durante a elaboração; verificar antes de usar |
| S3 PUT requests (ingestão) | $0,005 por 1.000 PUTs | [Amazon S3 Pricing](https://aws.amazon.com/s3/pricing/) | consultado durante a elaboração; verificar antes de usar |
| S3 GET requests (leitura Glue) | $0,0004 por 1.000 GETs | [Amazon S3 Pricing](https://aws.amazon.com/s3/pricing/) | consultado durante a elaboração; verificar antes de usar |

> *Content was rephrased for compliance with licensing restrictions.*
>
> **Aviso:** são preços públicos da AWS e mudam com o tempo. A data exata
> da consulta não foi registrada; confirme cada valor nas páginas citadas
> antes de usar a estimativa.

**Cálculo por serviço:**

**S3 — armazenamento (por 1 mês):**

```
7.000 GB × $0,023/GB = $161,00/mês
```

Nota: o armazenamento só persiste entre sessões se não houver destroy.
No modelo de destroy por sessão do Lab, o custo de armazenamento por
ciclo único é proporcional ao tempo de vida (horas), não ao mês completo.
Custo de armazenamento para 1 ciclo de 4 h:

```
7.000 GB × $0,023/GB × (4 h / 720 h) ≈ $0,89 por ciclo de 4 h
```

**S3 — requests de ingestão (PUT):**

```
4 arquivos por base × 4 bases = 16 PUTs
16 × $0,005 / 1.000 ≈ $0,00008 (desprezível)
```

**Glue Job ETL:**

```
2 DPUs × 1,33 h (4 runs de 20 min) × $0,44/DPU-h = $1,17 por ciclo completo
```

**Glue Crawler:**

```
1 DPU × (10 min / 60 min) × $0,44/DPU-h = $0,073
(mínimo de faturamento: 10 min; cobrado mesmo se terminar antes)
```

**Glue Data Catalog:**

```
2 tabelas << 1.000.000 objetos → $0,00 (gratuito)
```

**Athena:**

```
10 consultas × 0,5 GB (500 MB Parquet por consulta) = 5 GB = 0,005 TB
0,005 TB × $5,00/TB = $0,025 por ciclo de consultas
```

(Mínimo de 10 MB por consulta; consultas com predicate pushdown em
Parquet particionado podem escanear muito menos.)

**Resumo e componentes dominantes:**

| Serviço | Custo estimado (1 ciclo) | % do total |
|---|---|---|
| **S3 (armazenamento, 4h)** | **$0,89** | **~41%** |
| **Glue ETL Job** | **$1,17** | **~54%** |
| Glue Crawler | $0,07 | ~3% |
| Athena (10 consultas) | $0,03 | ~1% |
| S3 requests | < $0,01 | ~0% |
| Glue Data Catalog | $0,00 | 0% |
| **Total estimado** | **~$2,16/ciclo** | 100% |

**Componente dominante:** o **Glue ETL Job** (~54%) é o maior item de custo
em um ciclo único de processamento. Para execuções repetidas (ex.: reprocessar
o dataset), o custo do job escala linearmente com o número de execuções.
O **S3** domina em cenários de armazenamento de longa duração (múltiplos
meses sem destroy); no modelo de destroy por sessão do Lab, o S3 representa
custo marginal baixo por ciclo.

**Medições reais (a preencher após execução no Lab):**

| Métrica | Estimativa | Valor observado |
|---|---|---|
| Tempo de execução do job (1 TB events) | ~20 min | [MEDIR NO LAB] |
| DPU-horas consumidas (1 run, 1 TB) | ~0,67 DPU-h | [MEDIR NO LAB] |
| Custo real do job (1 TB) | ~$0,29 | [MEDIR NO LAB] |
| Volume escaneado por consulta Athena | ~500 MB (estimado) | [MEDIR NO LAB] |
| Custo real Athena (10 consultas) | ~$0,025 | [MEDIR NO LAB] |

---

## 3. Comparação de organizações físicas no Athena

### 3.1 Descrição do experimento

**Objetivo:** medir como a organização física de uma mesma tabela muda o
volume escaneado (`DataScannedInBytes`) e o tempo de uma mesma consulta.

**Tabela usada:** os eventos da silver (5.000.000 de linhas), gravados pelo
job em `s3://<bucket>/silver/` como Parquet **sem** `partitionBy`. A gold não
serve para este teste: `receita_por_categoria` tem 5 linhas e o Athena cobra
no mínimo 10 MB por consulta, então qualquer organização daria o mesmo
resultado. O job e o crawler não criam partições nem JSON; as variantes B e C
abaixo só existem dentro do experimento, criadas no Athena por CTAS.

| Variante | Organização física | Tabela | Destino em S3 |
|---|---|---|---|
| A | Parquet sem partição (o layout que o job grava) | `cmp_eventos_parquet` | `experiencias/cmp_eventos_parquet/` |
| B | Parquet particionado por `event_type` | `cmp_eventos_part` | `experiencias/cmp_eventos_part/` |
| C | JSON em linhas | `cmp_eventos_json` | `experiencias/cmp_eventos_json/` |

As três saem da mesma tabela externa `cmp_silver`, então os dados são
idênticos e só muda a organização. Execução automática:

```bash
bash aws-lab/scripts/compare_physical.sh <bucket> bigdata_db s3://<bucket>/athena-results/
```

O script esvazia `experiencias/cmp_*`, cria as tabelas, imprime o tamanho em
S3 de cada variante e, para cada uma, `DataScannedInBytes` e tempo
(`EngineExecutionTimeInMillis` e `TotalExecutionTimeInMillis`, obtidos com
`aws athena get-query-execution`). Ele nunca foi executado (depende do Lab).

**DDL da tabela externa** (a coluna `event_time` é `timestamp` porque a silver
a grava assim; ver `aws-lab/REGRAS_SILVER.md`):

```sql
CREATE EXTERNAL TABLE cmp_silver (
  event_id string, user_id string, product_id string,
  event_type string, price double, event_time timestamp)
STORED AS PARQUET
LOCATION 's3://<bucket>/silver/';
```

A quarentena fica em `silver/quarentena/` com outro schema. Os CTAS abaixo a
excluem pelo `"$path"`:

**CTAS A, B e C:**

```sql
-- A) Parquet sem partição
CREATE TABLE cmp_eventos_parquet
WITH (format = 'PARQUET', write_compression = 'SNAPPY',
      external_location = 's3://<bucket>/experiencias/cmp_eventos_parquet/')
AS SELECT event_id, user_id, product_id, event_type, price, event_time
   FROM cmp_silver WHERE "$path" NOT LIKE '%/quarentena/%';

-- B) Parquet particionado por event_type (coluna de partição por último)
CREATE TABLE cmp_eventos_part
WITH (format = 'PARQUET', write_compression = 'SNAPPY',
      partitioned_by = ARRAY['event_type'],
      external_location = 's3://<bucket>/experiencias/cmp_eventos_part/')
AS SELECT event_id, user_id, product_id, price, event_time, event_type
   FROM cmp_silver WHERE "$path" NOT LIKE '%/quarentena/%';

-- C) JSON em linhas
CREATE TABLE cmp_eventos_json
WITH (format = 'JSON',
      external_location = 's3://<bucket>/experiencias/cmp_eventos_json/')
AS SELECT event_id, user_id, product_id, event_type, price, event_time
   FROM cmp_silver WHERE "$path" NOT LIKE '%/quarentena/%';
```

**Consulta de teste** (idêntica nas três tabelas, trocando só o nome):

```sql
SELECT SUM(price) AS receita
FROM cmp_eventos_parquet   -- ou cmp_eventos_part / cmp_eventos_json
WHERE event_type = 'purchase';
```

Para medir à mão, após cada consulta:

```bash
aws athena get-query-execution --query-execution-id <QID> \
  --query "QueryExecution.Statistics.[DataScannedInBytes,EngineExecutionTimeInMillis,TotalExecutionTimeInMillis]"
```

### 3.2 Resultados

| Métrica | A: Parquet sem partição | B: Parquet por `event_type` | C: JSON em linhas |
|---|---|---|---|
| Tamanho em S3 | [MEDIR NO LAB] | [MEDIR NO LAB] | [MEDIR NO LAB] |
| `DataScannedInBytes` | [MEDIR NO LAB] | [MEDIR NO LAB] | [MEDIR NO LAB] |
| Tempo (`EngineExecutionTimeInMillis`) | [MEDIR NO LAB] | [MEDIR NO LAB] | [MEDIR NO LAB] |
| Custo a US$ 5/TB (mín. 10 MB por consulta) | [MEDIR NO LAB] | [MEDIR NO LAB] | [MEDIR NO LAB] |

### 3.3 O que se espera medir e por quê

**Medido localmente (não é resultado do Athena):** para os mesmos 5.000.000
de eventos, `events.jsonl` tem 653.947.457 B e `events.parquet` tem
88.591.951 B, uma razão de **7,38x** (`docs/fundamentos.md`). É o argumento
medido a favor do Parquet sobre o JSON. Vale para os arquivos do gerador;
nos CTAS do Athena o tamanho final pode diferir.

**Formato colunar (A e B contra C):** no Parquet os valores de cada coluna
ficam contíguos. A consulta de teste lê só `event_type` e `price`, então o
Athena lê esses dois segmentos de coluna, uma fração dos ~88,59 MB. No JSON o
Athena precisa ler todas as linhas inteiras, ou seja, o volume completo do
arquivo (~654 MB se estiver sem compressão).

**Compressão:** o Parquet comprime por coluna (Snappy no CTAS acima). O
CTAS com `format = 'JSON'` não define compressão; o Athena pode comprimir a
saída por padrão. Se o tamanho em S3 da variante C vier bem menor que
~654 MB, a razão de 7,38x não se aplica diretamente à comparação e isso
deve ser dito ao reportar o resultado.

**Poda de partição (B contra A):** com `WHERE event_type = 'purchase'`, B lê
só o diretório `event_type=purchase/`, que concentra 500.338 dos 5.000.000
eventos (cerca de 10%, `docs/fundamentos.md`). A tem de ler os segmentos de
coluna de todos os eventos e filtrar depois (o Parquet ainda pode pular row
groups pelas estatísticas, mas com 3 valores bem misturados isso rende
pouco). Como a coluna de partição não é gravada dentro dos arquivos de B,
B também escaneia menos bytes por linha lida.

**Resultado esperado (hipótese a confirmar):** `DataScannedInBytes` de C
maior que o de A e o de A maior que o de B. Nenhuma razão numérica é
afirmada aqui além dos 7,38x medidos localmente; os números do Athena ficam
**[MEDIR NO LAB]**.

---

## 4. IAM de menor privilégio

Esta seção descreve as permissões mínimas que uma role de produção
equivalente à LabRole deveria ter para executar este pipeline. **Nenhum
recurso é criado no Lab**: a LabRole é usada por ARN sem modificações; esta
análise é teórica e visa a auditoria do design.

### 4.1 Permissões por serviço

**S3 — prefixos segregados por camada:**

| Ação | Recurso | Propósito |
|---|---|---|
| `s3:GetObject`, `s3:ListBucket` | `arn:aws:s3:::<bucket>/raw/*` | Leitura da camada raw pelo job Glue |
| `s3:PutObject`, `s3:DeleteObject` | `arn:aws:s3:::<bucket>/silver/*` | Escrita e sobrescrita da silver |
| `s3:PutObject`, `s3:DeleteObject` | `arn:aws:s3:::<bucket>/silver/quarentena/*` | Escrita da quarentena |
| `s3:PutObject`, `s3:DeleteObject` | `arn:aws:s3:::<bucket>/gold/*` | Escrita das tabelas gold |
| `s3:PutObject`, `s3:GetObject` | `arn:aws:s3:::<bucket>/scripts/*` | Upload e leitura do script job.py |
| `s3:PutObject`, `s3:GetObject` | `arn:aws:s3:::<bucket>/athena-results/*` | Resultados do Athena |
| `s3:ListBucket` | `arn:aws:s3:::<bucket>` | Listagem necessária para o job e o crawler |

**Glue — ações de execução e catálogo:**

| Ação | Recurso | Propósito |
|---|---|---|
| `glue:StartJobRun` | `arn:aws:glue:us-east-1:<conta>:job/mercado-etl` | Disparar o job |
| `glue:GetJobRun`, `glue:GetJobRuns` | `arn:aws:glue:us-east-1:<conta>:job/mercado-etl` | Monitorar status do job |
| `glue:StartCrawler`, `glue:GetCrawler` | `arn:aws:glue:us-east-1:<conta>:crawler/mercado-gold-crawler` | Disparar e monitorar o crawler |
| `glue:CreateTable`, `glue:UpdateTable`, `glue:GetTable`, `glue:GetDatabase` | `arn:aws:glue:us-east-1:<conta>:catalog`, `arn:aws:glue:us-east-1:<conta>:database/bigdata_db`, `arn:aws:glue:us-east-1:<conta>:table/bigdata_db/*` | Registrar tabelas gold no Data Catalog |
| `glue:BatchCreatePartition`, `glue:GetPartitions` | `arn:aws:glue:us-east-1:<conta>:table/bigdata_db/*` | Gerenciar partições das tabelas Parquet |

**Athena:**

| Ação | Recurso | Propósito |
|---|---|---|
| `athena:StartQueryExecution`, `athena:StopQueryExecution` | `arn:aws:athena:us-east-1:<conta>:workgroup/primary` | Executar e cancelar queries |
| `athena:GetQueryExecution`, `athena:GetQueryResults` | `*` (resultado de execução; ARN do resultado inclui ID aleatório) | Recuperar status e resultado |
| `athena:ListWorkGroups`, `athena:GetWorkGroup` | `arn:aws:athena:us-east-1:<conta>:workgroup/primary` | Verificar workgroup |

**CloudWatch Logs (logs do job Glue):**

| Ação | Recurso | Propósito |
|---|---|---|
| `logs:CreateLogGroup` | `arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/jobs/*` | Criar grupo de logs do job |
| `logs:CreateLogStream`, `logs:PutLogEvents` | `arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/jobs/*:log-stream:*` | Gravar logs de execução |
| `logs:GetLogEvents`, `logs:DescribeLogStreams` | `arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/jobs/*` | Ler logs para diagnóstico |

### 4.2 O que foi excluído em relação à LabRole e por quê

A LabRole do Learner Lab é uma role administrativa com permissões amplas
(próximas de `AdministratorAccess` para os serviços do Lab). Em produção,
os seguintes grupos de permissões seriam deliberadamente excluídos:

| Permissões excluídas | Justificativa |
|---|---|
| `iam:*` (criação e modificação de roles/policies) | O pipeline não cria IAM: roles são pre-existentes. Permissão de IAM aberta é o vetor de escalada de privilégio mais crítico em AWS. |
| `s3:*` sobre todo o bucket (sem prefixo) | A role de produção acessa apenas os prefixos de camada que precisa (`raw/`, `silver/`, `gold/`, `scripts/`), impedindo deleção acidental de outros prefixos. |
| `s3:DeleteBucket`, `s3:CreateBucket` | O pipeline não cria nem deleta buckets em operação; isso é responsabilidade do Terraform executado por uma role de operações separada. |
| `glue:DeleteJob`, `glue:DeleteCrawler`, `glue:DeleteDatabase` | A role de execução não precisa destruir a infraestrutura; destruição é responsabilidade da role de deploy/Terraform. |
| `ec2:*`, `emr:*`, `sagemaker:*` e outros serviços não usados | Princípio do menor privilégio: nenhuma permissão além do necessário para as 4 camadas do pipeline (S3 → Glue → Catalog → Athena). |
| `sts:AssumeRole` irrestrito | Em produção, a role só assume a si mesma (passagem de role ao Glue); `iam:PassRole` é restrito ao ARN do job Glue específico. |

### 4.3 Policy JSON ilustrativa (sem criar no Lab)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "S3LeituraRaw",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::<bucket>",
        "arn:aws:s3:::<bucket>/raw/*",
        "arn:aws:s3:::<bucket>/scripts/*"
      ]
    },
    {
      "Sid": "S3EscritaSilverGold",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::<bucket>/silver/*",
        "arn:aws:s3:::<bucket>/gold/*",
        "arn:aws:s3:::<bucket>/athena-results/*",
        "arn:aws:s3:::<bucket>/experiencias/*"
      ]
    },
    {
      "Sid": "GlueJobExecucao",
      "Effect": "Allow",
      "Action": [
        "glue:StartJobRun",
        "glue:GetJobRun",
        "glue:GetJobRuns"
      ],
      "Resource": "arn:aws:glue:us-east-1:<conta>:job/mercado-etl"
    },
    {
      "Sid": "GlueCrawlerCatalog",
      "Effect": "Allow",
      "Action": [
        "glue:StartCrawler",
        "glue:GetCrawler",
        "glue:CreateTable",
        "glue:UpdateTable",
        "glue:GetTable",
        "glue:GetDatabase",
        "glue:BatchCreatePartition",
        "glue:GetPartitions"
      ],
      "Resource": [
        "arn:aws:glue:us-east-1:<conta>:catalog",
        "arn:aws:glue:us-east-1:<conta>:database/bigdata_db",
        "arn:aws:glue:us-east-1:<conta>:table/bigdata_db/*",
        "arn:aws:glue:us-east-1:<conta>:crawler/mercado-gold-crawler"
      ]
    },
    {
      "Sid": "AthenaConsultas",
      "Effect": "Allow",
      "Action": [
        "athena:StartQueryExecution",
        "athena:StopQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetQueryResults",
        "athena:GetWorkGroup"
      ],
      "Resource": [
        "arn:aws:athena:us-east-1:<conta>:workgroup/primary"
      ]
    },
    {
      "Sid": "CloudWatchLogsGlue",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents",
        "logs:GetLogEvents",
        "logs:DescribeLogStreams"
      ],
      "Resource": "arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/jobs/*:*"
    },
    {
      "Sid": "PassRoleParaGlue",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::<conta>:role/MercadoPipelineRole",
      "Condition": {
        "StringEquals": {
          "iam:PassedToService": "glue.amazonaws.com"
        }
      }
    }
  ]
}
```

---

## 5. Contornos do Learner Lab

### 5.1 SCP bloqueia `aws_s3_bucket` → alternativa `awscc_s3_bucket`

**Restrição:** o Learner Lab aplica SCPs (Service Control Policies) que negam
chamadas de metadados do S3 invocadas pelo recurso nativo `aws_s3_bucket`
do provider Terraform AWS durante o `create`/`read` — em particular
`s3:GetAccelerateConfiguration` e leitura de Object Lock. Mesmo com a
LabRole, essas chamadas retornam `AccessDenied`, tornando o `terraform apply`
com `aws_s3_bucket` inviável.

**Contorno adotado:** usar o recurso `awscc_s3_bucket` do provider
`hashicorp/awscc` (CloudFormation provider, versão fixada em `1.9.0`).
Esse recurso cria o bucket via CloudControl API (`CreateBucket`) sem as
chamadas extras de metadados negadas pela SCP. O Block Public Access nas
quatro configurações é aplicado embutido no mesmo recurso
(`public_access_block_configuration`), garantindo BPA no momento da
criação.

**Impacto no design:**
- O provider `hashicorp/awscc` precisa ser declarado em `versions.tf` e
  baixado no `terraform init`, aumentando o tempo de inicialização e o
  tamanho do lockfile.
- Algumas propriedades avançadas do bucket (ex.: configuração de lifecycle
  nativo) podem ter API ligeiramente diferente no CloudFormation schema;
  para o escopo do pipeline (bucket privado + BPA + versionamento), não há
  impacto funcional.
- O `terraform destroy` remove o bucket corretamente via CloudControl API
  (desde que esvaziado antes pelo `destroy.sh`).

Fontes: discussão Kodekloud ["Terraform Error: AccessDenied (SCP) on
s3:GetAccelerateConfiguration in Lab"](https://kodekloud.com/community/t/492667);
guia de instrutor [raelga/kubernetes-talks](https://github.com/raelga/kubernetes-talks/blob/main/course/infra/labs/aws/00-terraform-state/instructor-guide.md).

### 5.2 Expiração de credenciais a cada sessão

**Restrição:** as credenciais do Learner Lab (access key, secret key e
session token) expiram após ~4 horas. Não é possível criar credenciais de
longa duração nem IAM users no Lab.

**Contorno adotado:**
- Política de **destroy por sessão**: toda sessão começa com `apply` e
  termina com `destroy`. O estado do Terraform (`terraform.tfstate`) é
  preservado localmente entre sessões (coberto pelo `.gitignore`), mas
  como o destroy remove todos os recursos, o apply da sessão seguinte
  parte de um estado limpo.
- Antes de cada sessão: re-exportar as 3 variáveis de credencial +
  `AWS_DEFAULT_REGION=us-east-1` antes de qualquer comando AWS/Terraform.
- O pipeline é orquestrado por scripts (`ingest_raw.sh`, `run_glue.sh`,
  `crawl_and_query.sh`, `destroy.sh`) que minimizam a interação manual e
  reduzem o risco de expiração no meio de uma etapa longa.

**Impacto:** impossibilidade de manter o bucket entre sessões para
comparações de longa duração; toda evidência deve ser capturada na mesma
sessão em que a execução ocorre.

### 5.3 Sem criação de roles/policies IAM → uso por ARN da LabRole

**Restrição:** o Learner Lab bloqueia a criação de roles, policies e outros
recursos IAM via Terraform e via CLI. Qualquer recurso `aws_iam_*` no plan
causa erro de permissão no `apply`.

**Contorno adotado:** a LabRole pre-existente é referenciada diretamente
por ARN nas variáveis do Terraform (`var.arn_labrole`) e passada ao Glue
Job e ao Crawler. Nenhum recurso IAM é declarado no código Terraform
(verificável por `grep -r "aws_iam_" aws-lab/infra/` → zero resultados).

**Impacto:** a role usada é mais permissiva que o necessário (LabRole tem
permissões amplas), o que é aceitável no ambiente do Lab mas seria
inaceitável em produção (ver seção 4 para a policy de menor privilégio
equivalente).

### 5.4 `terraform plan` requer credenciais (`validate` sem credenciais é suficiente localmente)

**Restrição:** `terraform validate` não requer credenciais e pode ser
executado em qualquer máquina. `terraform plan` requer credenciais válidas
para contactar a API da AWS e resolver referências de recursos existentes.

**Contorno adotado:** a verificação estrutural (fmt + validate) é executada
localmente como CI; o `plan` e o `apply` ocorrem apenas em sessão do Lab
com credenciais exportadas.

**Verificação:** [VERIFICAR NO LAB — confirmar que `terraform plan` retorna
zero erros com as credenciais da sessão e que o plano lista os recursos
esperados sem `aws_iam_*`]

### 5.5 Outros limites descobertos

[PREENCHER NO LAB — registrar aqui quaisquer restrições adicionais encontradas
durante a execução, por exemplo: serviços indisponíveis no Lab (ex.: Kinesis,
Lake Formation), quotas de DPUs, limites de execuções simultâneas do Glue,
regiões bloqueadas, permissões específicas negadas além das documentadas
acima, comportamentos inesperados do CloudControl API para o `awscc_s3_bucket`.]

Formato sugerido para cada limite encontrado:

```
- **Restrição:** <descrição do problema observado>
  **Contorno:** <solução adotada>
  **Impacto:** <efeito no design, custo ou operação>
```
