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

O script copia cada arquivo, verifica contagem de objetos (4) e tamanho
local vs remoto, e interrompe com mensagem de erro se qualquer arquivo
falhar. Capture o print do `s3 ls --summarize` ao final (evidência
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
3. Confirma que o resultado é não vazio.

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

**Configuração adotada:** 2 workers `G.1.X` (cada worker = 1 DPU = 4 vCPU /
16 GB de memória), Glue 4.0.

**Justificativa:**

O dataset em escala padrão é de 5.000.000 de eventos. Com base em
experimentos locais e na estrutura do JSONL (campos `event_id`, `user_id`,
`product_id`, `event_type`, `price`, `ts`, com strings de até ~40 caracteres
e um double), cada evento ocupa aproximadamente 120–150 bytes no JSONL não
compactado, totalizando **~600–750 MB** para 5M de eventos.

Para um volume dessa ordem (< 1 GB de JSONL):
- 1 worker `G.1.X` seria suficiente para a leitura e validação, mas o job
  realiza join entre eventos e produtos (que pode exigir broadcast ou
  shuffle), tornando 2 workers o ponto de partida prudente para evitar
  spill para disco e manter execução em tempo razoável (meta < 10 min).
- 4 workers ou `G.2.X` seriam superdimensionados para esse volume e
  dobrariam o custo de DPU sem redução proporcional de tempo para dados
  nessa escala.

| Configuração | DPUs | Custo/min (Glue 4.0) | Trade-off |
|---|---|---|---|
| 1 worker G.1.X | 1 | $0,0073/min | Risco de OOM no join/shuffle; não recomendado |
| **2 workers G.1.X** | **2** | **$0,0147/min** | **Equilíbrio custo/resiliência para ~600 MB** |
| 4 workers G.1.X | 4 | $0,0293/min | Superdimensionado; útil somente para >2 GB |
| 2 workers G.2.X | 4 | $0,0293/min | Memória extra desnecessária para dados tabulares simples |

Cálculo do custo de referência (2 DPUs × $0,44/DPU-h):

```
2 DPUs × $0.44/DPU-h = $0.88/h = $0.0147/min
```

**Medição real:** [MEDIR NO LAB — preencher após execução no Learner Lab]

| Métrica | Valor esperado (estimativa) | Valor observado |
|---|---|---|
| Tempo de execução | 5–12 min para ~600 MB JSONL | [MEDIR NO LAB] |
| DPU-horas consumidas | 2 DPUs × (~0,15 h) = ~0,3 DPU-h | [MEDIR NO LAB] |
| Custo do run único | ~$0,13 (estimado) | [MEDIR NO LAB] |

### 2.2 Estimativa de custo para 1 TB por base

**Premissas declaradas:**

- 4 bases: `events`, `products`, `reviews`, `features`, cada uma com 1 TB
  de dados originais = **4 TB de raw** total.
- Fator de expansão das camadas: raw (original) + silver (Parquet ~30%
  menor) + gold (pequena, < 100 MB) ≈ **1,0 + 0,7 + 0,01 = ~1,71 TB por
  base → ~6,84 TB total armazenado**.
- Para simplificação: considera **~7 TB de armazenamento S3** (raw +
  silver + gold, arredondado).
- Glue Job: extrapolado linearmente de 5M eventos (~600 MB JSONL) para
  1 TB de events = **~8,3× mais dados → ~8,3× mais tempo**.
  Estimativa de tempo para 1 TB: se 600 MB leva ~10 min com 2 workers,
  1.000 MB levaria ~16–17 min; para 1 TB de JSONL bruto (~1.000 MB):
  estimativa de **15–20 min com 2 workers G.1.X**.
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
| S3 Standard (armazenamento) | $0,023/GB-mês (primeiros 50 TB) | [Amazon S3 Pricing](https://aws.amazon.com/s3/pricing/) | Julho 2025 |
| Glue ETL Job (Glue 4.0) | $0,44/DPU-hora | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) | Julho 2025 |
| Glue Crawler | $0,44/DPU-hora (mín. 10 min) | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) | Julho 2025 |
| Glue Data Catalog | Gratuito até 1M objetos/mês | [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/) | Julho 2025 |
| Athena (Engine v3, per-TB) | $5,00/TB escaneado | [Amazon Athena Pricing](https://aws.amazon.com/athena/pricing/) | Julho 2025 |
| S3 PUT requests (ingestão) | $0,005 por 1.000 PUTs | [Amazon S3 Pricing](https://aws.amazon.com/s3/pricing/) | Julho 2025 |
| S3 GET requests (leitura Glue) | $0,0004 por 1.000 GETs | [Amazon S3 Pricing](https://aws.amazon.com/s3/pricing/) | Julho 2025 |

> *Content was rephrased for compliance with licensing restrictions.*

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

Objetivo: comparar o custo e o tempo de consulta da mesma query sobre a
tabela `receita_por_categoria` em dois formatos físicos distintos, usando
exatamente o mesmo volume de dados e a mesma SQL.

**Formato A — Parquet particionado por `category` (formato adotado na gold):**

- Localização: `s3://<bucket>/gold/receita_por_categoria/`
- Formato: Parquet, escrito pelo job PySpark com `mode("overwrite")` e
  particionamento por `category`.
- Layout: um subdiretório por categoria, ex.
  `receita_por_categoria/category=eletronicos/part-0000.parquet`.
- Tabela no Glue: `receita_por_categoria` em `bigdata_db`, registrada pelo
  crawler.

**Formato B — JSON flat (sem particionamento, formato linha por linha):**

- Localização: `s3://<bucket>/experiencias/receita_por_categoria_json/`
- Formato: JSON (um objeto por linha), gravado pela mesma query do job
  ou pelo script `crawl_and_query.sh` (que escreve uma variante JSON no
  prefixo `experiencias/` antes das consultas de comparação).
- Layout: arquivo(s) JSON planos, sem subdiretórios de partição.
- Tabela no Glue: `receita_por_categoria_json` em `bigdata_db`, registrada
  pelo mesmo crawler ou por um `CREATE TABLE` manual no Athena.

**Procedimento para replicar o experimento:**

1. Executar o job normalmente — a gold em Parquet já existe em
   `s3://<bucket>/gold/receita_por_categoria/`.
2. O script `crawl_and_query.sh` grava adicionalmente uma cópia JSON flat
   em `s3://<bucket>/experiencias/receita_por_categoria_json/` sobre os
   mesmos dados de saída do job.
3. No Athena, selecionar o database `bigdata_db` e executar a mesma query
   sobre cada tabela:

```sql
-- Consulta de teste (idêntica nos dois formatos):
SELECT category, SUM(revenue) AS receita_total
FROM receita_por_categoria
GROUP BY category
ORDER BY category ASC;
```

```sql
-- Mesmo SQL no formato JSON:
SELECT category, SUM(revenue) AS receita_total
FROM receita_por_categoria_json
GROUP BY category
ORDER BY category ASC;
```

4. Para cada execução, registrar `DataScannedInBytes` (campo da resposta
   `GetQueryExecution`) e o tempo de execução exibido pelo Athena.

### 3.2 Resultados

| Métrica | Parquet particionado (Formato A) | JSON flat (Formato B) |
|---|---|---|
| Volume escaneado | [MEDIR NO LAB] | [MEDIR NO LAB] |
| Tempo de consulta | [MEDIR NO LAB] | [MEDIR NO LAB] |
| Custo estimado (a $5/TB) | [MEDIR NO LAB] | [MEDIR NO LAB] |

### 3.3 Explicação da diferença esperada

A diferença esperada tem três causas físicas:

**Formato colunar vs. orientado a linha:**
Parquet é um formato colunar: os valores de cada coluna são armazenados
contiguamente. Para uma query que lê apenas `category` e `revenue`, o
Athena lê somente os dois segmentos de coluna correspondentes, ignorando
os demais. JSON (orientado a linha) exige leitura de cada linha completa
para extrair qualquer campo — o Athena escaneia todo o arquivo mesmo para
projeções parciais.

**Compressão:**
Parquet aplica compressão por coluna (Snappy por padrão no PySpark), com
razão de compressão típica de 3–10× sobre dados relacionais. JSON não tem
compressão nativa nos arquivos gerados pelo Spark (a menos que configurado
explicitamente). Para dados numéricos como `revenue`, a diferença de tamanho
é substancial: valores `double` ocupam 8 bytes em Parquet codificado vs.
uma representação de texto variável em JSON.

**Predicate pushdown e eliminação de partição:**
No Formato A (Parquet particionado por `category`), se a query incluir um
filtro `WHERE category = 'eletronicos'`, o Athena acessa apenas o
subdiretório `category=eletronicos/` e ignora todos os demais. No Formato B
(JSON flat), o Athena precisa escanear o arquivo completo para aplicar
qualquer filtro, pois não há metadados de partição.

**Resultado esperado:** o Formato A (Parquet particionado) deve escanear
significativamente menos dados que o Formato B (JSON flat) para a mesma
query — a diferença típica em cenários reais é de **5× a 20×** no volume
escaneado, com impacto proporcional no custo do Athena e redução de 30–70%
no tempo de consulta.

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
