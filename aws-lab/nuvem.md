# Pipeline Big Data na AWS — Documentação de Nuvem

> Documento de referência da Parte B (Nuvem) da prova.
> Cobre: reprodução passo a passo, dimensionamento e custo estimado,
> comparação de organizações físicas no Athena, IAM de menor privilégio
> e contornos do Learner Lab.
> Os números marcados como "medido" vêm da sessão do Learner Lab de
> 2026-12-07 (us-east-1, identidade voclabs, bucket
> `bigdata-prova-1120245-2026`). Marcadores **[MEDIR NO LAB]** indicam o que
> ainda não foi medido (custo real do Athena no console de billing). O destroy foi executado em 2026-12-08 (ver §1.13).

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
recursos `aws_iam_*`. Confirme antes de aplicar. Medido no Lab: 4 recursos a
criar, 0 `aws_iam_*` (o `glue.tf` também declara o `aws_s3_object` `gold/`,
ver §5.5).

> Observação: a cada `terraform plan` o `awscc_s3_bucket` aparece como
> "updated in-place" mesmo sem mudança de código. Foi observado, sem causa
> investigada (aparenta ser drift cosmético do provider awscc); não afeta o
> resultado.

### 1.7 Aplicar a infraestrutura

```bash
terraform -chdir=aws-lab/infra apply -var-file=terraform.tfvars
```

Confirme digitando `yes` quando solicitado. Ao final, o Terraform exibe
os outputs (nome do bucket, ARN da LabRole, nome do database).
Capture o print (evidência `02-apply.png`). O `awscc_s3_bucket` foi criado
em 27 s (medido), ou seja, a SCP não bloqueou o provider awscc (§5.1).

> **Declaração sobre a evidência 02:** o apply real foi rodado numa etapa
> anterior da sessão. O print `02-apply.png` é de uma nova execução de
> `terraform -chdir=aws-lab/infra apply` (idempotente: mostra `Apply
> complete` e os outputs), não do apply que criou os recursos.

```bash
# Confirmar que o bucket existe:
aws s3api head-bucket --bucket <nome-do-bucket-do-output>
# retorno vazio (exit 0) = bucket existe e acessível
```

### 1.8 Upload do script do job para o S3

O Glue só baixa o script principal (`job.py`). Os módulos irmãos
(`context.py`, `io_paths.py`, `transforms.py`, `validation.py`) são
empacotados em um zip e carregados via `--extra-py-files` (já configurado
no `glue.tf`, apontando para `s3://<bucket>/scripts/job_modules.zip`).

Gere o zip e veja os comandos de upload:

```bash
bash aws-lab/scripts/package_job.sh            # gera /tmp/job_modules.zip
```

Suba os dois arquivos (comandos impressos pelo script):

```bash
aws s3 cp aws-lab/job/job.py s3://<bucket>/scripts/job.py
aws s3 cp /tmp/job_modules.zip s3://<bucket>/scripts/job_modules.zip
```

Confirme o upload:

```bash
aws s3 ls s3://<bucket>/scripts/
# deve listar job.py e job_modules.zip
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
se desejada, é manual (`aws s3 ls --summarize` contra `wc -c`). Medido no
Lab: 4 objetos, 887.662.819 B no total (`events.jsonl` 653.947.457;
`features.parquet` 48.019.826; `products.json` 35.255.819; `reviews.jsonl`
150.439.717), tamanhos idênticos aos locais, 5.000.000 de eventos; cerca de
7,5 MiB/s a partir do computador do aluno, ≈ 1 min para o `events.jsonl`. Capture o print do `s3 ls --summarize` ao final (evidência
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
Medido: run de 5.000.000 de eventos `SUCCEEDED` em 239 s, na primeira
execução (sem retentativas); detalhes em §2.1.

### 1.11 Crawler e consulta Athena

```bash
bash aws-lab/scripts/crawl_and_query.sh \
  mercado-gold-crawler \
  <bucket> \
  bigdata_db \
  s3://<bucket>/athena-results/
```

O script:
1. Inicia o crawler `mercado-gold-crawler` e aguarda a conclusão. Em
   seguida confere que as tabelas `receita_por_categoria` e
   `metricas_por_event_type` estão no Catalog; se qualquer uma faltar,
   imprime ERRO e encerra com `exit 1` (sem rodar as consultas).
2. Executa a consulta Q1 (receita por categoria) no Athena, database
   `bigdata_db`, com resultados gravados no prefixo `athena-results/`.
3. Executa também a consulta Q3 (`SELECT SUM(revenue) FROM
   receita_por_categoria`) e imprime `DataScannedInBytes` e o resultado de
   cada consulta. O script **não verifica automaticamente** que o resultado
   é não vazio: ele só falha se a consulta falhar. Conferir o resultado
   impresso é manual (evidência `05-athena-gold-1.png` e `05-athena-gold-2.png`).

Capture o print da consulta com resultado visível (evidência
`05-athena-gold-1.png` e `05-athena-gold-2.png`).

Consulta executada pelo script (também pode ser executada diretamente no
console Athena):

```sql
SELECT category, CAST(revenue AS DECIMAL(18,2)) AS revenue
FROM receita_por_categoria
ORDER BY category ASC;
```

A coluna `revenue` é `double` e o Athena CLI/console a imprime em notação
científica (ex.: `2.531575977E7`); por isso o `CAST` para decimal.

Medido no Lab (workgroup `primary`): Q1 OK; a tabela gold tem ~1 KB e a
consulta escaneou 153 bytes em 778 ms (o Athena cobra no mínimo 10 MB por
consulta). Q3: `SUM(revenue)` = 127.579.287,65, igual ao valor medido
localmente na escala. Requisito 4.5 (receita por categoria no Athena contra
a saída do estágio `sql` local, escala): casa 25766547,13; eletronicos
25745953,17; esporte 25076682,32; livros 25315759,77; moda 25674345,26;
diferença máxima 0,0000 (limite 0,01). As duas tabelas foram criadas pelo
crawler (`TablesCreated=2`), duração 55,6 s no último run (mediana 46,5 s).

### 1.12 Capturar evidências

Siga o checklist completo em `aws-lab/evidencias/README.md`. Em resumo,
os 6 itens obrigatórios (7 arquivos, pois o item 5 tem dois prints do Athena) estão salvos em `aws-lab/evidencias/`:

| Print | Conteúdo |
|---|---|
| `01-sts.png` | `aws sts get-caller-identity` mostrando LabRole/voclabs |
| `02-apply.png` | `terraform apply` com `Apply complete!` |
| `03-s3-raw.png` | `s3 ls --summarize` com `Total Objects: 4` |
| `04-glue-succeeded.png` | Glue Job com status `SUCCEEDED` |
| `05-athena-gold-1.png` | Consulta Athena na gold (print 1 de 2) |
| `05-athena-gold-2.png` | Consulta Athena na gold (print 2 de 2) |
| `06-destroy.png` | `terraform destroy` com `Destroy complete!` |

### 1.13 Destroy obrigatório ao final de cada sessão

Execute o destroy **antes de fechar a sessão do Lab** para evitar custos
adicionais e garantir a recriabilidade do pipeline na sessão seguinte:

```bash
bash aws-lab/scripts/destroy.sh <bucket>
```

O script:
1. Esvazia o bucket, incluindo **todas as versões e delete markers** (o
   bucket tem versionamento; `aws s3 rm --recursive` sozinho não basta, ver
   §5.7).
2. Executa `terraform -chdir=aws-lab/infra destroy -var-file=terraform.tfvars`
3. Verifica que o bucket foi removido: `aws s3api head-bucket` deve retornar
   erro 404.

Capture o print ao final (evidência `06-destroy.png`). O destroy foi executado pelo aluno em 2026-12-08 (print
`06-destroy.png`). A verificação, feita depois, em 2026-12-08 11:28 (-0300) com
credenciais de uma sessão nova, deu: `aws s3api head-bucket` retornou 404;
`aws glue get-job`, `get-crawler` e `get-database` retornaram `EntityNotFound`;
`aws s3 ls` não listou buckets; `terraform state list` veio vazio. A duração e
a saída de texto do destroy não foram registradas (só o print), então não há
tempo medido.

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

Escolha inicial: 2 workers é o mínimo do Glue para `G.1X` com driver mais um
executor, e o job faz join entre eventos e produtos (250.000 produtos). Com
a medição, a escolha se confirmou para este volume: o run de 5.000.000 de
eventos terminou em 239 s na primeira execução, sem retentativa. Spill em
disco não foi inspecionado nas métricas; o que se sabe é que o job passou
sem falha. **Não testamos outras configurações** (1 worker, 4 workers,
`G.2X`), então não há medição comparativa: a tabela abaixo mostra só o
preço de referência por configuração, e as observações sobre trade-off são
raciocínio, não resultado medido.

| Configuração | DPUs | Custo/min (Glue 4.0) | Trade-off (raciocínio, não medido) |
|---|---|---|---|
| 1 worker G.1X | 1 | $0,0073/min | Não testado; menos memória para o join/shuffle |
| **2 workers G.1X** | **2** | **$0,0147/min** | **Adotado; medido: 239 s para 5M de eventos** |
| 4 workers G.1X | 4 | $0,0293/min | Não testado; o dobro do custo por minuto |
| 2 workers G.2.X | 4 | $0,0293/min | Não testado; mais memória por worker |

Cálculo do custo de referência (2 DPUs × $0,44/DPU-h):

```
2 DPUs × $0.44/DPU-h = $0.88/h = $0.0147/min
```

**Medição real** (Glue Job `mercado-etl`, G.1X, 2 workers, Glue 4.0, Lab de
2026-12-07; ambos os runs `SUCCEEDED` na primeira execução):

| Métrica | 50.000 eventos | 5.000.000 eventos |
|---|---|---|
| Tempo de execução (`ExecutionTime`) | 87 s | 239 s |
| `DPUSeconds` | 174 | 478 |
| DPU-horas | 0,0483 | 0,1328 |
| Custo a US$ 0,44/DPU-h | não calculado | ≈ US$ 0,058 |
| lidos / aprovados / rejeitados | 50.000 / 50.000 / 0 | 5.000.000 / 5.000.000 / 0 |

Com 100 vezes mais dados (50 mil para 5 milhões), o tempo cresceu 2,75 vezes
(87 s para 239 s), ou seja, o tempo não escala linearmente nessa faixa. Uma
parte fixa (inicialização do job) é a explicação provável, mas as medições
não a separaram. O run completo custa
centavos. Os dados sintéticos são limpos (0 rejeitados); a quarentena tem 1
arquivo de 900 B, sem registros. A faixa de 5 a 12 min e o custo de ~US$ 0,13
estimados antes da execução ficaram acima do medido (239 s ≈ 4 min; ≈ US$
0,058).

### 2.2 Estimativa de custo para 1 TB por base

> **Aviso (inconsistência conhecida, não corrigida nos itens abaixo):** as
> premissas e o cálculo do Glue Job nesta seção, escritos antes da medição,
> tratam 1 TB de JSONL como "~1.000 MB". 1 TB são cerca de 1.000.000 MB, ou
> seja, ~1.530 vezes os 654 MB do dataset em escala. Esses valores de tempo,
> DPU-horas e custo do Glue estão subestimados em ordens de grandeza. Use a
> extrapolação com o fator medido, logo abaixo, no lugar deles.

**Extrapolação com o fator medido (linear, não validada):** o Lab mediu 239 s
para 654 MB de JSONL (≈ 0,37 s/MB) e 478 DPU-s (≈ 0,73 DPU-s/MB) com 2
workers G.1X. Aplicando esse fator linearmente a 1 TB de JSONL (≈ 1.000.000
MB), o `events` levaria da ordem de 365.000 s (≈ 101 h) com a mesma
configuração, ou ≈ 730.000 DPU-s (≈ 203 DPU-h; ≈ US$ 89 a US$ 0,44/DPU-h). É
uma extrapolação linear que **não foi validada**: o teste 50k para 5M já
mostrou que o tempo não é linear em escala pequena, e com 1 TB seria preciso
mais workers (o que reduz o tempo, não os DPU-s) e haveria efeitos de shuffle
e de join que não foram medidos. O Glue não foi executado com 1 TB.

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

**Medições reais (o que o Lab mediu e o que ficou sem medição):**

| Métrica | Estimativa anterior | Valor observado |
|---|---|---|
| Tempo do job com 1 TB de events | ~20 min (subestimado, ver aviso) | não medido; extrapolação linear acima |
| Tempo do job com 654 MB (5M eventos) | 5–12 min | 239 s (medido) |
| DPU-horas do run de 5M | ~0,3 DPU-h | 0,1328 DPU-h (478 DPU-s, medido) |
| Custo do run de 5M | ~$0,13 | ≈ US$ 0,058 (medido em DPU-s, a US$ 0,44/DPU-h) |
| Volume escaneado por consulta Athena na gold | ~500 MB | 153 bytes na Q1 (medido); cobrança mínima de 10 MB |
| Custo real do Athena no console de billing | ~$0,025 | **[MEDIR NO LAB]** |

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
`aws athena get-query-execution`). Foi executado no Lab em 2026-12-07 (resultados em §3.2).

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

Medidos no Lab (2026-12-07) com `compare_physical.sh`, sobre a mesma tabela
(silver, 5.000.000 de linhas), consulta `SELECT SUM(price) FROM <tabela>
WHERE event_type='purchase'`:

| Métrica | A: Parquet sem partição | B: Parquet por `event_type` | C: JSON em linhas |
|---|---|---|---|
| Arquivos | 1 | 3 (`event_type=add_to_cart/`, `purchase/`, `view/`) | 1 (`.gz`) |
| Tamanho em S3 (B) | 99.034.156 | 99.948.294 | 89.537.140 |
| `DataScannedInBytes` | 11.533.739 | 1.255.614 | 89.537.136 |
| Tempo (`EngineExecutionTimeInMillis`, ms) | 1.370 | 910 | 15.852 |
| Tempo total (`TotalExecutionTimeInMillis`, ms) | 1.714 | 1.122 | 16.050 |
| Custo a US$ 5/TB (mín. 10 MB por consulta) | cobraria 11,53 MB | cobraria o mínimo de 10 MB (escaneou 1,26 MB) | cobraria 89,5 MB |

Razões de bytes escaneados: C/A = 7,76x; A/B = 9,19x; C/B = 71,3x. Razões de
tempo total: C/A = 9,4x; A/B = 1,5x. Em todos os casos o custo absoluto é de
centavos de dólar ou menos; a diferença relevante é a proporção, que em
escala de 1 TB viraria diferença de dinheiro.

> **Nota sobre o GZIP:** o CTAS do Athena grava JSON com compressão GZIP por
> padrão. Por isso C é um **único arquivo `.gz`**, não divisível, com 89,5
> MB, e foi lido em 1 thread (16 s). Isso **não** é o mesmo que "JSON puro":
> o `events.jsonl` local tem 653.947.457 B sem compressão. A comparação C
> contra A e B mede, portanto, JSON comprimido e não divisível contra
> Parquet, não JSON puro.

### 3.3 Explicação dos resultados

**Formato colunar (C contra A):** C escaneou 89.537.136 B, praticamente o
arquivo inteiro (89.537.140 B), porque o JSON em linhas obriga a ler e
descomprimir todas as linhas para chegar a `event_type` e `price`. A
escaneou 11.533.739 B dos 99.034.156 B da tabela (cerca de 11,6%): o Parquet
guarda cada coluna em segmentos próprios e a consulta só precisa de duas.
Daí 7,76x menos bytes, e 9,4x menos tempo total (1,7 s contra 16 s). Parte
dessa diferença de tempo vem de o `.gz` não ser divisível: o Athena leu o
arquivo em uma única thread. Com JSON puro e dividido em vários arquivos o
resultado poderia ser diferente; isso não foi medido.

**Poda de partição (A contra B):** em B, o filtro `event_type = 'purchase'`
faz o Athena ler só o diretório `event_type=purchase/`, que concentra 500.338
dos 5.000.000 de eventos (cerca de 10%, `docs/fundamentos.md`), e só a coluna
`price`. Resultado: 1.255.614 B escaneados, 9,19x menos que A, e tempo total
de 1.122 ms contra 1.714 ms (1,5x). O ganho de bytes é bem maior que o de
tempo porque, com esse volume, o tempo fica dominado por custos fixos da
consulta; a economia de bytes é a que cresce com a escala. B ocupa um pouco
mais em S3 que A (99.948.294 B contra 99.034.156 B) por ter 3 arquivos e
metadados próprios; a causa exata dessa diferença não foi investigada. Pelo
mínimo de 10 MB por consulta, B seria cobrada pelo mínimo, não pelos 1,26 MB.

**Argumento medido localmente (não é resultado do Athena):** para os mesmos
5.000.000 de eventos, `events.jsonl` tem 653.947.457 B e `events.parquet` tem
88.591.951 B, uma razão de 7,38x (`docs/fundamentos.md`). A razão de bytes
escaneados C/A no Athena (7,76x) tem ordem de grandeza parecida, mas os dois
números medem coisas diferentes (C é GZIP, a razão local é JSON sem
compressão contra Parquet).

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

**Confirmação medida no Lab (2026-12-07):** o primeiro `apply` criou o
`awscc_s3_bucket` em 27 s, ou seja, a SCP não bloqueou o provider awscc, o
que confirma a decisão de usar awscc. O `aws_s3_bucket` nativo **não foi
testado no Lab**; o bloqueio dele é o que a documentação pública e a
literatura relatam (fontes abaixo), não algo que medimos.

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

**Verificação (medida no Lab):** `terraform plan` com as credenciais da
sessão listou 4 recursos a criar e 0 `aws_iam_*`. A cada `plan`, o
`awscc_s3_bucket` aparece como "updated in-place" sem mudança de código;
observado, sem causa investigada (aparente drift cosmético do provider
awscc), sem efeito no resultado.

### 5.5 Falha 1 — Glue Crawler exige que o prefixo `gold/` exista

- **Restrição:** o `apply` falhou em `aws_glue_crawler` com
  `InvalidInputException: Unable to validate s3 target s3://<bucket>/gold/
  because: Not Found (404)`. O Glue valida o alvo na criação e exige que o
  prefixo já exista; um bucket novo não tem `gold/` antes do job rodar.
- **Contorno:** `aws_s3_object` `gold/` no Terraform (já em `glue.tf`),
  criado antes do crawler.
- **Impacto:** um objeto vazio de marcação de prefixo a mais na infra; nenhum
  efeito no restante do pipeline.

### 5.6 Falha 2 — crawler com um alvo juntou as duas tabelas gold em uma

- **Restrição:** descoberta ao rodar o crawler. Com **um** alvo
  `s3://<bucket>/gold/` e `TableGroupingPolicy=CombineCompatibleSchemas`, o
  crawler criou **uma** tabela `gold` misturando as colunas das duas tabelas
  (mais `partition_0`), e as consultas deram `TABLE_NOT_FOUND` para
  `receita_por_categoria`.
- **Contorno:** dois `s3_target` (`gold/receita_por_categoria/` e
  `gold/metricas_por_event_type/`), sem política de agrupamento (já em
  `glue.tf`). A tabela errada foi apagada com `aws glue delete-table`; o
  crawler então criou 2 tabelas (`TablesCreated=2`), duração 55,6 s no
  último run (mediana 46,5 s).
- **Impacto:** o `crawl_and_query.sh` agora confere as duas tabelas no
  Catalog e falha com `exit 1` se faltar alguma, em vez de seguir para
  consultas que falhariam.

### 5.7 Versionamento do bucket e `destroy.sh`

- **Restrição:** o bucket tem versionamento. `aws s3 rm --recursive` só cria
  delete markers e deixa as versões antigas; o bucket não esvazia, e a
  remoção do bucket falharia.
- **Contorno:** o `destroy.sh` passou a apagar todas as versões e delete
  markers antes do `terraform destroy`.
- **Impacto:** passo extra no destroy. O destroy foi executado em 2026-12-08
  e verificado (bucket 404; job, crawler e database inexistentes). A duração
  não foi registrada (só o print `06-destroy.png`).

### 5.8 Job Glue: módulos irmãos e argumentos

- **Restrição:** o Glue baixa só o `job.py`; o job importa módulos irmãos. E
  o `getResolvedOptions` só deve pedir os argumentos que o Terraform passa
  (`JOB_NAME`, `RAW_PREFIX`, `OUTPUT_PREFIX`).
- **Contorno:** `--extra-py-files` com `job_modules.zip` e a lista de
  argumentos ajustada. Ambos foram achados por leitura do código e
  corrigidos **antes** do primeiro run; não houve falha no Lab por isso.
- **Impacto:** o zip precisa ser regenerado (`package_job.sh`) e enviado a
  cada mudança nos módulos.

### 5.9 Outros limites e pendências

- Medido no Lab: o pipeline completo (apply, ingestão, job 5M, crawler,
  Athena, experimento) levou cerca de 35 minutos de relógio, numa sessão
  iniciada por volta das 22:30, bem abaixo das 4 h do Lab.
- O `awscc_s3_bucket` aparece como "updated in-place" em todo `plan`
  (ver §5.4).
- Custo real do Athena no console de billing: **[MEDIR NO LAB]**.
- Destroy: executado em 2026-12-08 e verificado (bucket 404; job, crawler e
  database `EntityNotFound`; `terraform state list` vazio). Duração não
  registrada (só o print `06-destroy.png`).
