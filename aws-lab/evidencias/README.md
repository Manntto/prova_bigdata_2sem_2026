# Evidências da execução na AWS — Learner Lab

> **A captura destes prints é [SOMENTE NO LAB]**: cada arquivo PNG abaixo só
> é gerado durante uma sessão do AWS Academy Learner Lab. Este README é o
> checklist: o que capturar, o comando exato, o que precisa estar visível,
> o critério de aceite e como mascarar dados sensíveis.

## Regras comuns a todos os prints

- **Data e hora visíveis** em todos os prints: capture o terminal com o
  timestamp do comando (por exemplo, inclua um `date` imediatamente antes,
  ou capture a janela com o relógio do sistema visível) ou, no console, o
  horário exibido no cabeçalho/evento.
- **Número da conta e chaves de acesso MASCARADOS** (parcialmente ocultos):
  - conta AWS: mostrar apenas os primeiros dígitos, por exemplo
    `987654xxxxxx` — cubra com um retângulo preto no editor de imagens
    (GIMP, Snipping Tool + desenho, ou similar);
  - chaves de acesso (`aws_access_key_id`, `aws_secret_access_key`) e o
    token da sessão: NUNCA aparecem em print — se o terminal as exibir
    (por exemplo, ao rodar `env | grep AWS`), cubra os valores antes de
    salvar. O `aws sts get-caller-identity` **não** imprime chaves, apenas
    o ARN com a conta: mascare a conta no ARN como acima.
- **Região `us-east-1` visível em pelo menos um print**: garanta no item 1
  (`export AWS_DEFAULT_REGION=us-east-1` + `aws configure get region` no
  mesmo print) e/ou no console do Glue/Athena (canto superior direito).
- **Sessão do Learner Lab identificável**: a identidade do item 1 deve ser
  `LabRole` ou o usuário `voclabs` (arn contendo `:assumed-role/LabRole`
  ou `voclabs`); se possível, capture também a janela do *Vocareum/AWS
  Academy* com a sessão aberta ao fundo.
- Nomeie os arquivos conforme a tabela abaixo e salve-os nesta pasta
  (`aws-lab/evidencias/`), em PNG.
- Se alguma etapa falhar, registre também o print de erro (seção "Print de
  erro" abaixo) **antes** de executar o `terraform destroy`.

## Tabela requisito ↔ evidência

| # | Requisito (spec) | Evidência | Arquivo |
|---|---|---|---|
| 1 | 6.4(a) — identidade LabRole/voclabs | `sts get-caller-identity` | `01-sts.png` |
| 2 | 6.4(b) — provisionamento | `terraform apply` concluído | `02-apply.png` |
| 3 | 6.4(c) — ingestão raw em escala | `s3 ls --recursive --summarize` | `03-s3-raw.png` |
| 4 | 6.4(d) — Glue Job SUCCEEDED | run do job com status SUCCEEDED | `04-glue-succeeded.png` |
| 5 | 6.4(e) — consulta gold no Athena | SELECT receita por categoria | `05-athena-gold-1.png`, `05-athena-gold-2.png` |
| 6 | 6.4(f) — destruição | `terraform destroy` concluído | `06-destroy.png` |
| E | 6.6 — erro em etapa (se ocorrer) | mensagem de erro da etapa | `erro-<etapa>.png` |

---

## 1. Identidade da sessão (`01-sts.png`)

**Comando exato:**

```bash
export AWS_DEFAULT_REGION=us-east-1
aws configure get region
aws sts get-caller-identity
```

**O que deve estar visível:**

- Saída JSON com `"Arn"` contendo `assumed-role/LabRole` ou `voclabs`
  (identidade do Learner Lab);
- a região `us-east-1` (saída de `aws configure get region`);
- a data/hora da captura.

**Mascaramento:** cobrir os dígitos da conta no `"Account"` e no `"Arn"`
(ex.: `123456xxxxxx`).

**Critério de aceite:** o ARN exibe `LabRole`/`voclabs`, a região
`us-east-1` aparece no mesmo print e a conta está mascarada.

## 2. `terraform apply` concluído (`02-apply.png`)

**Comando exato:**

```bash
cd aws-lab/infra
terraform init
terraform apply -var-file=terraform.tfvars
```

(confirme o plano digitando `yes`).

**Atenção (declarar no `nuvem.md`):** o apply real, que criou os recursos,
foi rodado numa etapa anterior da sessão. Por isso o print deve ser de uma
nova execução de `terraform -chdir=aws-lab/infra apply -var-file=terraform.tfvars`,
que é idempotente: mostra `Apply complete` (sem recursos novos) e os
outputs. Isso já está declarado no `nuvem.md` (§1.7); o print não deve ser
apresentado como o apply de criação.

**O que deve estar visível:**

- as linhas finais `Apply complete!` (no re-apply idempotente, sem recursos
  novos; no apply de criação seria `N added`);
- os `output`s do Terraform (nome do bucket, ARN da LabRole, database);
- data/hora do terminal.

**Mascaramento:** se o ARN da LabRole (com a conta) aparecer no output,
cobrir os dígitos da conta.

**Critério de aceite:** `Apply complete!` com zero recursos destruídos, sem
erro, e os outputs visíveis.

## 3. Dataset em escala no S3 (`03-s3-raw.png`)

**Comando exato** (substitua `<bucket>` pelo output do apply):

```bash
aws s3 ls s3://<bucket>/raw/ --recursive --summarize
```

**O que deve estar visível:**

- exatamente 4 objetos em `raw/` (events, products, reviews, features);
- o total de objetos (`Total Objects: 4`) e o tamanho total
  (`Total Size: ...`) — o volume do dataset em escala;
- data/hora.

**Mascaramento:** nenhum dado sensível esperado; se o nome do bucket contiver
a conta, trocar por `<bucket>` antes de salvar.

**Critério de aceite:** `Total Objects: 4` com tamanho total compatível com o
Dataset_Escala (5 milhões de eventos).

## 4. Glue Job `SUCCEEDED` (`04-glue-succeeded.png`)

**Comando exato (CLI):**

```bash
# pegar o id do run mais recente:
aws glue get-job-runs --job-name mercado-etl --query 'JobRuns[0].Id'

aws glue get-job-run --job-name mercado-etl --run-id <id> \
  --query 'JobRun.[JobRunState,StartedOn,CompletedOn,ExecutionTime,DPUSeconds]'
```

Alternativa: console Glue → Jobs → runs do job, com a linha do run exibindo
**SUCCEEDED** (barrinha verde), a duração e o horário.

**O que deve estar visível:**

- o estado `SUCCEEDED` do run do Glue Job (Glue 4.0, `glueetl`);
- horários de início/fim (StartedOn/CompletedOn);
- no console: a região `us-east-1` no canto superior direito.

**Mascaramento:** cobrir a conta, se visível na URL/barra do console.

**Critério de aceite:** `JobRunState: SUCCEEDED` para o run do job sobre o
Dataset_Escala.

## 5. Consulta Athena na gold (`05-athena-gold-1.png` e `05-athena-gold-2.png`)

**Comando/ação exata** (console Athena, database `bigdata_db`, ou via CLI):

```sql
SELECT category, CAST(revenue AS DECIMAL(18,2)) AS revenue
FROM receita_por_categoria
ORDER BY category ASC;
```

**O que deve estar visível:**

- a consulta SQL acima no editor;
- o **resultado não vazio** (linhas com `category` e `revenue`, 2 casas
  decimais; o `CAST` evita a notação científica, ex. `2.531575977E7`);
- `Data scanned` e o tempo de consulta exibidos pelo Athena;
- a região `us-east-1` e o database `bigdata_db` selecionados;
- data/hora.

**Mascaramento:** cobrir a conta se visível na URL do console.

**Critério de aceite:** resultado não vazio com ao menos 1 linha de
categoria/receita, ordenado por categoria.

## 6. `terraform destroy` concluído (`06-destroy.png`)

**Comando exato:**

```bash
bash aws-lab/scripts/destroy.sh <bucket>
# O script esvazia o bucket (todas as versões e delete markers, pois o
# bucket tem versionamento) e então roda:
#   terraform -chdir=aws-lab/infra destroy -var-file=terraform.tfvars
```
O destroy foi executado em 2026-12-08 (ver "Estado das evidências", no fim deste arquivo).

**O que deve estar visível:**

- as mensagens de remoção de objetos, versões e delete markers do bucket e
  as linhas finais `Destroy complete! Resources: N destroyed.`;
- a verificação de que o bucket saiu (`aws s3api head-bucket` falhando /
  404, se incluída no script);
- data/hora.

**Mascaramento:** cobrir a conta se aparecer no ARN da LabRole durante o
destroy.

**Critério de aceite:** `Destroy complete!` com o bucket esvaziado e
removido, sem erro.

---

## Print de erro (se alguma etapa falhar)

Se qualquer etapa (ingestão, Glue Job, crawler, Athena, destroy) falhar na
sessão, capture **antes do `terraform destroy`**:

1. a mensagem de erro completa no terminal (ou console), incluindo o
   traceback/status `FAILED` e o horário;
2. o comando que falhou visível na mesma tela.

Salve como `erro-<etapa>.png` (ex.: `erro-glue-run.png`,
`erro-ingestao.png`) e descreva em uma linha, no rodapé deste README, a
etapa e a causa. Isso atende o Req. 6.6 (registro do erro antes da
destruição) e permite reexecutar a etapa na sessão seguinte.

## Como mascarar (passo a passo)

1. Abra o PNG em um editor (GIMP, Paint, Preview ou ferramenta de captura
   com desenho).
2. Desenhe um retângulo opaco sobre os dígitos da conta AWS e sobre
   qualquer chave/token visível.
3. Confira que data/hora e região continuam legíveis.
4. Salve em PNG (sem perda) com o nome da tabela acima.

## Estado das evidências

Atualizado em 2026-12-08. Os prints são do aluno e foram conferidos por ele
quanto à máscara (conta e chaves) e à data/hora. A IA que redigiu este texto
não consegue ver imagens e não verificou o conteúdo dos arquivos PNG.

| Item | Arquivo salvo | Data | Observação |
|---|---|---|---|
| 1. Identidade (STS) | `01-sts.png` | 2026-12-08 | |
| 2. `terraform apply` | `02-apply.png` | 2026-12-08 | É de um re-apply idempotente, como declarado em `nuvem.md` §1.7. |
| 3. Dados raw no S3 | `03-s3-raw.png` | 2026-12-08 | |
| 4. Glue Job `SUCCEEDED` | `04-glue-succeeded.png` | 2026-12-08 | |
| 5. Consulta Athena na gold | `05-athena-gold-1.png`, `05-athena-gold-2.png` | 2026-12-08 | Dois prints para o mesmo item. |
| 6. `terraform destroy` | `06-destroy.png` | 2026-12-08 | Destroy executado. Verificado depois, em 2026-12-08 11:28 (-0300), em sessão nova: `head-bucket` 404; job, crawler e database `EntityNotFound`; `aws s3 ls` sem buckets; `terraform state list` vazio. Duração e saída de texto não registradas (só o print). |

Pendência restante: o custo real do Athena no console de billing
(**[MEDIR NO LAB]**).
