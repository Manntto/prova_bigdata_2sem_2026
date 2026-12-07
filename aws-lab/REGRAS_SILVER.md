# REGRAS_SILVER — Regras de validação da camada silver

Documento de referência das regras de validação aplicadas pelo job Glue
PySpark (e pela execução local do mesmo script) sobre os eventos lidos da
camada `raw`, conforme o **Requirement 3** do spec `aws-bigdata-pipeline`.
O job processa os eventos em lotes; todas as regras abaixo valem **dentro
do mesmo lote processado**.

---

## 1. Tabela de tipos da silver

Os registros aprovados são gravados em `silver/` no formato **Parquet** com
o seguinte schema:

| Coluna       | Tipo Spark | Origem / restrição                                      |
|--------------|------------|---------------------------------------------------------|
| `event_id`   | string     | campo `event_id` do JSON de origem                      |
| `user_id`    | string     | campo `user_id` do JSON de origem                      |
| `product_id` | string     | campo `product_id` do JSON de origem                   |
| `event_type` | string     | domínio {`view`, `add_to_cart`, `purchase`} (regra R4) |
| `price`      | double     | campo `price` do JSON de origem (> 0, regra R5)         |
| `event_time` | timestamp  | derivado de `ts` (epoch em **segundos**, UTC)          |

Derivação de `event_time`: `event_time = to_timestamp(from_unixtime(ts))`
com fuso UTC. Campos ausentes no registro de origem entram como nulos e
são tratados pela regra R2.

---

## 2. Ordem de aplicação das regras

As verificações são aplicadas na ordem fixa **R1 → R2 → R3 → R4 → R5**.
A primeira violação vence: cada registro rejeitado recebe no campo
`motivo_rejeicao` o nome de **uma única** regra — a primeira que ele viola
na ordem acima. Exemplo: um registro com `price` não numérico (R1) e
`event_type` fora do domínio (R4) é rejeitado com motivo `tipagem_invalida`
(R1), sem avaliação posterior. Um registro só é aprovado quando não viola
nenhuma das cinco regras.

Motivos usados no campo `motivo_rejeicao`:
`tipagem_invalida`, `nulo_obrigatorio`, `duplicidade_event_id`,
`dominio_event_type`, `preco_invalido`.

---

## 3. Regras

### R1 — Tipagem

- **Definição:** todo campo do registro deve ser conversível ao tipo alvo
  da tabela silver (seção 1).
- **Campos a que se aplica:** `event_id`, `user_id`, `product_id`,
  `event_type` (string), `price` (double) e `ts` (epoch segundos, base de
  `event_time`).
- **Critério de rejeição:** o valor não pode ser convertido ao tipo alvo —
  por exemplo, `price` com valor `"abc"` ou lista, `ts` não inteiro
  positivo, ou campo com tipo estrutural (objeto/array) onde se espera
  escalar.
- **Tratamento do rejeitado:** registro gravado na quarentena (seção 4)
  com `motivo_rejeicao = "tipagem_invalida"` e excluído da silver.

### R2 — Nulos obrigatórios

- **Definição:** os campos obrigatórios devem estar presentes e com valor
  não nulo/não vazio.
- **Campos a que se aplica:** `event_id`, `event_type`, `event_time`
  (derivado de `ts`), `price`.
- **Critério de rejeição:** qualquer desses campos nulo, ausente no JSON de
  origem, ou string vazia/whitespace.
- **Tratamento do rejeitado:** registro gravado na quarentena com
  `motivo_rejeicao = "nulo_obrigatorio"` e excluído da silver.

### R3 — Duplicidade de `event_id` no mesmo lote

- **Definição:** o `event_id` deve ser único dentro do lote processado.
- **Campos a que se aplica:** `event_id`.
- **Critério de rejeição:** dois ou mais registros do lote com o mesmo
  `event_id`.
- **Tratamento do rejeitado:** apenas o **primeiro** registro (ordem de
  leitura do lote) é aprovado; os demais são gravados na quarentena com
  `motivo_rejeicao = "duplicidade_event_id"`. A ordem de leitura é
  preservada por índice de leitura do DataFrame antes da validação.

### R4 — Domínio de `event_type`

- **Definição:** o `event_type` deve pertencer ao domínio permitido.
- **Campos a que se aplica:** `event_type`.
- **Domínio:** {`view`, `add_to_cart`, `purchase`}.
- **Critério de rejeição:** `event_type` fora do domínio (incluindo
  variações de caixa não exatas, ex. `"View"`, `" Purchase "`, ou valores
  como `"refund"`).
- **Tratamento do rejeitado:** registro gravado na quarentena com
  `motivo_rejeicao = "dominio_event_type"` e excluído da silver.

### R5 — Preço

- **Definição:** o `price` deve ser numérico e estritamente positivo.
- **Campos a que se aplica:** `price`.
- **Critério de rejeição:** `price <= 0` (zero ou negativo) ou valor não
  numérico. Nota: valor não numérico já é capturado por R1 (tipagem) pela
  ordem de aplicação; R5 cobre explicitamente o caso numérico inválido e
  registra a regra quando é a primeira violação aplicável.
- **Tratamento do rejeitado:** registro gravado na quarentena com
  `motivo_rejeicao = "preco_invalido"` e excluído da silver.

---

## 4. Quarentena

**Localização:**

- AWS: `s3://<bucket>/silver/quarentena/`
- Execução local: `<dir-saida>/silver/quarentena/` (mesma estrutura
  relativa de prefixos).

**Formato:** Parquet.

**Schema:** todas as colunas originais do registro (campos de origem do
raw, na representação em que foram lidos) acrescidas de:

| Coluna           | Tipo      | Conteúdo                                              |
|------------------|-----------|-------------------------------------------------------|
| `motivo_rejeicao`| string    | nome da regra violada (seção 2)                       |
| `processado_em`  | timestamp | data e hora do processamento do lote                  |

**Deduplicação:** a quarentena também é deduplicada por `event_id` —
cada registro rejeitado aparece **no máximo uma vez** por lote processado.
Se um mesmo `event_id` rejeitado apareceria mais de uma vez na quarentena,
apenas a primeira ocorrência (ordem de leitura) é gravada.

---

## 5. Contagens de lote

Ao concluir o processamento de cada lote, o job registra em log de
execução:

- `lidos`: total de registros lidos do `raw` no lote;
- `aprovados`: registros gravados na silver;
- `rejeitados`: registros gravados na quarentena.

Invariantes: `lidos = aprovados + rejeitados` (nenhum registro é perdido
nem duplicado) e nenhum `event_id` rejeitado aparece na silver.
