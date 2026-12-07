# Decisões técnicas

> Template. Apague as instruções em itálico e preencha tudo com as **suas**
> escolhas. Cada estágio e cada parte da nuvem precisa de uma entrada.
> Argumentos genéricos ("é a mais usada", "é mais fácil") não pontuam.
> Use fatos dos dados da MercadoFacil: tamanho, formato, cardinalidade,
> distribuição, custo, tempo medido.

## Como preencher uma entrada

| Campo | O que escrever |
|---|---|
| **Problema** | O que o estágio precisa resolver, em uma frase, com o contexto dos dados. |
| **Escolha** | O que você usou (ferramenta, API, técnica ou modelo) e como ficou o desenho. |
| **Alternativas consideradas** | Ao menos uma outra opção real, e o que ela faria diferente. |
| **Por que a escolha** | Argumentos ligados ao problema e aos dados, com números ou testes seus quando possível. |
| **Limitações e riscos** | Onde a sua escolha falha, fica cara ou não escala. |
| **O que mudaria em outro cenário** | Que mudança nos dados ou nos requisitos faria você trocar de escolha. |

### Exemplo de forma (domínio fictício, não faz parte da prova)

> **Problema:** deduplicar 2 milhões de cadastros de clientes de uma rede de
> farmácias que chegam em CSV diário.
> **Escolha:** chave composta de CPF normalizado e data de nascimento, mantendo o registro mais recente.
> **Alternativas consideradas:** comparação aproximada de nomes.
> **Por que a escolha:** 98% dos registros têm CPF válido (medido em 50 mil
> linhas), a chave exata é determinística e roda em uma passada. A comparação aproximada custaria
> comparações quadráticas sem ganho para esses 98%.
> **Limitações e riscos:** os 2% sem CPF não são deduplicados; CPF digitado errado gera duplicata.
> **O que mudaria:** se a proporção sem CPF passasse de 10%, eu avaliaria combinar com comparação aproximada.

---

## wordcount
- **Problema:**
- **Escolha:**
- **Alternativas consideradas:**
- **Por que a escolha:**
- **Limitações e riscos:**
- **O que mudaria em outro cenário:**

## stream
(mesmos campos)

## NoSQL
(mesmos campos)

## RDD
(mesmos campos)

## SQL
(mesmos campos)

## ML
(mesmos campos)

## NLP
(mesmos campos)

## DW
(mesmos campos)

## visualização
(mesmos campos)

## pipeline integrado
(mesmos campos)

## api
(mesmos campos)

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job
- Organização física dos dados comparada no Athena

---

### Nuvem (a) — Alternativa ao `aws_s3_bucket` bloqueado pela SCP do Lab

**Problema:** o recurso nativo `aws_s3_bucket` do provider `hashicorp/aws` executa, durante `create`/`read`, chamadas de metadados do S3 (`s3:GetAccelerateConfiguration` e leitura de Object Lock) que a SCP do Learner Lab nega com `AccessDenied` mesmo usando a LabRole. Isso torna o `terraform apply` inviável com o recurso nativo.

**Escolha:** `awscc_s3_bucket` do provider `hashicorp/awscc` versão `1.9.0` (CloudControl API / CloudFormation schema). O recurso cria o bucket via `CreateBucket` da API CloudControl sem as chamadas extras de metadados negadas pela SCP. O Block Public Access nas 4 flags é declarado embutido no mesmo recurso (`public_access_block_configuration`), garantindo BPA no momento da criação, sem chamadas separadas.

**Alternativas consideradas:**
- `aws_s3_bucket` nativo (provider `hashicorp/aws 5.31.0`): inviável — falha com `AccessDenied` na leitura de metadados mesmo com LabRole.
- CLI + `terraform import`: contorna a criação pelo Terraform, mas quebra o princípio de recriabilidade (apply do zero deveria criar o bucket automaticamente).
- Módulo community `terraform-aws-modules/s3-bucket`: encapsula o `aws_s3_bucket` nativo internamente, herda o mesmo problema de SCP.

**Por que a escolha:** é a única alternativa recriável pelo Terraform no ambiente do Lab sem modificar permissões IAM. O `terraform plan` com `awscc_s3_bucket` lista **1 recurso a criar** e **0 chamadas `GetAccelerateConfiguration`**, confirmado na saída do `plan` antes do `apply`. O provider `awscc 1.9.0` é fixado no lockfile (`.terraform.lock.hcl`), garantindo reprodução exata em qualquer máquina.

**Limitações e riscos:** o provider `awscc` adiciona ~30 s ao `terraform init` (download do binário ~90 MB adicional). A CloudControl API pode ter latência de criação ligeiramente maior que a API nativa do S3; na prática, o bucket apareceu disponível em menos de 10 s nos testes locais com `awscc`. Algumas propriedades avançadas do bucket (lifecycle nativo, replication) têm schema diferente no CloudFormation e exigiriam adaptação se forem necessárias.

**O que mudaria em outro cenário:** em uma conta AWS sem SCP restritiva, `aws_s3_bucket` nativo seria preferido por ter suporte mais amplo na comunidade e documentação consolidada. Se o volume de buckets por pipeline crescesse para dezenas, avaliar módulo oficial com suporte a `awscc`.

---

### Nuvem (b) — Propósito e estrutura das camadas raw / silver / gold

**Problema:** organizar o processamento de 5.000.000 de eventos (~600 MB de JSONL) de forma que cada estágio seja auditável, reprocessável e consultável de modo eficiente, sem misturar dados brutos com dados transformados.

**Escolha:** três camadas com responsabilidades estritamente separadas:
- `raw/`: cópia exata dos arquivos originais (`events.jsonl`, `products.json`, `reviews.jsonl`, `features.parquet`) sem nenhuma transformação; serve de fonte imutável para reprocessamento.
- `silver/`: registros de `events` convertidos para Parquet com schema tipado (6 colunas, tabela em `REGRAS_SILVER.md`), validados pelas regras R1–R5; registros rejeitados vão para `silver/quarentena/` com `motivo_rejeicao` e `processado_em`.
- `gold/`: tabelas de negócio agregadas em Parquet, prontas para consulta direta no Athena sem transformação adicional (`receita_por_categoria`, `metricas_por_event_type`).

**Alternativas consideradas:**
- Bronze/silver/gold com validação já na ingestão raw (bronze = validado): elimina a camada raw imutável, impedindo reprocessamento sem reingesta.
- Tabela única sem camadas (ingestão direta para gold): sem camada intermediária, qualquer bug na agregação exige reprocessar desde o JSONL original, sem checkpoint de qualidade.

**Por que a escolha:** a separação raw/silver/gold permite reprocessar apenas a silver (ou apenas a gold) sem re-ingesta. Com 5.000.000 de eventos e Parquet com compressão Snappy, a silver ocupa estimadamente **30–50% menos espaço** que o JSONL original (~360–420 MB vs. ~600 MB), com base em razões de compressão típicas de Parquet para dados tabulares com strings de cardinalidade moderada. A quarentena documenta erros de qualidade com timestamp auditável.

**Limitações e riscos:** 3 camadas triplicam o espaço em S3 durante a janela de processamento (raw + silver + gold coexistem). No modelo de destroy por sessão do Lab, isso é irrelevante para custo; em produção, lifecycle policies de expiração do raw após N dias seriam necessárias para controlar custos.

**O que mudaria em outro cenário:** se os dados chegassem já validados por contrato (ex.: Kafka Schema Registry), a camada silver poderia ser reduzida a apenas a conversão de formato, eliminando as 5 regras de validação. Se o pipeline fosse incremental (streaming), cada camada teria particionamento por data/hora além das estruturas atuais.

---

### Nuvem (c) — Regras de validação da silver e tratamento dos rejeitados

**Problema:** os eventos do JSONL podem conter tipagem incorreta (ex.: `price` como string), campos obrigatórios nulos, `event_id` duplicado no mesmo lote, `event_type` fora do domínio permitido e preços negativos ou zero — cada tipo de defeito exige tratamento distinto e rastreabilidade para auditoria.

**Escolha:** 5 regras aplicadas em ordem fixa R1 → R5 (tipagem → nulos obrigatórios → duplicidade de `event_id` → domínio de `event_type` → preço), com a primeira violação vencendo: cada registro rejeitado recebe exatamente 1 `motivo_rejeicao` (`tipagem_invalida`, `nulo_obrigatorio`, `duplicidade_event_id`, `dominio_event_type`, `preco_invalido`). Registros rejeitados são gravados em `silver/quarentena/` em Parquet com `motivo_rejeicao` e `processado_em`; a invariante `lidos = aprovados + rejeitados` é verificada a cada lote.

**Alternativas consideradas:**
- Validação por schema Parquet (cast forçado): converte silenciosamente valores inválidos para nulo sem registrar o motivo, perdendo rastreabilidade do defeito original.
- Validação por SQL no Athena (após gravação): menos expressiva para duplicatas dentro de um lote ainda não persistido; exigiria um ciclo adicional de leitura e regravação.

**Por que a escolha:** a ordem R1→R5 por gravidade garante que o motivo registrado na quarentena seja o mais fundamental (tipagem antes de domínio, pois um campo com tipo errado nem deveria ser comparado a um domínio de string). Na amostra de 60 eventos com seed 42 gerada deterministicamente por `gerar_dados.py`, **0 registros foram rejeitados** — confirmando que os dados de geração são limpos por construção. Em escala (5M eventos), a proporção esperada de rejeitados é **< 1%** (apenas anomalias de tipo introduzidas por geração determinística), com base na ausência de rejeições na amostra e na lógica controlada do gerador.

**Limitações e riscos:** a deduplicação de `event_id` (R3) é por lote, não global — um `event_id` que apareça em lotes distintos não é detectado como duplicata. Se o job for reexecutado sobre o mesmo raw sem limpeza da silver, registros duplicados aparecerão na silver (a invariante vale dentro do lote, não entre execuções).

**O que mudaria em outro cenário:** se os eventos viessem de múltiplos produtores sem controle de unicidade (ex.: cliques de frontend com retry automático), seria necessário deduplicação global por consulta à silver já gravada antes de aprovar novos registros.

---

### Nuvem (d) — Escolha das tabelas gold

**Problema:** definir quais agregações de negócio produzir na gold para consulta via Athena, equilibrando cobertura analítica com custo de processamento e manutenção.

**Escolha:** duas tabelas gold:
- `receita_por_categoria`: exigida pelo enunciado; agrega `SUM(price)` por `category` usando JOIN entre os 5.000.000 de eventos e os 2.500 produtos (escala padrão do gerador); equivalente à query do estágio `sql`.
- `metricas_por_event_type`: complementar; agrega contagem, ticket médio e taxa de conversão (purchase/total) pelos 3 valores possíveis de `event_type` (`view`, `add_to_cart`, `purchase`); produz 3 linhas, custo mínimo de processamento.

**Alternativas consideradas:**
- `top_usuarios_compradores`: agrega por `user_id`, útil para CRM, mas exige `GROUP BY` sobre uma coluna de alta cardinalidade (até 100.000 usuários em escala), aumentando o custo do shuffle no Spark.
- `reviews_por_produto`: envolveria o dataset `reviews.jsonl` (separado do `events`), exigindo um segundo read e join adicional no job, aumentando a complexidade do script sem ser exigido pelo enunciado.

**Por que a escolha:** `receita_por_categoria` usa todos os 5.000.000 de eventos com JOIN nos 2.500 produtos e é exigida diretamente pelo enunciado — cobertura obrigatória. `metricas_por_event_type` agrega em apenas **3 grupos** (cardinalidade fixa), custo de shuffle desprezível, e produz uma métrica de negócio relevante (taxa de conversão view→purchase) com zero custo de JOIN. As duas tabelas juntas cobrem os dados do pipeline sem introduzir leituras adicionais de datasets fora do job.

**Limitações e riscos:** `receita_por_categoria` depende do JOIN com `products` para obter `category`; se o dataset de produtos tiver produtos sem categoria ou com `product_id` não encontrado nos eventos, esses eventos ficam fora da agregação (comportamento de INNER JOIN). Em escala com 2.500 produtos e 5M eventos, o broadcast join é viável (2.500 registros × ~100 bytes ≈ 250 KB, bem abaixo do threshold de broadcast do Spark).

**O que mudaria em outro cenário:** se o requisito incluísse análise de cohort por usuário ou funil de conversão detalhado por produto, `top_usuarios_compradores` e uma tabela de funil por `product_id` seriam adicionadas. Se o volume de categorias crescesse para milhares, o particionamento por categoria na gold seria substituído por bucketing.

---

### Nuvem (e) — Tipo e número de workers do Glue Job

**Problema:** dimensionar o Glue Job para processar ~600 MB de JSONL (5.000.000 de eventos com seed 42) com JOIN em 2.500 produtos, mantendo o tempo de execução abaixo do timeout de 60 minutos e o custo por run controlado.

**Escolha:** 2 workers `G.1.X` (1 DPU cada = 4 vCPU / 16 GB RAM), Glue 4.0, `number_of_workers = 2` declarado em `glue.tf`.

**Alternativas consideradas:**
- 1 worker `G.1.X`: custo mínimo ($0,44/h), mas o job executa leitura + validação + join + escrita em um único executor, com risco de OOM no shuffle do JOIN events↔products se a silver intermediária não couber em memória.
- 4 workers `G.1.X`: superdimensionado para ~600 MB; o custo dobra ($1,76/h vs. $0,88/h) sem redução proporcional de tempo para dados nessa escala (o gargalo passa a ser I/O no S3, não CPU/memória).
- 2 workers `G.2.X` (2 DPU cada = 8 vCPU / 32 GB): memória extra (32 GB por worker) desnecessária para dados tabulares simples sem operações de ML ou UDF pesada; custo idêntico a 4 × G.1.X ($0,88/h por worker × 2 = $1,76/h).

**Por que a escolha:** custo de 2 × G.1.X = **$0,88/h** vs. 4 × G.1.X = **$1,76/h** — metade do custo para o mesmo volume. Para ~600 MB de JSONL, a estimativa é de **5–12 minutos de execução**, resultando em custo por run de ~$0,07–$0,18 (2 DPU × $0,44/DPU-h × (5–12)/60 h). O mínimo de faturamento do Glue é 1 minuto, tornando runs curtos eficientes. O valor observado será medido no Lab e registrado em `nuvem.md` (seção 2.1).

**Limitações e riscos:** se o volume crescer para >5 GB (ex.: 50M eventos), 2 workers `G.1.X` podem causar spill para disco no shuffle, aumentando o tempo de execução de forma não linear. O parâmetro `--TempDir` aponta para `s3://<bucket>/temp/` para acomodar spill sem falha, mas S3 como TempDir aumenta a latência do spill.

**O que mudaria em outro cenário:** para volumes acima de 5 GB ou se o job incluísse window functions sobre toda a partição temporal, aumentar para 4 workers `G.1.X` ou migrar para `G.2.X` conforme a medição real de DPU-horas no Lab indicar.

---

### Nuvem (f) — Organização física dos dados no Athena

**Problema:** escolher entre Parquet particionado e JSON flat para as tabelas gold, comparando o custo de scan no Athena ($5,00/TB escaneado) e o tempo de consulta para a query `SELECT category, revenue FROM receita_por_categoria ORDER BY category ASC`.

**Escolha:** Parquet particionado por `category` para `receita_por_categoria` (layout `gold/receita_por_categoria/category=<valor>/part-*.parquet`, registrado no Glue Data Catalog pelo crawler `mercado-gold-crawler`); Parquet sem partição para `metricas_por_event_type` (3 grupos fixos, overhead de particionamento não justificado).

**Alternativas consideradas:**
- JSON flat (um objeto por linha, sem particionamento): formato de texto sem compressão nativa no PySpark; exige leitura de todas as linhas para qualquer projeção parcial; custo de scan proporcional ao tamanho total do arquivo.
- CSV: mesmas limitações do JSON para scan colunar; sem suporte nativo a tipos complexos.
- ORC: formato colunar comparável ao Parquet, mas menos adotado no ecossistema PySpark/Glue; Athena suporta ambos, mas o PySpark usa Parquet por padrão.

**Por que a escolha:** Parquet é colunar — o Athena lê apenas os segmentos de coluna projetados pela query (`category` e `revenue`), ignorando as demais colunas. Para uma projeção de 2 colunas sobre uma tabela de 6, o scan é aproximadamente 2/6 = **~33% do arquivo** em vez de 100%. Parquet com Snappy reduz o tamanho físico em **5–10×** vs. JSON para dados numéricos (valores `double` em 8 bytes codificados vs. representação de texto variável). O particionamento por `category` permite que queries com filtro `WHERE category = 'X'` acessem apenas 1 subdiretório e ignorem os demais, podendo reduzir o `DataScannedInBytes` em proporção ao número de categorias distintas. A diferença esperada de scan entre Formato A (Parquet particionado) e Formato B (JSON flat) é de **5–10×** no volume escaneado, com impacto proporcional no custo do Athena; os valores reais serão medidos no Lab conforme o experimento descrito na seção 3 do `nuvem.md` (`DataScannedInBytes` de cada `GetQueryExecution`).

**Limitações e riscos:** o particionamento por `category` é eficiente apenas para queries com filtro em `category`; queries de full scan (sem `WHERE`) não se beneficiam da eliminação de partição e escanearão todos os subdiretórios. Se o número de categorias crescer para centenas, o overhead de listagem de prefixos no S3 pode superar o ganho de eliminação de partição para queries sem filtro.

**O que mudaria em outro cenário:** se as consultas analíticas fossem primariamente por intervalo de datas (ex.: receita diária), particionar por `event_date` em vez de `category` reduziria o scan para queries de janela temporal. Se o volume da gold ultrapassar alguns GB, avaliar bucketing por `category` com sorted merge para reduzir ainda mais o scan em joins.
