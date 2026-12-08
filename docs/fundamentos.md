# Fundamentos de Big Data: MercadoFacil

Todos os números abaixo foram medidos sobre os datasets gerados por `gerar_dados.py` com `--seed 42`:

- **amostra**: `data/amostra/` (60 eventos).
- **escala**: `aws-lab/data/escala/` (5.000.000 de eventos, diretório ignorado pelo git). Gerado com `python3 gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala` (cerca de 1 min 23 s).

Os comandos de cada medição estão na seção 5. Unidades: MB = 10^6 bytes, MiB = 2^20 bytes. Onde aparece "projeção", o valor é uma conta aritmética sobre uma medição, com a hipótese declarada, e não uma medição.

## 1. Características de Big Data na MercadoFacil

Uso quatro Vs: **volume**, **variedade**, **velocidade** e **veracidade/valor**. Cada um é avaliado contra os números, inclusive onde os números não sustentam o argumento.

### 1.1 Volume: sustentado só pela projeção, não pelo tamanho atual

| Métrica | Amostra | Escala | Fator |
|---|---|---|---|
| Linhas de events | 60 | 5.000.000 | 83.333x |
| Linhas de products | 10 | 250.000 | 25.000x |
| Linhas de reviews | 15 | 1.250.000 | 83.333x |
| `events.jsonl` (bytes) | 7.730 | 653.947.457 | 84.599x |

Tamanho dos arquivos na escala:

| Arquivo | Bytes | MB | MiB |
|---|---|---|---|
| `events.jsonl` | 653.947.457 | 653,95 | 623,65 |
| `events.parquet` | 88.591.951 | 88,59 | 84,49 |
| `features.parquet` | 48.019.826 | 48,02 | 45,80 |
| `products.json` | 35.255.819 | 35,26 | 33,62 |
| `products.parquet` | 2.448.535 | 2,45 | 2,34 |
| `reviews.jsonl` | 150.439.717 | 150,44 | 143,47 |
| `titles.txt` | 5.231.908 | 5,23 | 4,99 |
| **Total** | **983.935.213** | **983,94** | **938,35** |

**O que não se sustenta:** o conjunto inteiro tem cerca de 0,94 GiB (`events.jsonl` sozinho tem 0,61 GiB). Isso cabe na memória de um notebook, e o gerador o produziu em 83 s em uma única máquina. Pelo volume medido, a MercadoFacil **não** é um caso de Big Data no sentido de "não cabe em uma máquina". Também não há evidência de que um banco relacional comum falharia com 5 milhões de linhas.

**Por que ainda tratar como problema de Big Data (projeção, não medição):**

- O custo por evento medido é de 130,79 bytes em JSONL e 17,72 bytes em Parquet (`bytes / 5.000.000`).
- Os 5 milhões de eventos são um *dataset de teste*. Se o volume fosse de 5 milhões **por dia**, o JSONL acumularia cerca de 654 MB/dia e cerca de 222 GiB/ano (5e6 x 130,79 B x 365). Isso é uma hipótese de crescimento, não um dado da empresa.
- Em 50 milhões de eventos (10x), o `events.jsonl` seria de cerca de 6,1 GiB. Em 100x seria de cerca de 61 GiB. Esses valores ainda cabem em um disco grande, mas já não cabem confortavelmente na RAM de uma máquina comum. Aí o processamento em memória single-node deixa de ser viável e o desenho distribuído passa a se justificar.
- Conclusão defensável: o volume atual é **médio**, e o argumento de Big Data depende do crescimento projetado. Construir o pipeline já distribuível (S3 + Spark) custa pouco agora e evita retrabalho depois.

### 1.2 Variedade: sustentada

Os 7 artefatos usam 4 formatos e 3 tipos de estrutura:

| Formato | Arquivos | Estrutura |
|---|---|---|
| JSONL | `events.jsonl`, `reviews.jsonl` | semiestruturado (um objeto JSON por linha) |
| JSON (array) | `products.json` | semiestruturado |
| Parquet | `events`, `products`, `features` | estruturado, colunar, com esquema |
| TXT | `titles.txt` | texto livre (250.000 linhas, 1 título por linha) |

- `reviews.jsonl` tem o campo `text`, que é texto livre sem esquema, em 1.250.000 linhas.
- Em eventos o mesmo dado existe em JSONL (653,95 MB) e em Parquet (88,59 MB). O JSONL é 7,38x maior. Em products a razão é 14,40x (35,26 MB contra 2,45 MB).
- Ressalva: são poucos formatos, todos simples e determinísticos. A variedade é real, mas não extrema (não há imagens, áudio nem streams binários).

### 1.3 Velocidade: não se sustenta nos dados gerados

- Os `ts` vão de 2024-01-01T00:00:00Z a 2033-07-04T05:19:00Z, ou seja, 299.999.940 s em 3.473 dias.
- A taxa é de exatamente 1 evento por minuto: 0,0167 eventos/s e 1.440 eventos/dia (mínimo 320 no último dia, máximo 1.440, média 1.439,68).
- Isso é baixo e constante. O dataset **não demonstra** alta velocidade de ingestão, picos ou necessidade de tempo real. A linha do tempo de 9,5 anos é um artefato sintético para dar volume, e não o comportamento de um e-commerce real.
- Posso afirmar apenas que o desenho é de **processamento em lote** (batch, via S3 + Glue/Spark). Streaming só entraria se houvesse requisito de latência, que não está nos números. Um fluxo real de 5 milhões de eventos/dia equivaleria a 57,9 eventos/s em média (conta, não medição). Mesmo assim é baixo para os padrões de streaming.

### 1.4 Veracidade e valor: sustentados parcialmente

**Valor** (medido na escala):

- Distribuição de `event_type`:

  | event_type | Contagem | % |
  |---|---|---|
  | view | 3.002.011 | 60,04 |
  | add_to_cart | 1.497.651 | 29,95 |
  | purchase | 500.338 | 10,01 |

- Receita total de `purchase`: R$ 127.579.287,65 (soma de `price`), com ticket médio de R$ 254,99. Valores monetários na moeda implícita do dataset, sem conversão.
- Há 5 categorias (casa, eletronicos, esporte, livros, moda), com receita por categoria entre R$ 25,08 mi (esporte) e R$ 25,77 mi (casa), ou seja, bem equilibrada.
- Os dados alimentam `features.parquet` (colunas `price_ratio`, `event_type_idx`, `user_bucket`, `converteu`), que serve para prever conversão. É esse o valor de negócio: o funil view -> carrinho -> compra tem 10,01% de conversão em eventos.

**Veracidade (qualidade):** o que posso afirmar é limitado.

- Todos os 500.338 eventos de purchase referenciam produtos existentes no catálogo (0 órfãos). Os 250.000 produtos de `products` aparecem nos eventos (`product_id` de 2000 a 251999).
- O dataset é sintético e determinístico, então não contém ruído real (duplicatas, nulos, preços absurdos). Os problemas de veracidade esperados em produção (dados sujos, eventos duplicados, nulos) **não foram medidos aqui**. As regras de limpeza estão em `aws-lab/REGRAS_SILVER.md` e são tratadas como requisito, e não como achado.

### 1.5 Limitação adicional dos dados: pouca diversidade de usuários e marcas

Na escala há só **50 `user_id` distintos** (1000 a 1049, os mesmos da amostra de 60 eventos, que tem 39) e 5 marcas. Isso significa:

- O volume vem de repetição, não de uma base grande de clientes. Cada usuário tem em média cerca de 100.000 eventos, o que não é realista.
- Qualquer análise por usuário (cohort, segmentação) é pouco representativa.
- Em uma estratégia de particionamento, `user_id` seria uma péssima chave neste dataset (50 valores). Prefere-se partição por data.

## 2. Estratégia de escalabilidade

**Escolha: escala horizontal em S3 + Spark (AWS Glue), com dados em Parquet particionados por data (`ts`).**

Justificativa ligada aos números:

1. **Formato:** a conversão de JSONL para Parquet reduz `events` de 653,95 MB para 88,59 MB (7,38x menor). Isso corta custo de armazenamento no S3, transferência e I/O de leitura. Como Parquet é colunar, uma consulta que lê só `event_type` e `price` lê uma fração dos 88,59 MB.
2. **Particionamento por data:** os eventos cobrem 3.473 dias, com 1.440 eventos por dia (cerca de 0,19 MB/dia em JSONL, medido como 653.947.457 B / 3.473). Partições diárias seriam pequenas demais neste dataset (cerca de 25 KB por dia em Parquet, 88.591.951 B / 3.473). **Honestidade:** para esta escala, partição mensal ou anual evita o problema de "muitos arquivos pequenos". Partição diária só compensa se o volume real chegar perto da projeção (cerca de 654 MB/dia em JSONL). Parte do desenho é, portanto, para o crescimento.
3. **Desacoplamento:** armazenamento (S3) e computação (Glue/Spark) escalam de forma independente, e paga-se computação só durante o job (batch, conforme 1.3).

Alternativas:

| Alternativa | Vantagem | Trade-off com os números |
|---|---|---|
| **Vertical** (máquina maior, pandas/DuckDB) | Simples, barato hoje. 0,94 GiB cabe em RAM. | Funciona bem na escala atual. Tem teto físico e ponto único de falha, e no 100x (cerca de 61 GiB só de events.jsonl, conta de projeção) deixa de ser confortável. |
| **Cluster fixo** (ex.: Hadoop/EMR sempre ligado) | Capacidade previsível, boa localidade com HDFS. | Ocioso a maior parte do tempo, já que o fluxo é batch e a taxa medida é baixa. Paga-se 3x de armazenamento com HDFS (seção 4) em vez do S3 gerenciado. |
| **Horizontal elástica (escolhida)** | Cresce com o volume, paga por uso, tolerância a falhas gerenciada. | Mais complexidade operacional e de custo fixo mínimo. Em 650 MB o ganho de performance sobre uma máquina única é pequeno. |

Recomendação honesta: com os dados medidos, a opção vertical seria suficiente hoje. A escolha horizontal se justifica pela projeção de crescimento e pelo objetivo da prova (demonstrar o pipeline em nuvem).

## 3. Riscos éticos e de privacidade

### 3.1 Campos que exigem cuidado

| Campo / arquivo | Risco | Medição |
|---|---|---|
| `user_id` (events) | Identificador que liga todas as ações de uma pessoa. É dado pessoal (art. 5º, I) se permitir identificar a pessoa, direta ou indiretamente. | 50 ids distintos no dataset sintético. Em produção seria a chave de rastreamento. |
| Histórico de compra (`event_type = purchase`, `product_id`, `price`, `ts`) | Revela hábitos, poder aquisitivo e, por categoria, possivelmente aspectos sensíveis (por exemplo saúde). | 500.338 compras. |
| `reviews.text` (texto livre) | Pode conter nome, telefone, e-mail, endereço ou opinião sensível digitados pelo usuário, de forma imprevisível. | 1.250.000 reviews. Nos dados sintéticos o texto é de um vocabulário fixo, mas em produção não será. |
| Combinação de campos | Reidentificação por cruzamento (`user_id` + `ts` + produto). | n/a |

### 3.2 Base normativa (LGPD, Lei 13.709/2018)

- **Art. 5º, I:** define dado pessoal. É por isso que `user_id` e o histórico associado a ele são tratados como dados pessoais.
- **Art. 6º:** princípios, em especial finalidade (I), adequação (II), necessidade (III), segurança (VII) e prevenção (VIII).
- **Art. 7º:** bases legais para tratar dados pessoais (por exemplo execução de contrato, legítimo interesse, consentimento). É preciso definir e documentar a base de cada finalidade (análise de conversão, recomendação).
- **Art. 12:** dado anonimizado não é considerado dado pessoal, salvo se a anonimização puder ser revertida com esforços razoáveis. Pseudonimização não equivale a anonimização.
- **Art. 18:** direitos do titular, incluindo a eliminação dos dados tratados com consentimento.
- **Art. 46:** os agentes de tratamento devem adotar medidas de segurança, técnicas e administrativas, contra acessos não autorizados e situações acidentais ou ilícitas.

### 3.3 Medidas

1. **Pseudonimização de `user_id`:** substituir pelo hash com sal (HMAC com chave guardada em AWS KMS/Secrets Manager) já na camada bronze -> silver. A tabela de correspondência fica separada e com acesso restrito. Isso reduz o risco, mas os dados continuam sendo pessoais (art. 12).
2. **Minimização (art. 6º, III):** manter só os campos necessários (as features usam `user_bucket`, não o `user_id`). Descartar campos não usados.
3. **Texto livre:** aplicar detecção e mascaramento de PII (e-mail, telefone, CPF) em `reviews.text` antes de gerar insumos analíticos, e restringir acesso ao texto bruto.
4. **Retenção:** definir prazo e aplicar regras de ciclo de vida do S3 (expiração e transição para camadas mais baratas). Dados brutos com `user_id` têm retenção menor do que os agregados anonimizados.
5. **Controle de acesso:** IAM com menor privilégio, perfis separados para engenharia e análise, políticas de bucket sem acesso público e registro de acessos (CloudTrail).
6. **Criptografia:** em repouso no S3 (SSE-KMS) e em trânsito (TLS). Contribui para o art. 46.
7. **Direito de eliminação (art. 18):** como os dados ficam em Parquet imutável e particionado por data, apagar um titular exige reescrever partições. O desenho deve prever um processo de reescrita (ou formato de tabela transacional) e a localização por `user_id` pseudonimizado.
8. **Viés e uso:** as features de conversão não devem usar atributos que discriminem grupos de pessoas. Registrar a finalidade de cada modelo.

Observação: este documento não é parecer jurídico. A escolha da base legal em cada finalidade deve ser validada com o encarregado de dados (DPO).

## 4. HDFS: blocos e replicação para `events.jsonl` (escala)

Parâmetros: bloco de 128 MiB = 134.217.728 bytes e fator de replicação 3.
Tamanho real medido: **653.947.457 bytes** (`wc -c`, `stat`).

**Passo a passo:**

1. Blocos = ceil(653.947.457 / 134.217.728) = ceil(4,8723) = **5 blocos**.
   - 4 blocos cheios de 134.217.728 B = 536.870.912 B.
   - Último bloco: 653.947.457 - 536.870.912 = **117.076.545 B** (cerca de 111,65 MiB, incompleto).
2. Espaço lógico = **653.947.457 B** (cerca de 623,65 MiB).
3. Espaço bruto real = 653.947.457 x 3 = **1.961.842.371 B** (cerca de 1,83 GiB).
4. Valor "ingênuo" (se cada bloco ocupasse 128 MiB cheios) = 5 x 134.217.728 x 3 = **2.013.265.920 B** (cerca de 1,88 GiB).
5. Diferença = 2.013.265.920 - 1.961.842.371 = **51.423.549 B** (cerca de 49 MiB), que é o espaço não ocupado do último bloco (17.141.183 B x 3).

Os dois valores são diferentes porque o HDFS não reserva o bloco inteiro. Um bloco é uma unidade lógica de divisão e de alocação de metadados, e o arquivo físico no DataNode ocupa só os bytes gravados. Portanto o bruto real é **bytes x 3 = 1.961.842.371 B** e o cálculo `blocos x 128 MiB x 3` superestima em 51.423.549 B. Como são 5 blocos replicados 3 vezes, o NameNode controla 15 réplicas de bloco.

**O que cada parâmetro garante:**

- **Bloco grande (128 MiB):**
  - *Poucos blocos:* 5 blocos para 654 MB. Com blocos de 4 KiB seriam 159.656 blocos (ceil(653.947.457 / 4.096)), o que sobrecarregaria o NameNode.
  - *Menos metadados no NameNode:* ele guarda em memória os metadados de cada arquivo e bloco. Menos blocos significam menos memória e menos requisições.
  - *Leitura sequencial:* o tempo de busca (seek) fica pequeno em relação ao tempo de transferência, o que favorece varreduras completas como as de Spark e MapReduce.
  - *Paralelismo por bloco:* cada bloco pode ser uma tarefa independente. Aqui seriam 5 tarefas de mapa, pouco paralelismo, o que confirma que 654 MB é um volume pequeno para um cluster (seção 1.1).
- **Replicação 3:**
  - *Tolerância a falhas de nós:* cada bloco existe em 3 DataNodes (por padrão, 2 racks distintos), então a perda de um ou dois nós não perde dados, e o HDFS re-replica automaticamente.
  - *Localidade de dados:* mais cópias aumentam a chance de uma tarefa rodar no nó que já tem o bloco, sem tráfego de rede.
  - *Custo 3x de armazenamento:* 653.947.457 B viram 1.961.842.371 B. Para o dataset de 983.935.213 B (todos os arquivos) seriam 2.951.805.639 B. No S3 a durabilidade é gerenciada, sem esse custo explícito para o usuário, o que reforça a opção da seção 2.

## 5. Como medi

Diretório de trabalho: raiz do repositório. `$E` = `aws-lab/data/escala`, `$A` = `data/amostra`. O script `medir.py` lê `events.jsonl` linha a linha (streaming) com o módulo `json` do Python, sem carregar tudo em memória, e foi executado como `python3 /tmp/med/medir.py <diretório>`. Ele é um script auxiliar temporário, fora do repositório.

| Métrica | Comando |
|---|---|
| Geração da escala | `python3 gerar_dados.py --modo escala --seed 42 --saida aws-lab/data/escala` (`time`: 1 min 23 s) |
| Tamanho em bytes de cada arquivo | `ls -l $E $A` |
| Conversão para MB, MiB e GiB | Python: `bytes/1e6`, `bytes/2**20`, `bytes/2**30` |
| Total e razões (JSONL/Parquet, fatores de crescimento) | Python (divisões sobre os bytes e contagens acima) |
| Linhas de events, reviews e titles | `wc -l $E/events.jsonl $E/reviews.jsonl $E/titles.txt` (idem para `$A`) |
| Linhas de products e Parquet | `pyarrow.parquet.ParquetFile(f).metadata.num_rows` (events 5.000.000; products 250.000; features 5.000.000) e `len(json.load(products.json))` |
| Esquema Parquet | `pyarrow.parquet.read_schema` |
| Usuários e produtos distintos | `medir.py` (conjuntos de `user_id` e `product_id`) |
| Distribuição de `event_type` e %, receita de purchase, ticket médio | `medir.py` (Counter e soma de `price` quando `event_type == "purchase"`) |
| Categorias, marcas e receita por categoria | `medir.py` (junção de `product_id` de purchase com `products.json`; 0 órfãos) |
| Faixa de `ts` e UTC | `medir.py` (min/max de `ts`, `datetime.fromtimestamp(t, timezone.utc)`) |
| Eventos por dia e por segundo | `medir.py` (Counter por data UTC; `n / (ts_max - ts_min)`) |
| Distribuição de `rating` | `medir.py` (Counter em `reviews.jsonl`) |
| Variedade de formatos/estruturas | Inspeção com `head -c` de `events.jsonl`, `products.json`, `reviews.jsonl`, `titles.txt` e esquema Parquet |
| Blocos e espaço bruto HDFS | Python: `math.ceil(653947457/134217728)`, `653947457*3`, `blocos*134217728*3` |
| Diretório de escala ignorado pelo git | `git check-ignore aws-lab/data/escala` |

### Comparação amostra x escala (resumo)

| Métrica | Amostra | Escala |
|---|---|---|
| events / products / reviews | 60 / 10 / 15 | 5.000.000 / 250.000 / 1.250.000 |
| `events.jsonl` (B) | 7.730 | 653.947.457 |
| `events.parquet` (B) | 5.798 | 88.591.951 |
| `features.parquet` (B) | 6.009 | 48.019.826 |
| `products.json` (B) | 1.416 | 35.255.819 |
| `reviews.jsonl` (B) | 1.772 | 150.439.717 |
| Usuários / produtos em events | 39 / 10 | 50 / 250.000 |
| Categorias | 3 | 5 |
| view / add_to_cart / purchase | 66,67% / 23,33% / 10,00% | 60,04% / 29,95% / 10,01% |
| Receita de purchase | 1.816,26 | 127.579.287,65 |
| Faixa de `ts` (UTC) | 2024-01-01 00:00 a 00:59 | 2024-01-01 00:00 a 2033-07-04 05:19 |
| Eventos/dia | 60 (1 dia) | 1.440 (média 1.439,68; 3.473 dias) |

Observação: na amostra o parquet de events (5.798 B) é menor que o JSONL (7.730 B) por pouco (1,33x). Na escala a razão sobe para 7,38x, porque a compressão colunar é mais eficaz com muitas linhas repetitivas.

## Limitações

- Os dados são sintéticos e determinísticos (seed 42). Veracidade, picos de velocidade e diversidade de usuários não representam produção.
- A projeção de crescimento (5 milhões/dia, 10x, 100x) é uma hipótese, e não uma medição.
- O HDFS não foi instalado. Os números da seção 4 são cálculos sobre o tamanho real medido, e não saídas de `hdfs fsck`.
