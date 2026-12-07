# Roteiro de Execução e Estudo — Prova Final Big Data (MercadoFacil)

> Plano em 8 etapas, ordenado para maximizar pontuação com risco controlado.
> Nota final = A × 0,40 + B × 0,35 + C × 0,25.
> Regra de ouro da prova: **70% da nota da Parte B não depende da AWS** —
> garanta a base (Terraform + job local) antes de gastar sessões do Lab.

---

## Etapa 0 — Fundação do ambiente (meio dia)

**Objetivo:** ambiente reprodutível que a correção usa.

**Tarefas**
1. Criar o `Dockerfile` na raiz: `python:3.10-slim` + JDK 17 + pip install do `requirements.txt` (pyspark 3.5.1, pandas, pyarrow, sklearn, pytest, hypothesis).
2. Criar o `run.sh` com parsing de `--input/--output`, código de saída 0/≠0, validação de estágio e entrada.
3. Regenerar a amostra (`python gerar_dados.py --modo amostra --seed 42 --saida data/amostra`) e confirmar os bytes.
4. Esqueleto de `src/` com um módulo por estágio + `tests/` com pytest.

**Resumo para estudar**
- Docker: imagem vs container, por que fixar versões (determinismo da correção).
- Spark local: o que é a JVM para o PySpark, modo `local[*]`.
- Convenções de saída da prova: CSV UTF-8, cabeçalho, `\n`, sem índice, 2 casas decimais, JSON com chaves ordenadas, saída em **arquivo único** (consolidar `part-*` do Spark).

---

## Etapa 1 — Fundamentos e planejamento (documentação antes de codar) (1 dia)

**Objetivo:** escrever `docs/planejamento.md` e `docs/fundamentos.md` — a prova exige que o planejamento exista **antes** da implementação (commits comprovam).

**Tarefas**
1. `planejamento.md`: problema, objetivos mensuráveis, dados/fontes, ferramentas (com por quê), arquitetura, riscos, cronograma.
2. Desenho de arquitetura (`docs/img/arquitetura.png`, Excalidraw + `.excalidraw`): origem → run.sh/container (local) e → S3/Glue/Athena (nuvem), marcando onde cada componente roda.
3. `fundamentos.md`: características Big Data com **números medidos** da amostra/escala (volume em MB, cardinalidade de `event_id`, variedade de formatos), estratégia de escalabilidade, riscos éticos (LGPD) e a conta do HDFS (blocos de 128 MB, replicação 3 sobre o `events.jsonl` em escala).

**Resumo para estudar**
- Os Vs do Big Data e como quantificar cada um com os dados reais.
- HDFS: bloco, replicação, `tamanho_bruto = ceil(bytes/128MB) × 3 × 128MB` — o que cada parâmetro garante (tolerância a falha vs overhead).
- Escalabilidade vertical vs horizontal, trade-offs; LGPD: dados de comportamento de compra, pseudonimização de `user_id`.

---

## Etapa 2 — Estágios "lote clássico": wordcount, nosql, nlp, ml (1–2 dias)

**Objetivo:** os estágios que não dependem do Spark, pontuando rápido.

**Tarefas**
1. `wordcount` (peso 2): tokenização por espaço, contagem, ordenação count desc / word asc — implementar com o paradigma map-reduce explícito (split → map → shuffle/group → reduce).
2. `nosql` (peso 2): modelar o catálogo (ex.: MongoDB-like por categoria), agregação de contagem, e o **round-trip** `parse(print(parse(x))) == parse(x)` com parser normalizando `product_id→int`, `price→float`, ordem de campos — escrever teste com hypothesis.
3. `nlp` (peso 1): contagem de tokens, léxico positivo/negativo, `pos/neg/neu`.
4. `ml` (peso 1): exatamente a configuração pedida (features `price, price_ratio, user_bucket`, DecisionTree random_state 42, split 70/30, `round(accuracy, 4)`).

**Resumo para estudar**
- MapReduce: fases map/shuffle/sort/reduce; por que wordcount é o exemplo canônico.
- NoSQL: modelos (documento, chave-valor, coluna, grafo), quando agregação por documento ganha do relacional; propriedades de idempotência/normalização em serialização (por isso o round-trip).
- NLP por léxico: abordagem determinística, limitações (negação, sarcasmo, domínio).
- ML: leakage — por que `event_type_idx` não pode ser feature (deriva do rótulo `converteu`); train/test split, acurácia, baseline (prever classe majoritária).

---

## Etapa 3 — Estágios Spark: stream, rdd, sql, dw, viz (2–3 dias)

**Objetivo:** dominar os três níveis da API Spark e a cadeia analítica.

**Tarefas**
1. `stream` (peso 2): consumir o JSONL **como fluxo** (ex.: Spark Structured Streaming com `maxFilesPerTrigger` ou socket/Kafka local), contagem acumulada por `event_type`.
2. `rdd` (peso 2): só API de baixo nível — `map/filter/reduceByKey` sobre `events.jsonl`, receita por usuário, 2 casas.
3. `sql` (peso 2): DataFrames + **SQL puro** (`spark.sql`), join events×products por `product_id`, receita por categoria.
4. `dw` (peso 2): top-5 categorias com `rank`, empate por categoria crescente.
5. `viz` (peso 2): `pct_share` e 2 gráficos PNG em `docs/img/` + `visualizacao.md` (pergunta, leitura, justificativa do tipo).
6. Documento `modelo-dimensional.md` + `.sql` (grão, fatos/dimensões, medidas, consulta analítica).

**Resumo para estudar**
- RDD vs DataFrame vs SQL: lazy evaluation, catalizador de otimização (Catalyst), quando cada API.
- Structured Streaming: micro-batch, watermark, fonte de arquivo como "fluxo" appending.
- Join por chave, groupBy/agg, arredondamento e ordenação exata.
- Modelagem dimensional: estrela, grão declarado, fato vs dimensão, medidas aditivas; por que `rank` com empate precisa de critério total de ordenação.

---

## Etapa 4 — Pipeline integrado + API (1–2 dias)

**Objetivo:** fechar a Parte A com os dois estágios integradores (peso 2 cada).

**Tarefas**
1. `pipeline`: orquestrar os estágios sobre o diretório da amostra e emitir `pipeline_summary.json` com as 7 chaves exatas.
2. `api`: serviço HTTP real (FastAPI/uvicorn — thread-safe, concorrente) com os 5 endpoints, 404/405 com `{"erro": ...}`, pronto em `/health` em 30 s, sem rede; `docs/api.md` + testes.
3. Testar tudo no container: `docker build` + `./run.sh <estagio>` em cada um, saída a saída contra a amostra.

**Resumo para estudar**
- Orquestração: reuso dos módulos vs subprocess, pontos de falha, contrato de chaves do JSON.
- Servidores HTTP: WSGI/ASGI, concorrência, por que FastAPI+uvicorn atende clientes concorrentes; códigos de status semânticos.

---

## Etapa 5 — Parte B sem AWS: Terraform + job Glue que roda local (2–3 dias)

**Objetivo:** os 70% da nota da Parte B que não dependem do Lab.

**Tarefas**
1. `aws-lab/infra/`: provider aws 5.31.0 (us-east-1), bucket privado sem `aws_s3_bucket` (SCP bloqueia — alternativa: `aws_s3_bucket` indireto via módulo/`aws_s3_bucket_v2`? investigar: a alternativa usual é criar via CLI/console ou recurso equivalente documentado), Glue database, job `glueetl` Glue 4.0, crawler da gold, LabRole por ARN, variáveis, 3+ outputs, zero IAM.
2. `aws-lab/job/`: PySpark raw → silver (tipos, nulos, duplicatas `event_id`, domínio `event_type`, preço > 0; quarentena com motivo) → gold (2 tabelas, receita por categoria igual ao estágio `sql`).
3. `REGRAS_SILVER.md` + rodar o job **localmente** no container sobre volume pequeno, comparando com o `sql` local.
4. `terraform fmt -check`, `validate`, `plan` passando.

**Resumo para estudar**
- Terraform: provider/version pinning, variáveis/outputs, state, plan vs apply, por que `aws_s3_bucket` + SCP do Lab força alternativa.
- Medallion (raw/silver/gold): propósito de cada camada, idempotência, quarentena e data quality.
- Glue: DPUs/workers, custo por DPU-hora, crawler e Data Catalog, Athena sobre S3.

---

## Etapa 6 — Sessões no Learner Lab (2 sessões de ~4 h)

**Objetivo:** as evidências (os 30% de B que dependem da AWS) + bônus opcional.

**Protocolo por sessão**
1. Iniciar sessão, `aws sts get-caller-identity` (print 1: LabRole/voclabs, conta mascarada).
2. Atualizar credenciais nos tfvars (nunca versionar), `terraform apply` (print 2).
3. Gerar dados em escala (`--volume` pequeno primeiro, depois 5 M), `aws s3 cp` para `raw/` e `aws s3 ls --summarize` (print 3).
4. Rodar o job até `SUCCEEDED` (print 4) — iterações de erro custam minutos cada, então leve o job já validado localmente.
5. Crawler + consulta Athena na gold (print 5, com resultado).
6. **`terraform destroy` antes do fim da sessão** (print 6) — credenciais expiram, faça destroy em toda sessão.

**Resumo para estudar**
- Custo de uma sessão: startup do Glue (~1 min + minutos de execução), tempo do crawler, cota da sessão de 4 h.
- Mascaramento de credenciais nos prints; região us-east-1 visível.
- Gestão de estado quando credenciais expiram no meio do apply.

---

## Etapa 7 — Documentos finais de custo, análise e IA (1–2 dias)

**Objetivo:** fechar a Parte C pesada e o `nuvem.md`.

**Tarefas**
1. `nuvem.md`: reprodução completa em ordem; dimensionamento de workers com medições; custo 1 TB por base (S3 + Glue + Athena, preço unitário, fonte, data, premissas, componentes dominantes); comparação de 2 organizações físicas da mesma tabela no Athena (escaneado e tempo); IAM de menor privilégio descrito (sem criar no Lab); contornos do Lab.
2. `analise.md`: resultados amostra vs escala, avaliação crítica do modelo vs baseline, sentimento × `rating`, limitações.
3. `USO_DE_IA.md` + `docs/ia/` (histórico das conversas) — coerente com o histórico do repositório.
4. `DECISOES.md`: todas as entradas com alternativa considerada e argumento com número medido (tamanho, cardinalidade, tempo, custo).

**Resumo para estudar**
- Pricing AWS us-east-1: S3 por GB-mês, Glue DPU-hora, Athena por TB escaneado — e por que particionamento/Parquet reduz o escaneado (o experimento da comparação Athena demonstra isso).
- Trade-off de columnar+compressão vs varredura completa.
- Avaliação de modelos: baseline, acurácia em classes desbalanceadas.

---

## Etapa 8 — Validação final e entrega (meio dia)

**Tarefas**
1. Rodar os 11 estágios no container limpo, conferir cabeçalhos, ordenação e 2 casas decimais em cada CSV.
2. Revisar commits (evolução visível), `git log`, hash final.
3. Branch `entrega-<RA>` a partir da master do professor, PR só com `entrega/<RA>.md`, fork público.

**Checklist de riscos**
- [ ] `run.sh` funciona de qualquer diretório e sem rede
- [ ] Nenhum `part-*` vazando como saída
- [ ] Credenciais/tfvars/estado fora do git
- [ ] `data/amostra` e `gerar_dados.py` intocados
- [ ] Prints com data/hora e máscara de conta/chaves
