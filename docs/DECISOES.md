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

> **Como os números foram obtidos.** "Amostra" = `data/amostra/` (60 eventos, 10 produtos, 15 reviews, 10 títulos). "Escala" = `aws-lab/data/escala/` (5.000.000 eventos, 250.000 produtos, 1.250.000 reviews, 250.000 títulos). A imagem Docker `bigdata` foi construída e todos os 10 estágios com `--input`/`--output` (stream, rdd, sql, ml, nlp, wordcount, nosql, dw, viz, pipeline) foram executados no container, sem rede, sobre a amostra, e todos passaram. Na escala rodaram wordcount, nosql, rdd, sql, ml, nlp, dw e viz; o resultado por estágio e os tempos estão em `docs/analise.md`. A máquina de desenvolvimento não tem JVM, então os estágios Spark rodam só dentro do container. Os números de rdd e sql abaixo vêm da saída real desses estágios. Outras contagens citadas (por exemplo, usuários distintos na escala) foram obtidas em Python/pandas sobre os mesmos arquivos.

## wordcount

- **Problema:** contar a frequência de cada palavra em `titles.txt` (1 título por linha) e gravar `word,count` ordenado por contagem decrescente e palavra crescente. Na amostra são 10 títulos, 30 palavras no total e 14 palavras distintas (`tr -s '[:space:]' '\n' < titles.txt | sort -u | wc -l` = 14; com minúsculas forçadas continua 14).
- **Escolha:** MapReduce explícito em Python puro, com as três fases visíveis em `src/wordcount.py`. MAP: `line.split()` emite pares `(word, 1)`. SHUFFLE: um `defaultdict(list)` agrupa os pares por palavra. REDUCE: `sum(counts)` por chave. A ordenação final usa a chave `(-count, word)`. Não há normalização de caixa: `split()` preserva a palavra como veio.
- **Alternativas consideradas:** (1) Spark (`flatMap` + `reduceByKey`), que faria o shuffle entre partições e aguentaria entradas maiores que a RAM de uma máquina; (2) `collections.Counter`, que faz tudo em uma linha mas esconde as fases map/shuffle/reduce que o estágio pede para demonstrar.
- **Por que a escolha:** a entrada é pequena e o vocabulário é minúsculo. Medi na escala: 250.000 títulos (5,2 MB, 750.000 palavras) geram só 18 palavras distintas, e o estágio roda em 0,29 s com 126 MB de pico de memória. Subir uma JVM e uma SparkSession para isso custaria mais que o trabalho (as outras etapas Spark deste repositório pagam esse custo de inicialização). O código em Python puro também deixa o contrato do MapReduce legível e dispensa dependência de JVM neste estágio.
- **Limitações e riscos:** o shuffle guarda todos os pares num único dicionário em memória do processo, com uma lista de 1s por palavra. A memória cresce com o **número de ocorrências** (750.000 na escala), não com o vocabulário, e não há distribuição entre máquinas nem spill em disco. Com um vocabulário grande (ex.: textos livres de reviews, milhões de tokens distintos) ou arquivos de dezenas de GB, o processo estoura a RAM. A leitura usa `readlines()`, que também carrega o arquivo inteiro. Sem normalização, `Premium` e `premium` seriam palavras diferentes.
- **O que mudaria em outro cenário:** se `titles.txt` passasse de alguns GB ou o vocabulário passasse de alguns milhões de chaves, eu trocaria por Spark `reduceByKey` (combiner no map evita guardar a lista de 1s) ou, mantendo Python, por um `Counter` incremental lendo linha a linha.

## stream

- **Problema:** processar `events.jsonl` como fluxo e produzir a contagem de eventos por `event_type` (`event_counts.csv`). Na amostra: 60 eventos, sendo 40 `view`, 14 `add_to_cart` e 6 `purchase` (contagem em Python sobre o JSONL).
- **Escolha:** Spark Structured Streaming com fonte de **arquivos**. `src/stream.py` divide a entrada em arquivos num diretório temporário, com `linhas_por_arquivo = max(10, ceil(total_linhas / 20))` (`TARGET_MICROBATCHES = 20`); o `readStream` JSON lê com `maxFilesPerTrigger=1`, ou seja, um arquivo (micro-lote) por gatilho. A agregação é `groupBy("event_type").count()` em `outputMode("complete")`, com sink `memory`, e `processAllAvailable()` espera drenar tudo. A amostra de 60 linhas vira 6 micro-lotes de 10 linhas; a escala vira 20 arquivos de 250.000. O schema é inferido uma vez com `spark.read.json` antes de abrir o stream.
- **Alternativas consideradas:** (1) Kafka como fonte, que é o desenho de produção para eventos contínuos; (2) um laço Python simples lendo em blocos e atualizando um `Counter`, que daria o mesmo resultado sem Spark.
- **Por que a escolha:** o container de correção roda **sem rede** e sem broker; subir Kafka (e ZooKeeper/KRaft) exigiria mais processos e portas dentro do container, e o conector Kafka do Spark precisa de pacotes Maven baixados em tempo de execução, o que falha offline. A fonte de arquivos usa o mesmo motor (micro-lotes, estado agregado entre lotes, modo `complete`) sem nenhuma dependência de rede. Um laço simples não exercitaria o Structured Streaming, que é o objetivo do estágio. Com `maxFilesPerTrigger=1` o estado é de fato atualizado lote a lote, em vez de uma única passada.
- **Limitações e riscos:** não é streaming real: o arquivo inteiro já existe e é fatiado antes de começar, então não há chegada de dados, watermark nem latência a medir. O fatiamento tem custo de E/S: O número de arquivos é limitado: a versão anterior, com 10 linhas fixas, gerava 500.000 arquivos na escala e falhou com `OutOfMemoryError` em 122,6 s; com a correção, a escala (5.000.000 linhas) rodou em 25 s (medido no contêiner, heap padrão) com as contagens corretas, e a amostra continua com 6 micro-lotes. Cada micro-lote da escala é grande (250.000 linhas), então o ganho de granularidade do streaming é pequeno. O sink `memory` guarda o resultado todo no driver; serve porque há só 3 tipos de evento.
- **O que mudaria em outro cenário:** com eventos chegando de verdade e rede disponível, eu usaria Kafka (ou Kinesis na AWS) com janelas por `ts` e watermark, e um sink durável (Parquet com checkpoint). Para arquivos grandes, aumentaria `LINES_PER_FILE` para algo como dezenas de milhares de linhas.

## NoSQL

- **Problema:** modelar o catálogo de produtos (`products.json`) num armazenamento NoSQL e responder à consulta "quantos produtos por categoria". A amostra tem 10 produtos em 3 categorias: eletronicos 4, livros 3, moda 3. A escala tem 250.000 produtos em 5 categorias (casa 50.240, eletronicos 50.217, moda 50.167, livros 49.879, esporte 49.497).
- **Escolha:** modelo de **documento**. Cada produto é um documento autônomo com `product_id` (int), `category`, `brand`, `price` (float) e `title`, em ordem de campos fixa. `src/nosql.py` expõe `parse` (normaliza tipos e ordem), `printer` (serializa de volta para JSON) e `query_por_categoria` (contagem por categoria, equivalente a `$group` + `$sum` no MongoDB). O contrato é o round-trip `parse(printer(parse(x))) == parse(x)`, verificado em `tests/test_nosql_roundtrip.py`: 5 testes de propriedade com `hypothesis` (200 exemplos cada: round-trip, ordem de campos, coerção de tipos, soma das contagens igual ao tamanho do catálogo, JSON válido) e 5 testes de exemplo sobre a amostra. A suíte rodou com 10 passed.
- **Alternativas consideradas:** (1) chave-valor (ex.: DynamoDB só com `product_id` → blob), ótimo para busca por id mas a agregação por categoria exigiria varredura completa ou índice secundário; (2) colunar (ex.: Cassandra/HBase), bom para séries e escrita pesada, mas o catálogo é lido por produto; (3) grafo, que só ajudaria se houvesse relações (produto-compra-usuário) a percorrer, e este estágio só lê o catálogo.
- **Por que a escolha:** o catálogo é uma lista de registros com os mesmos 5 campos, lidos por `product_id` e agregados por `category`; um documento por produto representa isso sem junções. A consulta por categoria é uma agregação nativa no modelo de documento. O round-trip testado garante que a serialização não perde nem reordena campos. Medi na escala: o estágio processa os 250.000 produtos (35 MB de JSON) em 0,55 s com 167 MB de pico de memória.
- **Limitações e riscos:** o estágio não grava em um banco de verdade: ele simula o modelo em memória e escreve a contagem em `catalog_query.json`. `_normalizar_documento` exige os 5 campos (um produto sem `brand` gera `KeyError`, capturado e devolvido como falha). `price` vira `float`, sujeito a erro binário de ponto flutuante. `json.load` lê o arquivo todo na memória.
- **O que mudaria em outro cenário:** se os produtos tivessem atributos que variam por categoria (ex.: voltagem só em eletrônicos), o modelo de documento ganharia vantagem real sobre tabelas fixas e eu validaria isso por esquema. Se o acesso fosse só por `product_id` com milhões de requisições por segundo, trocaria por chave-valor (DynamoDB).

## RDD

- **Problema:** calcular a receita total por usuário a partir dos eventos de compra, usando a API de baixo nível do Spark, e gravar `user_id,revenue` ordenado por `user_id`. Na amostra há 6 compras de 6 usuários diferentes, dentre 39 usuários distintos nos 60 eventos (contagem em Python), então o CSV tem 6 linhas.
- **Escolha:** pipeline de RDD em `src/rdd.py`: `sc.textFile` → `map(json.loads)` → `filter(event_type == "purchase")` → `map(lambda e: (user_id, float(price)))` → `reduceByKey(a + b)` → `collect()`. O driver ordena por `user_id` e formata `revenue` com 2 casas.
- **Alternativas consideradas:** DataFrame (`groupBy("user_id").sum("price")` após `read.json`), que passa pelo otimizador Catalyst e executa em formato binário do Tungsten; e um laço Python puro, que não demonstraria a API RDD.
- **Por que a escolha:** o estágio pede operações explícitas `map`/`filter`/`reduceByKey`. `reduceByKey` combina valores dentro de cada partição antes do shuffle, então só trafegam somas parciais por usuário, não os eventos. Cada linha vira um dict Python via `json.loads`, sem inferência de schema.
- **Limitações e riscos:** RDD de Python serializa cada registro entre JVM e processo Python, e não tem otimização de plano: o mesmo cálculo em DataFrame costuma ser bem mais rápido, e não medi essa diferença. `collect()` traz todos os usuários com compra para a memória do driver; hoje são 6 na amostra (saída real do `rdd` no container: usuários 1000, 1014, 1024, 1029, 1038 e 1049, com receitas de 365,40 a 520,12) e, na escala, os eventos têm só 50 usuários distintos (medido em Python), então cabe, mas com milhões de usuários o `collect` seria o gargalo e o certo seria gravar com `saveAsTextFile` ou usar DataFrame. `json.loads` sem tratamento derruba o job com uma linha malformada.
- **O que mudaria em outro cenário:** com mais usuários ou com consultas combinadas (joins, filtros por data), eu usaria DataFrame e escreveria o resultado direto em Parquet/CSV pelos executores, sem `collect`. RDD só se a lógica não coubesse em expressões SQL.

## SQL

- **Problema:** receita por categoria, somando o `price` das compras (`event_type = 'purchase'`) de `events.parquet` com a categoria vinda de `products.parquet`. Na amostra todas as 6 compras casam com um produto (conferido em pandas: 6 de 6 no join, 0 eventos sem produto), e o resultado são 3 linhas: eletronicos 679,58, livros 885,52, moda 251,16 (saída real do estágio `sql` no container, sobre `data/amostra/`).
- **Escolha:** Spark SQL. `src/sql.py` registra os dois Parquets como views temporárias (`events`, `products`) e roda `spark.sql` com `JOIN ... ON product_id`, `WHERE e.event_type = 'purchase'`, `GROUP BY p.category`, `ROUND(SUM(e.price), 2)` e `ORDER BY p.category`. O resultado vai para pandas (`toPandas`) e é gravado com 2 casas.
- **Alternativas consideradas:** DataFrame API (`events.filter(...).join(products, "product_id").groupBy("category").agg(...)`), com o mesmo plano lógico; e pandas puro, que resolve a amostra mas não o volume do enunciado.
- **Por que a escolha:** a consulta é um join + filtro + agregação, que se lê melhor em SQL do que em encadeamento de métodos, e o enunciado do estágio pede SQL. Spark SQL e DataFrame API passam pelo mesmo otimizador Catalyst, então não há ganho de desempenho em preferir um ao outro; a escolha é de legibilidade. A tabela `products` é pequena (10 linhas na amostra, 250.000 na escala, 2,4 MB em Parquet), e o Spark decide por broadcast do lado menor pelo tamanho estimado (limite padrão de 10 MB); não medi o plano, então não afirmo que o join use broadcast. O `ROUND` dentro do SQL e a formatação `:.2f` garantem duas casas fixas.
- **Limitações e riscos:** `JOIN` interno descarta compras cujo `product_id` não exista em `products` (0 na amostra), sem aviso. `toPandas()` leva o resultado ao driver; é seguro porque o resultado tem uma linha por categoria (3 na amostra, 5 na escala). Somar `price` em `double` acumula erro de ponto flutuante; o `ROUND` mascara isso para 2 casas, mas não é aritmética decimal exata.
- **O que mudaria em outro cenário:** se o valor monetário fosse crítico (contabilidade), eu usaria `DECIMAL(12,2)` em vez de `double`. Se a lógica ficasse parametrizada ou reaproveitada em código, passaria para a DataFrame API.

## ML

- **Problema:** prever `converteu` (0/1) a partir de `price`, `price_ratio` e `user_bucket` de `features.parquet`, e reportar a acurácia no conjunto de teste. Na amostra são 60 linhas, 6 com `converteu = 1` e 54 com 0 (10% de positivos).
- **Escolha:** scikit-learn `DecisionTreeClassifier(random_state=42)` com `train_test_split(test_size=0.3, random_state=42, shuffle=True)`. A configuração está fixa no código. (Atenção: o código usa `test_size=0.3`, não 0.2; com 60 linhas isso dá 18 amostras de teste e 42 de treino.) Resultado: `{"accuracy": 0.9444}`.
- **Alternativas consideradas:** (1) Spark MLlib (`DecisionTreeClassifier` + `VectorAssembler`), que treina de forma distribuída; (2) regressão logística ou floresta aleatória, que costumam generalizar melhor que uma árvore sem poda.
- **Por que a escolha:** os dados cabem em memória de uma máquina; medi na escala 5.000.000 linhas em `features.parquet` (48 MB) treinando em 56 s com 1,49 GB de pico de memória, sem cluster. O MLlib exigiria JVM e montagem de vetores sem ganho nessa faixa. Como o estágio fixa o modelo e a semente, a execução é determinística e a saída reproduzível.
- **Limitações e riscos:** a métrica da amostra é muito frágil. Com 18 amostras de teste, **um erro vale 1/18 = 5,6 pontos de acurácia**; 0,9444 = 17/18. Além disso, o teste tem só 2 positivos, e prever sempre 0 já daria 16/18 = 0,8889 (medido com a mesma divisão), então o ganho sobre a linha de base é de um acerto. Na escala, a acurácia foi **0,8112**, com 10% de positivos (500.338 de 5.000.000, `converteu = 1`): prever sempre 0 daria cerca de 0,90, ou seja, a árvore sem poda (que se ajusta demais) fica **abaixo** da linha de base trivial. A acurácia sozinha também não mostra o desempenho na classe rara; precisão e recall não são reportados. A árvore não tem `max_depth`, o que favorece o sobreajuste.
- **O que mudaria em outro cenário:** se o objetivo fosse uso real, reportaria precisão/recall/AUC da classe `converteu = 1`, validação cruzada e limitaria a profundidade da árvore. Com dados que não coubessem em memória (dezenas de GB), migraria para MLlib.

## NLP

- **Problema:** classificar o sentimento de cada review (`pos`/`neg`/`neu`) e contar tokens. A amostra tem 15 reviews, mas só 7 textos distintos; a distribuição saiu 10 `neg`, 2 `pos` e 3 `neu`.
- **Escolha:** léxico fixo em `src/nlp.py` com 14 palavras positivas e 9 negativas. O texto é separado com `split()`, cada token vai para minúsculas e é comparado por **igualdade exata** (token inteiro, sem radical nem substring). Mais positivos que negativos → `pos`; mais negativos → `neg`; empate, inclusive 0×0 → `neu`. `tokens = len(text.split())`.
- **Alternativas consideradas:** (1) classificador de ML (ex.: TF-IDF + regressão logística) treinado sobre `rating`; (2) léxico com correspondência por substring/radical, que pegaria variações como "recomendo/recomendar" mas também geraria falsos positivos.
- **Por que a escolha:** não existem rótulos de sentimento além do `rating`, e só há 7 textos distintos em 15 reviews, então um modelo treinado aprenderia a decorar frases. O léxico é determinístico e auditável. Na amostra concorda com a nota: nota 1 e 2 → 10 `neg`, nota 3 → 3 `neu`, nota 4 → 2 `pos`, sem divergências (tabela cruzada medida). Na escala, 1.250.000 reviews rodam em 6,9 s com 346 MB de pico (416.584 `neg`, 416.760 `neu`, 416.656 `pos`, proporção quase igual).
- **Limitações e riscos:** não trata negação nem contexto. Em "pessimo quebrou rapido nao recomendo" há 3 negativos (`pessimo`, `quebrou`, `nao`) e 1 positivo (`recomendo`; `rapido` não casa com `rapida`), e sai `neg` só porque os negativos somam mais. O `nao` de "nao recomendo" não inverte o `recomendo`, e uma frase como "nao recomendo" sozinha empataria 1×1 e sairia `neu`. Acentos e variações (`péssimo`, `rápido`) não casam, porque o léxico está sem acento. Pontuação grudada no token ("ótimo!") impede o casamento. Como o léxico foi escrito conhecendo as frases do gerador, ele pode estar ajustado a esse vocabulário e ir pior em texto real.
- **O que mudaria em outro cenário:** com reviews reais em volume e rótulos confiáveis, usaria TF-IDF + modelo linear (ou embeddings), normalizaria acentos e trataria negação com janela de 2 tokens.

## DW

- **Problema:** a partir de `revenue_by_category.csv`, produzir as 5 categorias de maior receita com `rank`. A amostra tem só 3 categorias (livros 885,52 > eletronicos 679,58 > moda 251,16), então o "top 5" devolve as 3; a escala tem 5.
- **Escolha:** em `src/dw.py` ordena-se por `revenue` decrescente e `category` crescente (desempate), corta-se em 5 e o `rank` é **sequencial** (1, 2, 3, ...), equivalente a `row_number()`.
- **Alternativas consideradas:** `dense_rank()` (empates dividem o mesmo rank, sem lacunas) e `rank()` (empates dividem o rank e depois há lacuna).
- **Por que a escolha:** o estágio pede "top 5" com um número fixo de linhas. `row_number` garante exatamente `min(5, n)` linhas e um rank único por linha; com `dense_rank` um empate no 5º lugar traria mais de 5 categorias. O desempate por `category` torna a saída determinística. Na amostra não há empate de receita, então o desempate não é exercitado ali.
- **Limitações e riscos:** `row_number` dá posições diferentes a categorias com a mesma receita, o que é arbitrário (decidido só pelo nome); quem ler "rank 4" e "rank 5" pode achar que a diferença de receita é real. A comparação usa `float`, e receitas iguais ao centavo mas somadas em ordem distinta poderiam divergir na 15ª casa; como a entrada já vem arredondada a 2 casas pelo estágio sql, isso não afeta o desempate na prática. O estágio é Python puro sobre o CSV, não um DW de verdade; as "camadas" raw/silver/gold ficam na parte de nuvem.
- **O que mudaria em outro cenário:** se negócio quisesse mostrar empates como iguais, usaria `dense_rank` (e aceitaria mais de 5 linhas). Com milhares de categorias, faria o ranking em SQL/Spark com `window`.

## visualização

- **Problema:** gerar o conjunto de dados do painel (`dashboard_dataset.csv`) com a participação percentual de cada categoria (`pct_share`) a partir de `top_categories.csv`.
- **Escolha:** `src/viz.py` calcula `pct_share = round(revenue / total * 100, 2)`, onde `total` é a **soma das receitas das linhas do arquivo de entrada** (as top N), não a receita de todas as categorias do DW. Linhas ordenadas por `rank`. Se `total` for 0, `pct_share = 0.0`.
- **Alternativas consideradas:** (1) dividir pelo total geral de `revenue_by_category.csv`, o que mostraria a participação real quando houver categorias fora do top 5; (2) ajustar o último valor para forçar a soma 100,00 (método do maior resto).
- **Por que a escolha:** o estágio só recebe `top_categories.csv`, então o total do arquivo é a base disponível sem criar nova dependência de entrada. Na amostra o top contém todas as 3 categorias, então as duas bases coincidem: livros 48,76, eletronicos 37,42, moda 13,83. Cada percentual é arredondado independente.
- **Limitações e riscos:** a soma dos percentuais arredondados é **100,01** na amostra (48,76 + 37,42 + 13,83), por arredondamento de cada linha; não é erro de cálculo, mas um painel que mostre o total vai exibir 100,01. Se houver mais de 5 categorias, o `pct_share` está inflado, porque o denominador exclui as categorias fora do top (na escala há 5 categorias, então o top 5 ainda cobre tudo). O estágio produz o dataset, não o gráfico.
- **O que mudaria em outro cenário:** com mais de 5 categorias, usaria o total geral (e uma linha "outras"). Para exibição que precise somar exatamente 100, aplicaria o método do maior resto.

## pipeline integrado

- **Problema:** rodar a cadeia completa a partir de um diretório de entrada e produzir um `pipeline_summary.json` com contagens por evento, produtos por categoria, usuários com receita, ranking de categorias, categoria líder, acurácia do ML e contagem de sentimentos.
- **Escolha:** orquestração por **import dos módulos** dos estágios em `src/pipeline.py` (`from src import stream, nosql, rdd, sql, dw, viz, ml, nlp`, com fallback para import direto). Cada estágio é chamado como função `main(entrada, saída)`, e os arquivos intermediários vão para um `tempfile.TemporaryDirectory()` apagado ao final. A ordem respeita as dependências: sql → dw → viz; os demais seguem em sequência. Qualquer `rc != 0` aborta com mensagem `[pipeline] falha no estágio X` e código 1.
- **Alternativas consideradas:** (1) `subprocess` chamando `run.sh <estágio>` para cada passo, isolando cada estágio em seu processo; (2) Airflow (ou outro orquestrador) com um DAG por estágio.
- **Por que a escolha:** a execução em container offline é um único processo Python, sem scheduler, banco de metadados nem rede, o que Airflow exigiria. O import evita o custo de iniciar novos processos Python e reaproveita as funções testadas. Os estágios já retornam códigos de saída, que o pipeline usa direto. O diretório temporário não deixa lixo entre execuções.
- **Limitações e riscos:** tudo roda no mesmo processo. Estágios Spark (`stream`, `rdd`, `sql`) abrem e fecham sua `SparkSession`/`SparkContext` em sequência, e um erro que deixe a sessão aberta pode afetar os seguintes (o `rdd` cria um `SparkContext` novo por chamada e o `stream` e o `sql` chamam `spark.stop()`). Sem `subprocess`, uma falha fatal da JVM derruba o pipeline inteiro. Não há retomada: se `ml` falhar, os resultados de `stream` e `sql` são descartados com o diretório temporário. A etapa `viz` roda mas o resumo não usa sua saída. Na amostra o pipeline foi executado de ponta a ponta no container e passou; sobre a escala, ver `docs/analise.md`.
- **O que mudaria em outro cenário:** com execuções agendadas, dependências entre equipes ou necessidade de repetir só o estágio que falhou, usaria Airflow/Step Functions com saídas persistidas entre as etapas. Com risco de vazamento de recurso entre estágios Spark, trocaria o import por `subprocess`.

## api

- **Problema:** servir via HTTP os resultados dos estágios anteriores: receita por categoria (lista e consulta por categoria), top categorias com `pct_share`, resumo do pipeline e `/health`.
- **Escolha:** FastAPI sobre uvicorn (ASGI). `src/api.py` lê na inicialização quatro arquivos do diretório de entrada (`revenue_by_category.csv`, `dashboard_dataset.csv`, `top_categories.csv`, `pipeline_summary.json`) para um dicionário em memória, e monta um índice por categoria para busca em O(1). Respostas em JSON com chaves ordenadas; categoria inexistente devolve 404 com `{"erro": ...}`; a busca é exata, sem normalização de caixa. Sobe em `0.0.0.0` na porta de `--port` (padrão 8000).
- **Alternativas consideradas:** Flask (WSGI), mais simples mas síncrono por padrão, e `http.server` da biblioteca padrão, sem dependência extra mas sem roteamento, validação de parâmetros nem concorrência (atende uma requisição por vez, a menos que se use `ThreadingHTTPServer` e se escreva o roteamento à mão).
- **Por que a escolha:** os dados da API são pequenos e imutáveis durante a execução (3 categorias na amostra, 5 na escala), então carregá-los uma vez na inicialização remove I/O de disco do caminho de cada requisição e evita condições de corrida. O uvicorn atende várias conexões concorrentes e o FastAPI dá roteamento com parâmetro de caminho (`/receita-por-categoria/{categoria}`) e tratamento de exceções HTTP sem código manual. Os endpoints são funções `def` comuns: o FastAPI as executa num pool de threads, o que é suficiente para leituras de dicionário.
- **Limitações e riscos:** os dados não são recarregados: se os arquivos mudarem, é preciso reiniciar a API. O processo depende de `fastapi` e `uvicorn`, que **não estão** no `requirements.txt` do enunciado e por isso foram instalados no Dockerfile. `host=0.0.0.0` expõe a porta a qualquer interface do container, sem autenticação nem limite de requisições. Um arquivo ausente na inicialização encerra o estágio com código 1. Não medi vazão (requisições/s); a afirmação sobre concorrência é de arquitetura, não de benchmark.
- **O que mudaria em outro cenário:** com dados que mudam ou crescem para milhões de linhas, leria de um banco ou do Athena a cada requisição (com cache e TTL). Se o requisito fosse zero dependências externas, `http.server` bastaria para poucos endpoints.

## Ambiente de execução (Dockerfile)

- **Problema:** montar um ambiente reprodutível em que `./run.sh` rode todos os estágios, incluindo os que usam Spark (JVM), dentro de um container **sem rede**, com as dependências instaladas apenas na construção da imagem.
- **Escolha:** `FROM python:3.10-slim-bookworm` + `openjdk-17-jre-headless` e `procps` via `apt-get`; `pip install -r requirements.txt` (com `pyspark==3.5.1`, `pandas==2.2.2`, `scikit-learn==1.4.2`, `pyarrow==15.0.2`, todos pinados); depois `pip install fastapi==0.110.0 uvicorn==0.29.0` numa camada separada. Variáveis: `JAVA_HOME`, `PYSPARK_PYTHON=python3`, `SPARK_LOCAL_IP=127.0.0.1`, `SPARK_MASTER_HOST=127.0.0.1`, e `CMD ["/app/run.sh"]`.
- **Alternativas consideradas:** (1) a tag `python:3.10-slim` sem sufixo, que hoje aponta para Debian trixie; (2) uma imagem JDK (`eclipse-temurin`) com Python instalado por cima; (3) incluir `fastapi`/`uvicorn` direto no `requirements.txt`.
- **Por que a escolha:** (1) a tag `slim` atual passou para trixie, cujos repositórios não têm mais o pacote `openjdk-17-jre-headless`; fixar `bookworm` mantém o `apt-get install` funcionando e a imagem reprodutível. (2) `SPARK_LOCAL_IP=127.0.0.1` evita que o Spark tente resolver o hostname por DNS para descobrir o IP local, o que falha sem rede; com ele o Spark `local[*]` inicia offline. (3) o `requirements.txt` do enunciado não traz `fastapi` nem `uvicorn`, e a correção constrói a imagem sem editar esse arquivo, então eles são instalados no Dockerfile com versões fixas compatíveis com Python 3.10. A camada de `requirements.txt` vem antes do `COPY . /app`, para o cache de camadas não ser invalidado a cada mudança no código.
- **Limitações e riscos:** a build precisa de rede (apt e PyPI), só a execução é offline. O `apt-get` não fixa a versão exata do OpenJDK 17, então um update do repositório bookworm pode mudar o patch. A imagem foi construída e os estágios rodaram nela com `--network none` sobre a amostra, o que confirma o início do Spark offline com essas variáveis. `fastapi`/`uvicorn` ficam fora do `requirements.txt`, e quem instalar só por esse arquivo não consegue rodar o estágio api.
- **O que mudaria em outro cenário:** se pudesse editar o `requirements.txt`, moveria `fastapi` e `uvicorn` para lá. Com rede na execução ou mais de uma máquina, usaria um cluster Spark real (EMR/Glue) em vez de `local[*]`, e uma imagem multi-stage para reduzir tamanho.

## Nuvem (AWS)
Uma entrada para cada decisão abaixo, com os mesmos campos:
- Alternativa ao recurso bloqueado para criar o bucket
- Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- Regras de validação da silver e tratamento dos rejeitados
- Escolha das tabelas gold
- Tipo e número de workers do job
- Crawler com dois alvos S3 (entrada g)
- Organização física dos dados comparada no Athena

---

### Nuvem (a) — Alternativa ao `aws_s3_bucket` bloqueado pela SCP do Lab

**Problema:** segundo a documentação pública e a literatura (fontes em `nuvem.md` §5.1), o recurso nativo `aws_s3_bucket` do provider `hashicorp/aws` executa, durante `create`/`read`, chamadas de metadados do S3 (`s3:GetAccelerateConfiguration` e leitura de Object Lock) que a SCP do Learner Lab nega com `AccessDenied` mesmo usando a LabRole. Isso tornaria o `terraform apply` inviável com o recurso nativo. Esse bloqueio não foi reproduzido por nós.

**Escolha:** `awscc_s3_bucket` do provider `hashicorp/awscc` versão `1.9.0` (CloudControl API / CloudFormation schema). O recurso cria o bucket via `CreateBucket` da API CloudControl sem as chamadas extras de metadados negadas pela SCP. O Block Public Access nas 4 flags é declarado embutido no mesmo recurso (`public_access_block_configuration`), garantindo BPA no momento da criação, sem chamadas separadas.

**Alternativas consideradas:**
- `aws_s3_bucket` nativo (provider `hashicorp/aws 5.31.0`): a documentação pública e a literatura relatam o bloqueio por SCP (`AccessDenied` na leitura de metadados). **Não foi testado no Lab**, então não afirmo que falha aqui.
- CLI + `terraform import`: contorna a criação pelo Terraform, mas quebra o princípio de recriabilidade (apply do zero deveria criar o bucket automaticamente).
- Módulo community `terraform-aws-modules/s3-bucket`: encapsula o `aws_s3_bucket` nativo internamente, herda o mesmo problema de SCP.

**Por que a escolha:** é a alternativa recriável pelo Terraform no ambiente do Lab sem modificar permissões IAM. **Medido no Lab: `awscc_s3_bucket` criado em 27 s** (a SCP não bloqueou o awscc). O `terraform plan` listou 4 recursos a criar e 0 `aws_iam_*`; a cada `plan` o bucket aparece como "updated in-place" sem mudança de código (drift cosmético do provider, causa não investigada, sem efeito no resultado). O provider `awscc 1.9.0` é fixado no lockfile (`.terraform.lock.hcl`), garantindo reprodução exata em qualquer máquina.

**Limitações e riscos:** o provider `awscc` adiciona ~30 s ao `terraform init` (download do binário ~90 MB adicional). A CloudControl API pode ter latência de criação maior que a API nativa do S3; no Lab a criação levou 27 s, sem comparação com a API nativa. Algumas propriedades avançadas do bucket (lifecycle nativo, replication) têm schema diferente no CloudFormation e exigiriam adaptação se forem necessárias.

**O que mudaria em outro cenário:** em uma conta AWS sem SCP restritiva, `aws_s3_bucket` nativo seria preferido por ter suporte mais amplo na comunidade e documentação consolidada. Se o volume de buckets por pipeline crescesse para dezenas, avaliar módulo oficial com suporte a `awscc`.

---

### Nuvem (b) — Propósito e estrutura das camadas raw / silver / gold

**Problema:** organizar o processamento de 5.000.000 de eventos (`events.jsonl` com 653.947.457 B, medido em `docs/fundamentos.md`) de forma que cada estágio seja auditável, reprocessável e consultável de modo eficiente, sem misturar dados brutos com dados transformados.

**Escolha:** três camadas com responsabilidades estritamente separadas:
- `raw/`: cópia exata dos arquivos originais (`events.jsonl`, `products.json`, `reviews.jsonl`, `features.parquet`) sem nenhuma transformação; serve de fonte imutável para reprocessamento.
- `silver/`: registros de `events` convertidos para Parquet com schema tipado (6 colunas, tabela em `REGRAS_SILVER.md`), validados pelas regras R1–R5; registros rejeitados vão para `silver/quarentena/` com `motivo_rejeicao` e `processado_em`.
- `gold/`: tabelas de negócio agregadas em Parquet, prontas para consulta direta no Athena sem transformação adicional (`receita_por_categoria`, `metricas_por_event_type`).

**Alternativas consideradas:**
- Bronze/silver/gold com validação já na ingestão raw (bronze = validado): elimina a camada raw imutável, impedindo reprocessamento sem reingesta.
- Tabela única sem camadas (ingestão direta para gold): sem camada intermediária, qualquer bug na agregação exige reprocessar desde o JSONL original, sem checkpoint de qualidade.

**Por que a escolha:** a separação raw/silver/gold permite reprocessar apenas a silver (ou apenas a gold) sem re-ingesta. Com 5.000.000 de eventos, o `events.parquet` gerado pelo `gerar_dados.py` ocupa 88.591.951 B contra 653.947.457 B do JSONL, ou seja, o JSONL é 7,38x maior (`docs/fundamentos.md`). Esse é o único número medido; o tamanho da silver gravada pelo job (que usa `event_time` timestamp no lugar de `ts`) **não foi medido** e deve ficar na mesma ordem de grandeza, a confirmar no Lab. A quarentena documenta erros de qualidade com timestamp auditável.

**Limitações e riscos:** 3 camadas triplicam o espaço em S3 durante a janela de processamento (raw + silver + gold coexistem). No modelo de destroy por sessão do Lab, isso é irrelevante para custo; em produção, lifecycle policies de expiração do raw após N dias seriam necessárias para controlar custos.

**O que mudaria em outro cenário:** se os dados chegassem já validados por contrato (ex.: Kafka Schema Registry), a camada silver poderia ser reduzida a apenas a conversão de formato, eliminando as 5 regras de validação. Se o pipeline fosse incremental (streaming), cada camada teria particionamento por data/hora além das estruturas atuais.

---

### Nuvem (c) — Regras de validação da silver e tratamento dos rejeitados

**Problema:** os eventos do JSONL podem conter tipagem incorreta (ex.: `price` como string), campos obrigatórios nulos, `event_id` duplicado no mesmo lote, `event_type` fora do domínio permitido e preços negativos ou zero — cada tipo de defeito exige tratamento distinto e rastreabilidade para auditoria.

**Escolha:** 5 regras aplicadas em ordem fixa R1 → R5 (tipagem → nulos obrigatórios → duplicidade de `event_id` → domínio de `event_type` → preço), com a primeira violação vencendo: cada registro rejeitado recebe exatamente 1 `motivo_rejeicao` (`tipagem_invalida`, `nulo_obrigatorio`, `duplicidade_event_id`, `dominio_event_type`, `preco_invalido`). Registros rejeitados são gravados em `silver/quarentena/` em Parquet com `motivo_rejeicao` e `processado_em`; a invariante `lidos = aprovados + rejeitados` é verificada a cada lote.

**Alternativas consideradas:**
- Validação por schema Parquet (cast forçado): converte silenciosamente valores inválidos para nulo sem registrar o motivo, perdendo rastreabilidade do defeito original.
- Validação por SQL no Athena (após gravação): menos expressiva para duplicatas dentro de um lote ainda não persistido; exigiria um ciclo adicional de leitura e regravação.

**Por que a escolha:** a ordem R1→R5 por gravidade garante que o motivo registrado na quarentena seja o mais fundamental (tipagem antes de domínio, pois um campo com tipo errado nem deveria ser comparado a um domínio de string). Na amostra de 60 eventos com seed 42 gerada deterministicamente por `gerar_dados.py`, **0 registros foram rejeitados** — confirmando que os dados de geração são limpos por construção. Também rodei o job local (container `bigdata`, sem rede) sobre uma fatia de 50.000 eventos gerada com `gerar_dados.py --modo escala --seed 42 --volume 50000`: `lidos=50000 aprovados=50000 rejeitados=0`, cerca de 48 s de relógio no total, incluindo a partida do container e da JVM. No Lab, o job rodou sobre os 5.000.000 de eventos e **mediu** `lidos=5000000 aprovados=5000000 rejeitados=0` (dados sintéticos limpos); a quarentena tem 1 arquivo de 900 B, sem registros. Na fatia de 50.000 eventos no Lab o resultado também foi 0 rejeitados.

**Limitações e riscos:** a deduplicação de `event_id` (R3) é por lote, não global — um `event_id` que apareça em lotes distintos não é detectado como duplicata. Se o job for reexecutado sobre o mesmo raw sem limpeza da silver, registros duplicados aparecerão na silver (a invariante vale dentro do lote, não entre execuções).

**O que mudaria em outro cenário:** se os eventos viessem de múltiplos produtores sem controle de unicidade (ex.: cliques de frontend com retry automático), seria necessário deduplicação global por consulta à silver já gravada antes de aprovar novos registros.

---

### Nuvem (d) — Escolha das tabelas gold

**Problema:** definir quais agregações de negócio produzir na gold para consulta via Athena, equilibrando cobertura analítica com custo de processamento e manutenção.

**Escolha:** duas tabelas gold:
- `receita_por_categoria`: exigida pelo enunciado; agrega `SUM(price)` por `category` usando JOIN entre os 5.000.000 de eventos (filtrados para `purchase`: 500.338) e os 250.000 produtos da escala; equivalente à query do estágio `sql`.
- `metricas_por_event_type`: complementar; agrega contagem, ticket médio e taxa de conversão (purchase/total) pelos 3 valores possíveis de `event_type` (`view`, `add_to_cart`, `purchase`); produz 3 linhas, custo mínimo de processamento.

**Alternativas consideradas:**
- `top_usuarios_compradores`: agrega por `user_id`, útil para CRM. Descartada por valor analítico, não por custo: na escala os eventos têm só **50 `user_id` distintos** (`docs/fundamentos.md`), então o `GROUP BY user_id` seria barato e o resultado teria 50 linhas, pouco informativo para ranquear compradores. Com milhões de usuários o argumento mudaria.
- `reviews_por_produto`: envolveria o dataset `reviews.jsonl` (separado do `events`), exigindo um segundo read e join adicional no job, aumentando a complexidade do script sem ser exigido pelo enunciado.

**Por que a escolha:** `receita_por_categoria` lê os 5.000.000 de eventos, junta os `purchase` com os 250.000 produtos e é exigida diretamente pelo enunciado — cobertura obrigatória. `metricas_por_event_type` agrega em apenas **3 grupos** (cardinalidade fixa), custo de shuffle desprezível, e produz uma métrica de negócio relevante (taxa de conversão view→purchase) com zero custo de JOIN. As duas tabelas juntas cobrem os dados do pipeline sem introduzir leituras adicionais de datasets fora do job.

**Limitações e riscos:** `receita_por_categoria` depende do JOIN com `products` para obter `category`; se o dataset de produtos tiver produtos sem categoria ou com `product_id` não encontrado nos eventos, esses eventos ficam fora da agregação (comportamento de INNER JOIN). O código não força broadcast (não há `broadcast()` em `transforms.py`): o Spark decide pelo tamanho estimado do lado menor. O catálogo mede 35.255.819 B em JSON e 2.448.535 B em Parquet (2,4 MB em disco), e o limite padrão `spark.sql.autoBroadcastJoinThreshold` é 10 MB. Como o tamanho estimado pelo Spark para o `products.json` lido não foi medido, não afirmo se o join será broadcast ou shuffle; o plano real deve ser conferido com `explain()` no Lab.

**O que mudaria em outro cenário:** se o requisito incluísse análise de cohort por usuário ou funil de conversão detalhado por produto, `top_usuarios_compradores` e uma tabela de funil por `product_id` seriam adicionadas. Se o volume de categorias crescesse para milhares, a gold continuaria sem particionamento por categoria (o job não particiona a gold hoje).

---

### Nuvem (e) — Tipo e número de workers do Glue Job

**Problema:** dimensionar o Glue Job para processar 653,95 MB de JSONL (5.000.000 de eventos com seed 42) com JOIN em 250.000 produtos, mantendo o tempo de execução abaixo do timeout de 60 minutos e o custo por run controlado (medido: 239 s, centavos de dólar).

**Escolha:** 2 workers `G.1X` (1 DPU cada = 4 vCPU / 16 GB RAM), Glue 4.0, `number_of_workers = 2` declarado em `glue.tf`.

**Alternativas consideradas:**
- 1 worker `G.1X`: custo mínimo ($0,44/h), mas o job executa leitura + validação + join + escrita em um único executor, com risco de OOM no shuffle do JOIN events↔products se a silver intermediária não couber em memória.
- 4 workers `G.1X`: superdimensionado para ~654 MB; o custo dobra ($1,76/h vs. $0,88/h) sem redução proporcional de tempo para dados nessa escala (o gargalo passa a ser I/O no S3, não CPU/memória).
- 2 workers `G.2.X` (2 DPU cada = 8 vCPU / 32 GB): memória extra (32 GB por worker) desnecessária para dados tabulares simples sem operações de ML ou UDF pesada; custo idêntico a 4 × G.1X ($0,88/h por worker × 2 = $1,76/h).

**Por que a escolha:** custo de 2 × G.1X = **$0,88/h** vs. 4 × G.1X = **$1,76/h**. Medido no Lab (Glue 4.0, 2 × G.1X): a fatia de 50.000 eventos levou 87 s (174 DPU-s) e o run de 5.000.000 de eventos levou **239 s (478 DPU-s, 0,1328 DPU-h, ≈ US$ 0,058 a US$ 0,44/DPU-h)**, ambos `SUCCEEDED` na primeira execução, sem retentativas. Portanto 2 × G.1X foi suficiente para 5M de eventos, sem falha nem retentativa. O spill em disco não foi inspecionado nas métricas. **Não testamos outras configurações** (1 worker, 4 workers, G.2X), então não há medição comparativa: as descrições acima dessas alternativas são raciocínio, não resultado. Com 100x mais dados, o tempo subiu 2,75x (87 s para 239 s).
**Limitações e riscos:** se o volume crescer para >5 GB (ex.: 50M eventos), 2 workers `G.1X` podem causar spill para disco no shuffle, aumentando o tempo de execução de forma não linear. O parâmetro `--TempDir` aponta para `s3://<bucket>/temp/` para acomodar spill sem falha, mas S3 como TempDir aumenta a latência do spill.

**O que mudaria em outro cenário:** para volumes acima de 5 GB ou se o job incluísse window functions sobre toda a partição temporal, aumentar para 4 workers `G.1X` ou migrar para `G.2.X` conforme a medição de DPU-horas indicar; a única medição disponível é a de 2 × G.1X (478 DPU-s para 5M de eventos).

---

### Nuvem (f) — Organização física dos dados no Athena

**Problema:** comparar organizações físicas de uma mesma tabela no Athena (cobrado por `DataScannedInBytes`, US$ 5,00/TB) para decidir como armazenar dados consultáveis. A gold não serve para isso: `receita_por_categoria` tem 5 linhas (5 categorias) e o Athena cobra no mínimo 10 MB por consulta, então qualquer organização física daria o mesmo custo. O experimento usa a tabela de eventos da silver (5.000.000 de linhas, `s3://<bucket>/silver/`), gravada pelo job em Parquet **sem** `partitionBy`.

**Escolha:** comparar três organizações da mesma tabela, todas criadas no Athena por CTAS a partir de uma tabela externa sobre `silver/`: (A) Parquet sem partição (o layout que o job grava hoje), (B) Parquet particionado por `event_type` (3 valores: `view`, `add_to_cart`, `purchase`) e (C) JSON em linhas. A consulta de teste é `SELECT SUM(price) FROM <tabela> WHERE event_type = 'purchase'`. DDL, CTAS e consulta completos estão em `aws-lab/nuvem.md` §3; o script `aws-lab/scripts/compare_physical.sh` executa tudo via `aws athena` e imprime `DataScannedInBytes` e tempo. O job e o crawler **não** produzem partições nem JSON: o particionamento (B) e o JSON (C) só existem dentro do experimento.

**Alternativas consideradas:**
- Comparar organizações da gold (`receita_por_categoria`): descartada, 5 linhas ficam abaixo do mínimo de 10 MB cobrado por consulta e não medem nada.
- Particionar por `category`: a silver não tem `category` (só o catálogo tem), então exigiria um join antes de gravar.
- Particionar por `user_id`: só há 50 valores distintos e eles não filtram nada útil (`docs/fundamentos.md`).
- CSV ou ORC: não adicionam um ponto de comparação novo frente a Parquet e JSON.

**Por que a escolha:** a mesma tabela em formatos diferentes isola o efeito da organização física. **Medido no Lab** (silver, 5.000.000 de linhas, `SELECT SUM(price) ... WHERE event_type='purchase'`):

| Org. | Arquivos | Tamanho em S3 (B) | `DataScannedInBytes` | Engine (ms) | Total (ms) |
|---|---|---|---|---|---|
| A Parquet sem partição | 1 | 99.034.156 | 11.533.739 | 1.370 | 1.714 |
| B Parquet por `event_type` | 3 | 99.948.294 | 1.255.614 | 910 | 1.122 |
| C JSON em linhas (`.gz`) | 1 | 89.537.140 | 89.537.136 | 15.852 | 16.050 |

Razões de bytes escaneados: C/A = 7,76x; A/B = 9,19x; C/B = 71,3x. Razões de tempo total: C/A = 9,4x; A/B = 1,5x. A poda de partição em B leu só a partição `purchase` (cerca de 10% das linhas) e só a coluna `price`. A US$ 5/TB com mínimo de 10 MB por consulta, A cobraria 11,53 MB, B o mínimo de 10 MB (escaneou 1,26 MB) e C 89,5 MB: centavos ou menos; a diferença relevante é proporcional em escala (1 TB). **Atenção:** o CTAS do Athena grava JSON com GZIP por padrão, então C é um único arquivo `.gz` não divisível, lido em 1 thread; isso não é "JSON puro" (o `events.jsonl` local tem 653.947.457 B sem compressão).
**Limitações e riscos:** C mede JSON comprimido e não divisível, então a razão C/A não vale para JSON puro nem para JSON dividido em vários arquivos (não medido). Com só 3 valores de `event_type`, a partição (B) gera poucos arquivos e só ajuda consultas que filtram essa coluna; B ficou um pouco maior em S3 que A (causa não investigada). O experimento mediu uma única consulta por organização, sem repetições. O CTAS em JSON e o particionado gastam leitura da silver e escrita no S3 (custo do próprio experimento).
**O que mudaria em outro cenário:** com consultas sobre janela temporal, a partição seria por data (mensal ou anual para este volume, como em `docs/fundamentos.md`) em vez de `event_type`. Se a gold crescesse a ponto de passar dos 10 MB mínimos, a comparação poderia ser repetida nela.

---

### Nuvem (g) — Crawler com dois alvos S3 em vez de um
**Problema:** o crawler precisa catalogar as duas tabelas gold (`receita_por_categoria` e `metricas_por_event_type`) como tabelas separadas.
**Escolha:** dois `s3_target` (`gold/receita_por_categoria/` e `gold/metricas_por_event_type/`), sem política de agrupamento. No Lab o crawler criou 2 tabelas (`TablesCreated=2`), duração 55,6 s no último run (mediana 46,5 s). O prefixo `gold/` também precisa existir antes do crawler (o `apply` falhou com `Unable to validate s3 target ... Not Found (404)`), por isso há um `aws_s3_object` `gold/` em `glue.tf`.
**Alternativa:** um único alvo `s3://<bucket>/gold/` com `TableGroupingPolicy=CombineCompatibleSchemas`. Foi **medido e falhou**: o crawler criou uma só tabela `gold`, misturando as colunas das duas (mais `partition_0`), e as consultas deram `TABLE_NOT_FOUND`. A tabela errada foi apagada com `aws glue delete-table`.
**Limitações e riscos:** cada nova tabela gold exige um novo `s3_target`. O `crawl_and_query.sh` falha com `exit 1` se alguma das duas tabelas não estiver no Catalog.
