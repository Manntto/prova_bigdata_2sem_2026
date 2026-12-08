# Análise de resultados e qualidade (amostra × escala)

Todos os números deste documento vieram de comandos executados nesta sessão
(seção final, "Como medi"). Os scripts de análise ficam em `/tmp/analise/` e as
saídas brutas em `/tmp/res2/`. Nenhum arquivo de `src/`, `gerar_dados.py` ou
`data/amostra/` foi alterado; os estágios foram apenas executados.

Ambiente: máquina com 16 núcleos e 15 GiB de RAM, imagem `bigdata`
(Python 3.10, Spark 3.5.1, scikit-learn 1.4.2), contêiner com `--network none`.

## 1. Resultados dos estágios

### 1.1 Tempos e status (cada estágio via `./run.sh`)

Tempo em segundos de relógio, medido por `/tmp/analise/timer.py` dentro do
contêiner (o contêiner não tem `/usr/bin/time`). O tempo inclui a partida da
JVM nos estágios Spark.

| Estágio | Amostra (s) | Escala (s) | Status na escala |
|---|---:|---:|---|
| wordcount | 0,1 | 0,5 | ok |
| stream | 10,7 (após correção; antes 15,8) | 25 (após correção; antes 122,6) | ok após correção; antes **falhava** com `OutOfMemoryError: Java heap space` |
| nosql | 0,1 | 0,7 | ok |
| rdd | 6,6 | 12,5 | ok |
| sql | 10,1 | 12,6 | ok |
| dw | 0,1 | 0,1 | ok |
| viz | 0,1 | 0,1 | ok |
| ml | 2,5 | 62,2 | ok (pico de RSS 2,4 GiB) |
| nlp | 0,1 | 8,0 | ok (pico de RSS 413 MiB) |
| pipeline | 16 (após correção; antes 19,0) | 110 (após correção; antes 122,8) | ok após correção; antes **falhava** com o mesmo `OutOfMemoryError`, no sub-estágio stream |

A coluna de memória de pico (`ru_maxrss`) só é confiável para os estágios
Python puros (ml, nlp). Nos estágios Spark o valor medido (40 a 105 MiB) é do
processo Python lançador, não da JVM, e por isso não é reportado.

### 1.2 `stream` e `pipeline` na escala: falha medida e correção

**Correção aplicada (medida depois).** `src/stream.py` agora escolhe o tamanho do
pedaço pela entrada: `linhas_por_arquivo = max(10, ceil(total_linhas / 20))`
(`TARGET_MICROBATCHES = 20`). Conta as linhas e fatia em streaming, sem
carregar o arquivo. Medido no contêiner (`--network none`, heap padrão, sem
`PYSPARK_SUBMIT_ARGS`): amostra (60 linhas, pedaços de 10, 6 micro-lotes) em
10,7 s com a mesma saída de antes (add_to_cart 14, purchase 6, view 40);
escala (5.000.000 linhas, 20 arquivos de 250.000) em 25 s, com view 3.002.011,
add_to_cart 1.497.651, purchase 500.338, iguais à contagem por pandas. O
`pipeline` sobre a amostra levou 16 s e manteve o resultado anterior (7 chaves,
`ml_accuracy` 0,9444); na escala terminou com rc 0 em 110 s
(`ml_accuracy` 0,8112, `event_counts` iguais aos acima). Esses tempos incluem a
partida do contêiner e foram medidos com `date`, uma única execução cada.

O texto abaixo é o histórico da falha ANTES da correção, mantido por honestidade.

**Histórico (antes da correção):** por que `stream` e `pipeline` não rodavam na escala

`src/stream.py` divide o `events.jsonl` em arquivos de 10 linhas
(`LINES_PER_FILE = 10`) e lê com `maxFilesPerTrigger = 1`. Em 5.000.000 de
eventos isso dá 500.000 arquivos e, no mínimo, 500.000 micro-lotes.

- Execução 1 (configuração padrão, heap do driver de 1 GiB): terminou em
  122,6 s com `java.lang.OutOfMemoryError: Java heap space` durante a
  leitura dos arquivos de entrada (o log mostra o Stage 0 com 10.000 tarefas;
  log: `/tmp/res2/escala/stream.log`; o log do pipeline tem 2 ocorrências da
  mesma exceção).
- Execução 2 (mesmo `./run.sh`, heap do driver de 8 GiB via
  `PYSPARK_SUBMIT_ARGS="--driver-memory 8g pyspark-shell"`, sem tocar em
  `src/`): passou do ponto em que a execução anterior falhou, mas não terminou em 1500 s (limite
  que impus). O log parou no stage 6289 dos micro-lotes
  (`/tmp/res2/escala_heap8g/stream.log`).
- O `pipeline` chama `stream.main` como primeiro passo
  (`src/pipeline.py`, linha 33), então herda a falha. Não repeti o `pipeline`
  com heap maior porque ele esperaria o mesmo estágio `stream`; interrompi essa
  repetição.

Conclusão da época: o estágio `stream` era inviável na escala por desenho
(arquivos minúsculos e 1 arquivo por lote), não por falta de máquina. Isso foi
corrigido limitando o número de arquivos (ver acima).

### 1.3 Resultados principais

| Métrica | Amostra | Escala | Origem |
|---|---|---|---|
| Eventos | 60 | 5.000.000 | `wc -l events.jsonl`; `confere_escala.py` |
| Eventos `view` | 40 | 3.002.011 | amostra: estágio stream; escala: estágio stream (após correção), conferido com pandas |
| Eventos `add_to_cart` | 14 | 1.497.651 | idem |
| Eventos `purchase` | 6 | 500.338 | idem |
| Produtos por categoria (nosql) | eletronicos 4, livros 3, moda 3 | casa 50.240, eletronicos 50.217, livros 49.879, moda 50.167, esporte 49.497 | estágio nosql |
| Usuários com receita (rdd) | 6 | 50 | linhas de `revenue_by_user.csv` menos o cabeçalho |
| Top categoria (dw) | livros: 885,52 | casa: 25.766.547,13 | estágio dw |
| Participação da top (viz) | 48,76 % | 20,20 % | estágio viz |
| Accuracy do ml | 0,9444 | 0,8112 | estágio ml |
| Sentimento neg / neu / pos (nlp) | 10 / 3 / 2 | 416.584 / 416.760 / 416.656 | estágio nlp |
| Palavras distintas (wordcount) | 14 | 18 | linhas de `wordcount.csv` menos o cabeçalho |

Receita por categoria na escala (estágios sql, dw, viz):

| Categoria | Receita | Participação |
|---|---:|---:|
| casa | 25.766.547,13 | 20,20 % |
| eletronicos | 25.745.953,17 | 20,18 % |
| moda | 25.674.345,26 | 20,12 % |
| livros | 25.315.759,77 | 19,84 % |
| esporte | 25.076.682,32 | 19,66 % |

Na amostra: livros 885,52 (48,76 %), eletronicos 679,58 (37,42 %), moda 251,16
(13,83 %).

Conferência independente da escala (pandas direto sobre `events.parquet` e
`products.parquet`, sem usar os estágios): as contagens por `event_type`, a
receita por categoria e os 50 usuários com compra coincidem exatamente com as
saídas dos estágios sql/rdd. Os arquivos antigos em `/tmp/res/escala/` e
`docs/img/dados/` são idênticos às saídas que gerei de novo (`diff`).

Observação sobre a escala: as 5 categorias têm receita quase igual (20,20 % a
19,66 %). O ranking existe, mas a diferença entre a 1ª e a 5ª é de 2,7 %. Na
amostra, com 6 compras, o ranking reflete poucas linhas e não deve ser
generalizado.

## 2. Qualidade do modelo (estágio `ml`)

Configuração fixa do enunciado: features `price`, `price_ratio`,
`user_bucket`; `DecisionTreeClassifier(random_state=42)`; `test_size=0.3`,
`random_state=42`. Reproduzi 0,9444 (amostra) e 0,8112 (escala), idênticos ao
estágio.

### 2.1 Linha de base escolhida

**Linha de base: prever sempre a classe majoritária (`converteu = 0`).**
Justificativa: o rótulo é desbalanceado (proporção real de `converteu = 0`:
0,90 na amostra e 0,8999 na escala), e a accuracy só tem significado quando
comparada com o que um modelo sem informação alcançaria. O classificador
constante é a referência mais simples, não usa nenhuma feature e é o piso que
qualquer modelo útil precisa superar. Ela usa a classe majoritária do
treino, avaliada no mesmo split de teste.

### 2.2 Árvore contra a linha de base (mesmo split)

| Medida | Amostra (teste = 18) | Escala (teste = 1.500.000) |
|---|---:|---:|
| Accuracy da árvore | 0,9444 | 0,8112 |
| Accuracy da linha de base (teste) | 0,8889 | 0,9000 |
| Proporção real de `converteu=0` (dataset inteiro) | 0,9000 | 0,8999 |
| Accuracy da árvore no treino | 1,0000 | 0,9995 |
| Precision (classe 1) | 1,0000 | 0,0989 |
| Recall (classe 1) | 0,5000 | 0,1097 |
| F1 (classe 1) | 0,6667 | 0,1040 |
| F1 da linha de base | 0,0000 | 0,0000 |
| ROC AUC | 0,7500 | 0,4994 |
| Profundidade / folhas | 4 / 7 | 143 / 644.969 |
| Matriz de confusão `[[tn, fp], [fn, tp]]` | `[[16, 0], [1, 1]]` | `[[1.200.281, 149.792], [133.479, 16.448]]` |

**Na escala a árvore fica abaixo da linha de base**: 0,8112 contra 0,9000, ou
seja, 8,9 pontos percentuais pior que "sempre responder 0". O IC 95 % de Wilson
da árvore é [0,8105; 0,8118] e o da linha de base é [0,8996; 0,9005]; não se
sobrepõem. O AUC de 0,4994 equivale a um sorteio, e a precision de 0,0989 é
praticamente a prevalência da classe positiva (0,1001), ou seja, não há ganho
sobre escolher exemplos ao acaso.

Em 5 sementes diferentes do split (mesma configuração da árvore), a accuracy
foi de 0,8107 em média (desvio-padrão 0,0005, mín. 0,8100, máx. 0,8116) e a
árvore ficou abaixo da linha de base (média 0,8999) em 5 de 5 sementes.

### 2.3 Por que a árvore perde da linha de base na escala (evidência)

1. **Sobreajuste total.** Sem limite de profundidade, a árvore chega a
   profundidade 143, com 644.969 folhas para 3.500.000 linhas de treino:
   accuracy de treino 0,9995 contra 0,8112 de teste. Ela memoriza ruído.
2. **As features não têm relação com o rótulo.** Correlação ponto-bisserial
   com `converteu` (5.000.000 linhas):

   | Feature | r | p |
   |---|---:|---:|
   | price | -0,0001 | 0,864 |
   | price_ratio | 0,0001 | 0,831 |
   | user_bucket | 0,0000 | 0,925 |

   As médias por classe também são iguais: `price` 255,02 (classe 0) contra
   254,99 (classe 1); `price_ratio` 1,0 nas duas; `user_bucket` 4,4985 contra
   4,4981.
3. **Importâncias sem sentido.** A árvore atribui 0,64 a `price`, 0,26 a
   `price_ratio` e 0,09 a `user_bucket`, mas nenhuma delas tem correlação com o
   rótulo. É importância de ruído usado para dividir folhas.
4. **Limitar a profundidade só leva ao piso.** Com `max_depth` 3, 5 e 10, a
   accuracy é 0,9000 em todos (a árvore passa a prever quase sempre 0), com F1
   entre 0,0000 e 0,0001 e AUC entre 0,5000 e 0,5007. Ou seja, o melhor que
   essas três features permitem é igualar a linha de base.
5. **Desbalanceamento ~90/10.** Uma árvore que memoriza ruído acerta a classe
   por sorteio ponderado. Como conta de verificação (aritmética, não
   medição): um preditor aleatório que acerta cada classe com a probabilidade
   da própria classe tem accuracy esperada de 0,9² + 0,1² = 0,82. A accuracy
   medida da árvore (0,8112) é essa mesma faixa.

Causa de fundo (leitura do gerador, só leitura): em `gerar_dados.py`
(`_montar_events`, linhas 198 a 232), `event_type` é sorteado com
`rnd.choices(...)`, e `price` e `user_id` são sorteados de forma independente.
Por construção, as features do enunciado não carregam informação sobre
`converteu`. Isso é uma propriedade dos dados sintéticos, não um erro do
estágio `ml`.

### 2.4 Por que 0,9444 na amostra não é confiável

- O teste tem 18 linhas, com apenas 2 positivos. **Um erro vale 5,56 pontos
  percentuais** (100/18). A árvore errou 1 linha (a que deixou de prever como
  positiva).
- A árvore acerta 17 de 18 e a linha de base acerta 16 de 18: a diferença
  entre elas é **uma única linha**. IC 95 % de Wilson da accuracy: árvore
  [0,7424; 0,9901], linha de base [0,6720; 0,9690]. Os intervalos se
  sobrepõem quase por inteiro, então não há evidência de que a árvore supere a
  linha de base.
- O resultado depende do sorteio do split. Repetindo o mesmo modelo com 200
  sementes de split, a accuracy da árvore teve média 0,8275, desvio-padrão
  0,0819, mínimo 0,6111 e máximo 1,0000. A linha de base teve média 0,9100. A
  árvore ficou **abaixo** da linha de base em 72 % das sementes.
- O treino tem 42 linhas e 4 positivos (6 no total, 2 no teste). O recall de
  0,5 se baseia em 2 positivos no teste: 1 acerto e 1 erro. A árvore tem
  treino 1,0000 (decorou as 42 linhas).
- Na amostra, `price_ratio` tem correlação 0,3941 com `converteu` (p = 0,0018)
  e as médias por classe diferem (0,9945 contra 1,0631). Com 60 linhas e 6
  positivos isso não se sustenta: na escala, com 5.000.000 linhas, a mesma
  correlação é 0,0001. Como o gerador sorteia preço e tipo de evento de forma
  independente, o mais coerente é tratar o sinal da amostra como acaso de
  amostra pequena, não como relação real. Isso é uma interpretação; o que
  foi medido é a diferença entre as duas correlações.

A accuracy da amostra serve para validar que o estágio roda e é
reprodutível (0,9444 sempre), mas não para avaliar qualidade.

### 2.5 Recomendações para o relatório

- Reportar sempre, ao lado da accuracy, a linha de base, precision, recall,
  F1 e AUC da classe 1.
- Reportar o 0,8112 da escala como resultado do estágio, junto com a
  informação de que ele é pior que a linha de base.
- Se o objetivo fosse um modelo útil, o caminho não passa por ajustar
  hiperparâmetros: seria preciso features que de fato tenham relação com a
  compra (histórico do usuário, sequência de eventos na sessão), o que os
  dados sintéticos atuais não oferecem.

## 3. Por que `event_type_idx` NÃO pode ser feature

`event_type_idx` é a codificação numérica do próprio `event_type`, e o rótulo
`converteu` é definido como "o evento é um `purchase`"
(`gerar_dados.py`, `derivar_features`: `converteu = 1 if event_type ==
"purchase" else 0`). Usá-la como feature é vazamento de rótulo (label leakage):
a feature é o rótulo codificado de outra forma, e em produção ela só existiria
depois de a compra já ter acontecido.

Mapeamento medido (junção de `features.parquet` com `events.parquet` por
`event_id`, 0 linhas sem correspondência nos dois conjuntos):
`view` = 0, `add_to_cart` = 1, `purchase` = 2.

Tabela cruzada `event_type_idx` × `converteu`:

| event_type_idx | Amostra: converteu=0 | Amostra: converteu=1 | Escala: converteu=0 | Escala: converteu=1 |
|---|---:|---:|---:|---:|
| 0 (view) | 40 | 0 | 3.002.011 | 0 |
| 1 (add_to_cart) | 14 | 0 | 1.497.651 | 0 |
| 2 (purchase) | 0 | 6 | 0 | 500.338 |

`converteu == (event_type_idx == 2)` vale em **100,0 %** das linhas nos dois
conjuntos (60 de 60 e 5.000.000 de 5.000.000). Cada valor do índice determina
o rótulo sem exceção.

Accuracy artificial medida no meu script de análise (mesmo split e mesma
árvore, com a quarta feature adicionada; o estágio `ml` não foi alterado):

| Conjunto | Accuracy | F1 | AUC | Profundidade | Importância de `event_type_idx` |
|---|---:|---:|---:|---:|---:|
| Amostra | 1,0000 | 1,0000 | 1,0000 | 1 | 1,0 |
| Escala | 1,0000 | 1,0000 | 1,0000 | 1 | 1,0 |

Uma árvore de profundidade 1 resolve o problema perfeitamente e ignora as
outras três features (importância 0). Esse 1,0 não mede capacidade preditiva e
esconde o resultado real da seção 2 (accuracy 0,8112 e AUC 0,4994 sem a
feature). Por isso o enunciado a exclui, e o estágio `ml` usa só `price`,
`price_ratio` e `user_bucket`.

## 4. Sentimento calculado × `rating`

Cruzamento da saída do estágio `nlp` (`sentiment.csv`) com o `rating` de
`reviews.jsonl`, por `review_id` (junção completa: 15 de 15 na amostra e
1.250.000 de 1.250.000 na escala).

### 4.1 Escala (1.250.000 reviews)

| sentiment \ rating | 1 | 2 | 3 | 4 | 5 | Total | Rating médio |
|---|---:|---:|---:|---:|---:|---:|---:|
| neg | 207.701 | 208.883 | 0 | 0 | 0 | 416.584 | 1,5014 |
| neu | 0 | 0 | 416.760 | 0 | 0 | 416.760 | 3,0000 |
| pos | 0 | 0 | 0 | 208.363 | 208.293 | 416.656 | 4,4999 |

### 4.2 Amostra (15 reviews)

| sentiment \ rating | 1 | 2 | 3 | 4 | 5 | Total | Rating médio |
|---|---:|---:|---:|---:|---:|---:|---:|
| neg | 5 | 5 | 0 | 0 | 0 | 10 | 1,5 |
| neu | 0 | 0 | 3 | 0 | 0 | 3 | 3,0 |
| pos | 0 | 0 | 0 | 2 | 0 | 2 | 4,0 |

### 4.3 Concordância

| Medida | Amostra | Escala |
|---|---:|---:|
| pos ⇒ rating ≥ 4 | 100 % | 100 % |
| neg ⇒ rating ≤ 2 | 100 % | 100 % |
| neu ⇒ rating = 3 | 100 % | 100 % |
| rating ≥ 4 ⇒ pos | 100 % | 100 % |
| rating ≤ 2 ⇒ neg | 100 % | 100 % |
| rating = 3 ⇒ neu | 100 % | 100 % |
| Concordância em 3 classes (≥4 pos, 3 neu, ≤2 neg) | 100 % | 100 % |
| Spearman (neg=-1, neu=0, pos=+1 contra rating) | 0,8702 | 0,9702 |
| Pares pos com rating ≤ 2 / neg com rating ≥ 4 | 0 / 0 | 0 / 0 |

O Spearman não chega a 1,0 apesar da concordância perfeita porque o sentimento
tem 3 níveis e o rating tem 5: os ratings 1 e 2 caem ambos em `neg`, e 4 e 5
em `pos`, gerando empates.

### 4.4 O que isso significa (e o que não)

A relação é perfeita, mas isso vem da forma como os textos foram gerados, não
da qualidade do léxico:

- Há apenas **9 textos distintos** nos 1.250.000 reviews (7 na amostra). Cada
  rating usa um conjunto fixo de textos: rating 1 e 2 usam 3 textos
  negativos, rating 3 usa 3 textos sem nenhuma palavra do léxico, rating 4 e 5
  usam 3 textos positivos. O vocabulário total é de 48 palavras distintas.
- O léxico do enunciado foi escrito com as palavras desse mesmo vocabulário.
  A concordância de 100 % mostra que o classificador reproduz o gerador, e
  não que ele generaliza a texto real.
- O sentimento não distingue 1 de 2 nem 4 de 5: dentro de cada grupo os
  textos são sorteados sem relação com o rating (por exemplo, o texto
  "pessimo quebrou rapido nao recomendo" aparece 69.570 vezes com rating 1 e
  69.855 vezes com rating 2).
- Os 416.760 reviews `neu` têm **zero** palavras do léxico; nenhum `neu` vem
  de empate entre positivas e negativas (0 casos). Na prática, `neu` aqui
  significa "sem evidência", não "equilibrado".

## 5. Limitações da abordagem de sentimento e melhorias

Exemplos reais do dataset e testes diretos da função `_sentimento` de
`src/nlp.py` (executada em modo leitura, `/tmp/analise/limites_demo.py`):

| Limitação | Exemplo medido | Resultado do estágio |
|---|---|---|
| Negação ignorada | "pessimo quebrou rapido nao recomendo" (139.425 reviews têm "nao", 11,15 %) | `recomendo` conta como positivo; o rótulo `neg` sai certo só porque há 3 palavras negativas contra 1 |
| Negação de palavra positiva | "nao gostei", "nao recomendo", "nao funcionou" | `neu` (o "nao" negativo empata com o positivo), deveria ser `neg` |
| "nao" invertendo uma negativa | "nao e ruim" | `neg`, deveria ser positivo ou neutro |
| "nao" em lista negativa | "nao quebrou" | `neg`, deveria ser positivo |
| "muito"/"bem" tratados como positivos | "bem caro", "muito demorado", "bem pior que o anunciado" | `pos` nos três, e são críticas |
| Intensificador cancelando negativa | "muito ruim" | `neu` (muito=+1, ruim=-1), deveria ser `neg` |
| Texto sem palavra do léxico vira `neu` | "razoavel cumpre o basico sem surpresas", "produto ok dentro do esperado nada demais" | `neu`, correto por acaso aqui, mas "sem evidência" e "neutro" ficam misturados |
| Sem acentos | "não gostei", "péssimo", "ótima qualidade" | "não gostei" sai `pos` (o token "não" não casa com `nao`, mas "gostei" casa); "péssimo" sai `neu`; "ótima qualidade" sai `pos` só por "qualidade" |
| Flexão de gênero e variantes | "entrega rapido" contra "entrega rapida" | `rapido` não está no léxico; `rapida` sim (`neu` contra `pos`) |
| Pontuação colada | "ruim.", "gostei!", "ruim, nunca mais" | `neu` nos três, pois o token `ruim.` não casa com `ruim` |
| Frase mista | "pessimo mas gostei" | `neu` (1 negativa contra 1 positiva), sem peso por estrutura |

Observação sobre os acentos: nos 1.250.000 reviews medidos, 0 textos têm
acento (consistente com o léxico sem acentos), então esse problema não aparece
nos dados sintéticos, mas apareceria em texto real em português.

O que melhoraria, em ordem de impacto esperado para texto real:

1. **Normalização e tokenização**: remover pontuação, minúsculas, remover
   acentos de forma consistente (no texto e no léxico), com `str.translate` ou
   `unicodedata`, em vez de `split()` puro.
2. **Negação**: janela de 1 a 3 tokens após "nao/nunca/sem" invertendo a
   polaridade da palavra seguinte.
3. **Lematização**: unificar `rapido`, `rapida`, `rapidos`, etc. (por exemplo
   com spaCy `pt_core_news` ou stanza).
4. **Léxico validado e maior**: usar um léxico em português publicado (por
   exemplo SentiLex-PT ou OpLexicon), com pesos de polaridade e tratamento
   separado para intensificadores ("muito", "bem", "super"), que modulam a
   palavra seguinte e não têm polaridade própria.
5. **Modelo supervisionado com o `rating` como rótulo fraco**: TF-IDF e
   regressão logística, ou um modelo de linguagem em português ajustado. Isso
   só vale com texto mais variado: com 9 textos distintos, o modelo
   decoraria os 9 textos.
6. **Avaliação em dados reais**: um conjunto anotado à mão (ao menos algumas
   centenas de reviews) com precision/recall por classe. A concordância de
   100 % com o `rating` medida aqui não prova nada sobre texto real.

## Como medi

Todos os comandos rodam a partir da raiz do repositório. `D` abaixo é o
wrapper `/tmp/analise/d.sh`, que executa
`docker run --rm --network none -v "$PWD":/app:ro -v /tmp/res2:/out -v /tmp/analise:/an bigdata "$@"`.

| Métrica | Comando |
|---|---|
| Imagem | `docker build -t bigdata .` |
| Estágios na amostra e tempos | `docker run --rm --network none -v "$PWD":/app -v /tmp/res2:/out -v /tmp/analise:/an bigdata bash /an/stages.sh amostra data/amostra 600` |
| Estágios na escala e tempos | `docker run --rm --network none -v "$PWD":/app -v /tmp/res2:/out -v /tmp/analise:/an bigdata bash /an/stages.sh escala aws-lab/data/escala 1500` (saídas em `/tmp/res2/{amostra,escala}/`, tempos em `tempos.tsv`) |
| Tempo por estágio | `python3 /an/timer.py <timeout> <nome> <tempos.tsv> -- ./run.sh <estágio> --input ... --output ...` (chamado por `stages.sh`) |
| Falha do stream (OOM) | `grep -n OutOfMemoryError /tmp/res2/escala/stream.log` |
| Repetição do stream com heap 8 GiB | `D bash /an/retry_heap.sh` (define `PYSPARK_SUBMIT_ARGS="--driver-memory 8g pyspark-shell"`, timeout de 1500 s) |
| Contagens por `event_type`, receita, usuários (escala) | `python3 /tmp/analise/confere_escala.py` |
| Nº de linhas das entradas | `wc -l aws-lab/data/escala/events.jsonl aws-lab/data/escala/reviews.jsonl aws-lab/data/escala/titles.txt` |
| Reprodução da accuracy (0,9444 / 0,8112) | `cat /tmp/res2/{amostra,escala}/ml_metrics.json` (saída do `./run.sh ml`) e `D python3 /an/ml_analise.py <dir> ...` (campo `acc_arvore_teste`) |
| Linha de base, precision, recall, F1, AUC, profundidade, treino × teste, importâncias, correlações, IC de Wilson, sementes | `D python3 /an/ml_analise.py data/amostra /out/analise/ml_amostra.json` e `D python3 /an/ml_analise.py aws-lab/data/escala /out/analise/ml_escala.json` |
| Tabela cruzada `event_type_idx` × `converteu`, 100 % de `converteu == (idx == 2)`, accuracy com a feature | mesmos dois comandos acima (campos `crosstab_event_type_idx_x_converteu`, `converteu_igual_idx_eq_purchase_pct`, `com_event_type_idx`) |
| Sentimento × rating, rating médio, concordância, Spearman, exemplos | `D python3 /an/nlp_analise.py data/amostra/reviews.jsonl /out/amostra/sentiment.csv` e `D python3 /an/nlp_analise.py aws-lab/data/escala/reviews.jsonl /out/escala/sentiment.csv` |
| Limitações do léxico (negação, "muito"/"bem", acentos) | `D python3 /an/limites_demo.py` |
| Origem da independência das features | leitura de `gerar_dados.py`, linhas 198 a 232 e 293 a 316 (sem executar nem alterar) |

Observações de reprodução: o `ml_analise.py` na escala leva mais de 10 minutos
(vários treinos de árvore completa em 3,5 milhões de linhas). A repetição
`retry_heap.sh` gasta 25 minutos até o limite de tempo. Nenhum arquivo em
`src/`, `gerar_dados.py` ou `data/amostra/` foi modificado
(`git status` mostra apenas `src/api.py` já modificado antes desta tarefa).
