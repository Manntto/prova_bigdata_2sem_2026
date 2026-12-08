# Visualização de dados

Os dois gráficos usam resultados reais dos estágios, executados no container (`bigdata`, sem rede) sobre o dataset de **escala** (5.000.000 eventos, `aws-lab/data/escala`). Os CSVs usados (pequenos) estão em `docs/img/dados/`. O script gerador é `docs/img/gerar_graficos.py`.

## Gráfico 1: receita por categoria

![Receita por categoria](img/receita_por_categoria.png)

**(a) Pergunta de negócio.** Quais categorias geram mais receita, e o quanto cada uma pesa no total?

**(b) Leitura.** As cinco categorias têm receita muito parecida (R$ 25,08 mi a R$ 25,77 mi, cerca de 20% cada); não há categoria líder clara. A primeira (casa) supera a última (esporte) em R$ 0,69 mi, ou 0,54 ponto percentual de participação. O ranking existe, mas a diferença é pequena e não sustenta, sozinha, uma decisão de priorizar uma categoria.

**(c) Justificativa do tipo.** Barras verticais, ordenadas por rank, porque comparam uma medida (receita) entre categorias discretas e permitem ler o valor pelo comprimento. O eixo y começa em zero: truncá-lo faria diferenças de 2,7% parecerem enormes. Os rótulos trazem o valor e o `pct_share` para a comparação não depender só da altura.

**Por que não pizza.** Cinco fatias de 19,66% a 20,20% são quase idênticas. Comparar ângulos e áreas é impreciso para diferenças dessa ordem, e o leitor não conseguiria ordenar as categorias. Barras alinhadas na mesma base tornam a ordem e a proximidade dos valores visíveis.

Dados (`docs/img/dados/escala_dashboard_dataset.csv`, saída do estágio `viz`):

| rank | categoria | receita (R$) | pct_share (%) |
|---|---|---|---|
| 1 | casa | 25.766.547,13 | 20,20 |
| 2 | eletronicos | 25.745.953,17 | 20,18 |
| 3 | moda | 25.674.345,26 | 20,12 |
| 4 | livros | 25.315.759,77 | 19,84 |
| 5 | esporte | 25.076.682,32 | 19,66 |

Receita total: R$ 127.579.287,65.

## Gráfico 2: funil de eventos

![Funil de eventos](img/funil_eventos.png)

**(a) Pergunta de negócio.** Em que etapa da jornada (visualizar, adicionar ao carrinho, comprar) perdemos mais clientes?

**(b) Leitura.** Metade das visualizações vira carrinho (49,9%), um terço dos carrinhos vira compra (33,4%) e 16,7% das visualizações terminam em compra. A maior perda proporcional está entre carrinho e compra (66,6% dos eventos de carrinho não têm compra correspondente). Atenção: são contagens de eventos, não de usuários ou sessões, então as taxas são razões entre volumes, não taxas de conversão por usuário.

**(c) Justificativa do tipo.** Barras horizontais em ordem de etapa, com comprimento proporcional à contagem e eixo começando em zero. O formato de funil mostra a queda entre etapas, e a orientação horizontal acomoda os nomes dos eventos e o texto das taxas sem rotacionar rótulos.

Dados (`docs/img/dados/escala_event_counts.csv`; total 5.000.000):

| etapa | eventos | taxa sobre a etapa anterior |
|---|---|---|
| view | 3.002.011 | n/a |
| add_to_cart | 1.497.651 | 49,89% |
| purchase | 500.338 | 33,41% (16,67% sobre view) |

**Limitação na origem dos dados.** O estágio `stream` grava arquivos de 10 linhas por micro-lote (`LINES_PER_FILE = 10`). Na escala isso gera cerca de 500 mil arquivos e o Spark falhou com `OutOfMemoryError: Java heap space` (executado no container, ~15 GB de RAM no host, configuração padrão). Por isso as contagens da escala foram obtidas com `docs/img/contar_eventos.py`, um agrupamento por `event_type` lendo `events.jsonl` linha a linha. Para validar o método, rodei o `stream` real na amostra (view 40, add_to_cart 14, purchase 6) e o mesmo script na amostra: os dois CSVs são idênticos. O estágio `stream` não foi alterado.

## Como reproduzir

Todos os comandos na raiz do repositório. Primeiro a imagem (se necessário):

```bash
docker build -t bigdata .
```

Escala (receita; o `stream` não roda nela, ver limitação acima):

```bash
mkdir -p /tmp/res/escala /tmp/res/amostra
R="docker run --rm --network none -v $PWD:/app -v /tmp/res:/tmp/res bigdata ./run.sh"
$R sql --input aws-lab/data/escala --output /tmp/res/escala/revenue_by_category.csv
$R dw  --input /tmp/res/escala/revenue_by_category.csv --output /tmp/res/escala/top_categories.csv
$R viz --input /tmp/res/escala/top_categories.csv --output /tmp/res/escala/dashboard_dataset.csv
```

Escala (contagem de eventos) e conferência do método na amostra:

```bash
docker run --rm --network none -v "$PWD":/app -v /tmp:/tmp bigdata python3 docs/img/contar_eventos.py aws-lab/data/escala/events.jsonl /tmp/res/escala/event_counts.csv
$R stream --input data/amostra/events.jsonl --output /tmp/res/amostra/event_counts.csv
docker run --rm --network none -v "$PWD":/app -v /tmp:/tmp bigdata python3 docs/img/contar_eventos.py data/amostra/events.jsonl /tmp/res/amostra/event_counts_check.csv
diff /tmp/res/amostra/event_counts.csv /tmp/res/amostra/event_counts_check.csv   # sem diferenças
```

Amostra (cadeia completa, também executada): `stream`, `sql`, `dw` e `viz` sobre `data/amostra` produzem `livros 885,52 (48,76%)`, `eletronicos 679,58 (37,42%)`, `moda 251,16 (13,83%)`; ela tem só 3 categorias e 60 eventos, por isso não foi usada nos gráficos.

Gráficos (no host, fora do container; usa matplotlib, que não está no `requirements.txt`):

```bash
cp /tmp/res/escala/dashboard_dataset.csv docs/img/dados/escala_dashboard_dataset.csv
cp /tmp/res/escala/event_counts.csv docs/img/dados/escala_event_counts.csv
pip install --user matplotlib
python3 docs/img/gerar_graficos.py
```
