-- Modelo dimensional MercadoFacil (esquema estrela). SQL ANSI simples; validado no sqlite3.
-- Chaves substitutas (_sk) inteiras; chaves naturais mantidas como atributos.

CREATE TABLE dim_produto (
    produto_sk     INTEGER PRIMARY KEY,          -- surrogate
    product_id     INTEGER NOT NULL,             -- chave natural (origem)
    category       VARCHAR(50)  NOT NULL,
    brand          VARCHAR(50)  NOT NULL,
    title          VARCHAR(200),
    preco_catalogo DECIMAL(10,2),
    vigencia_ini   DATE NOT NULL,                -- SCD tipo 2
    vigencia_fim   DATE NOT NULL,                -- 9999-12-31 = versao atual
    atual          SMALLINT NOT NULL DEFAULT 1,
    UNIQUE (product_id, vigencia_ini)
);

CREATE TABLE dim_usuario (
    usuario_sk INTEGER PRIMARY KEY,              -- -1 = desconhecido / sem cadastro
    user_id    INTEGER,                          -- chave natural (NULL no membro -1)
    UNIQUE (user_id)
);

CREATE TABLE dim_tempo (                         -- grao: 1 hora
    tempo_sk   INTEGER PRIMARY KEY,              -- AAAAMMDDHH
    data       DATE NOT NULL,
    ano        SMALLINT NOT NULL,
    mes        SMALLINT NOT NULL,
    dia        SMALLINT NOT NULL,
    hora       SMALLINT NOT NULL CHECK (hora BETWEEN 0 AND 23),
    dia_semana SMALLINT NOT NULL CHECK (dia_semana BETWEEN 1 AND 7), -- 1=segunda
    nome_dia_semana VARCHAR(15) NOT NULL
);

CREATE TABLE dim_tipo_evento (
    tipo_evento_sk INTEGER PRIMARY KEY,
    event_type     VARCHAR(30) NOT NULL UNIQUE,  -- view, add_to_cart, purchase
    eh_receita     SMALLINT NOT NULL             -- 1 so para purchase
);

-- Fato 1. Grao: 1 evento de navegacao/compra por linha.
CREATE TABLE fato_evento (
    event_id       VARCHAR(30) PRIMARY KEY,      -- dimensao degenerada
    produto_sk     INTEGER NOT NULL REFERENCES dim_produto (produto_sk),
    usuario_sk     INTEGER NOT NULL REFERENCES dim_usuario (usuario_sk),
    tempo_sk       INTEGER NOT NULL REFERENCES dim_tempo (tempo_sk),
    tipo_evento_sk INTEGER NOT NULL REFERENCES dim_tipo_evento (tipo_evento_sk),
    ts_epoch       BIGINT NOT NULL,              -- instante exato (UTC)
    qtd_eventos    SMALLINT NOT NULL DEFAULT 1,  -- aditiva
    preco_evento   DECIMAL(10,2),                -- NAO aditiva em geral
    receita        DECIMAL(12,2) NOT NULL DEFAULT 0 -- = price se purchase, senao 0; aditiva
);

-- Fato 2. Grao: 1 review por linha (sem usuario nem tempo na origem).
CREATE TABLE fato_review (
    review_id  VARCHAR(30) PRIMARY KEY,
    produto_sk INTEGER NOT NULL REFERENCES dim_produto (produto_sk),
    rating     SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5), -- nao aditiva: usar AVG
    qtd_reviews SMALLINT NOT NULL DEFAULT 1
);

CREATE INDEX ix_fev_produto ON fato_evento (produto_sk);
CREATE INDEX ix_fev_tempo   ON fato_evento (tempo_sk);

-- Pergunta de negocio: por categoria, qual a receita, o ticket medio e a taxa de
-- conversao view -> purchase (compras / visualizacoes)?
SELECT p.category                                              AS categoria,
       SUM(CASE WHEN t.event_type = 'view'     THEN f.qtd_eventos ELSE 0 END) AS views,
       SUM(CASE WHEN t.event_type = 'purchase' THEN f.qtd_eventos ELSE 0 END) AS compras,
       ROUND(SUM(f.receita), 2)                                AS receita,
       ROUND(SUM(f.receita) * 1.0 /
             NULLIF(SUM(CASE WHEN t.event_type = 'purchase' THEN f.qtd_eventos ELSE 0 END), 0), 2) AS ticket_medio,
       ROUND(100.0 * SUM(CASE WHEN t.event_type = 'purchase' THEN f.qtd_eventos ELSE 0 END) /
             NULLIF(SUM(CASE WHEN t.event_type = 'view' THEN f.qtd_eventos ELSE 0 END), 0), 1) AS conversao_pct
FROM fato_evento f
JOIN dim_produto     p ON p.produto_sk = f.produto_sk
JOIN dim_tipo_evento t ON t.tipo_evento_sk = f.tipo_evento_sk
JOIN dim_tempo       d ON d.tempo_sk = f.tempo_sk
GROUP BY p.category
ORDER BY receita DESC;
