-- Roda uma vez, na primeira subida do Postgres (volume vazio).
-- O banco "prefect" (do Prefect server) é criado pela variável POSTGRES_DB; este script cria o banco do monitor.
CREATE DATABASE monitor_bgp;
\connect monitor_bgp

-- Uma leitura por prefixo a cada janela (padrão: 15 minutos). Reexecutar a mesma janela atualiza a linha.
CREATE TABLE leituras (
    janela      timestamptz NOT NULL,      -- início da janela
    prefixo     text        NOT NULL,
    situacao    text        NOT NULL,      -- OK, PERDA_VISIBILIDADE, ROTA_SUSPEITA (ou as duas) ou SEM_LEITURA
    peers       int,                       -- peers do RIPE RIS que veem o prefixo (vazio se SEM_LEITURA)
    origens     text,                      -- origens vistas e quantos peers, ex.: '22381 (352)'
    vizinhos    text,                      -- vizinhos da origem e quantos peers, ex.: '28329 (125), 37468 (90)'
    motivo      text,
    tentativas  int         NOT NULL,      -- consultas à API (1 = deu certo de primeira; 4 = esgotou o retry)
    simulado    boolean     NOT NULL DEFAULT false,
    flow_run_id text        NOT NULL,
    lido_em     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (janela, prefixo)
);

-- Só mudanças de estado: um evento abre quando o problema aparece e é resolvido quando some.
CREATE TABLE eventos (
    id       serial      PRIMARY KEY,
    prefixo  text        NOT NULL,
    tipo     text        NOT NULL,           -- PERDA_VISIBILIDADE ou ROTA_SUSPEITA
    status   text        NOT NULL,           -- ABERTO ou RESOLVIDO
    inicio   timestamptz NOT NULL,
    fim      timestamptz,
    duracao  interval GENERATED ALWAYS AS (fim - inicio) STORED,
    motivo   text        NOT NULL,
    simulado boolean     NOT NULL DEFAULT false,
    UNIQUE (prefixo, tipo, inicio)
);
-- No máximo um evento aberto por prefixo e tipo.
CREATE UNIQUE INDEX eventos_um_aberto ON eventos (prefixo, tipo) WHERE status = 'ABERTO';

-- Resumo das 24 horas antes de periodo_fim, gerado pelo flow resumo-diario.
CREATE TABLE resumo_24h (
    periodo_fim            timestamptz   NOT NULL,
    prefixo                text          NOT NULL,
    periodo_inicio         timestamptz   NOT NULL,
    leituras               int           NOT NULL,   -- leituras com resposta da API
    sem_leitura            int           NOT NULL,   -- janelas em que a API falhou
    disponibilidade        numeric(5, 2),            -- % das leituras com o prefixo visível
    leituras_rota_suspeita int           NOT NULL,
    eventos                int           NOT NULL,   -- eventos que começaram no período
    gerado_em              timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (periodo_fim, prefixo)
);
