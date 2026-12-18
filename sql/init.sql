-- Roda uma vez, na primeira subida do Postgres (volume vazio).
-- O banco "prefect" (do Prefect server) é criado pela variável POSTGRES_DB; este script cria o banco do monitor.
CREATE DATABASE monitor_bgp;
\connect monitor_bgp

-- Uma leitura por prefixo a cada janela de 15 minutos. Reexecutar a mesma janela atualiza a linha.
CREATE TABLE leituras (
    janela        timestamptz NOT NULL,      -- início da janela de 15 minutos
    prefixo       text        NOT NULL,
    peers         int         NOT NULL,      -- peers do RIPE RIS que veem o prefixo
    origens       text        NOT NULL,      -- ASNs de origem vistos, ex.: '268581, 53013'
    visivel       boolean     NOT NULL,      -- false = perda de visibilidade
    rota_suspeita boolean     NOT NULL,
    motivo        text,
    simulado      boolean     NOT NULL DEFAULT false,
    flow_run_id   text        NOT NULL,
    lido_em       timestamptz NOT NULL DEFAULT now(),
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

-- Resumo de cada dia (horário de Brasília), gerado pelo flow resumo-diario.
CREATE TABLE resumo_diario (
    data                   date          NOT NULL,
    prefixo                text          NOT NULL,
    leituras               int           NOT NULL,
    leituras_visiveis      int           NOT NULL,
    disponibilidade        numeric(5, 2) NOT NULL,   -- % das leituras com o prefixo visível
    leituras_rota_suspeita int           NOT NULL,
    eventos_abertos        int           NOT NULL,   -- eventos que começaram no dia
    gerado_em              timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (data, prefixo)
);
