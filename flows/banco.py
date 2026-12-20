"""Gravações no Postgres. As tabelas são criadas por sql/init.sql na primeira subida."""
import os
from datetime import datetime

import psycopg


def conectar():
    # A URL (com usuário e senha) vem do docker-compose.yml, que lê o .env.
    return psycopg.connect(os.environ["DADOS_DB_URL"])


def gravar_leitura(conexao, janela: datetime, run_id: str, leitura: dict):
    # Chave (janela, prefixo): rodar de novo a mesma janela atualiza a linha em vez de duplicar.
    # Uma falha da API (SEM_LEITURA) não apaga uma leitura boa que já exista na mesma janela.
    conexao.execute(
        """INSERT INTO leituras (janela, prefixo, situacao, peers, origens, vizinhos, motivo, tentativas,
                                 simulado, flow_run_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (janela, prefixo) DO UPDATE SET
               situacao = EXCLUDED.situacao, peers = EXCLUDED.peers, origens = EXCLUDED.origens,
               vizinhos = EXCLUDED.vizinhos, motivo = EXCLUDED.motivo, tentativas = EXCLUDED.tentativas,
               simulado = EXCLUDED.simulado, flow_run_id = EXCLUDED.flow_run_id, lido_em = now()
           WHERE EXCLUDED.situacao <> 'SEM_LEITURA' OR leituras.situacao = 'SEM_LEITURA'""",
        (janela, leitura["prefixo"], leitura["situacao"], leitura["peers"], leitura["origens"], leitura["vizinhos"],
         leitura["motivo"], leitura["tentativas"], leitura["simulado"], run_id),
    )


def atualizar_eventos(conexao, janela: datetime, leitura: dict) -> list[str]:
    """Abre evento para problema novo e resolve o que deixou de existir. Devolve o que mudou."""
    prefixo = leitura["prefixo"]
    problemas = dict(leitura["problemas"])
    abertos = {tipo: (id_evento, inicio) for id_evento, tipo, inicio in conexao.execute(
        "SELECT id, tipo, inicio FROM eventos WHERE prefixo = %s AND status = 'ABERTO'", (prefixo,))}

    mudancas = []
    for tipo, motivo in problemas.items():
        if tipo not in abertos:
            # ON CONFLICT DO NOTHING: rodar de novo a mesma janela não abre o mesmo evento duas vezes.
            novo = conexao.execute(
                """INSERT INTO eventos (prefixo, tipo, status, inicio, motivo, simulado)
                   VALUES (%s, %s, 'ABERTO', %s, %s, %s) ON CONFLICT DO NOTHING RETURNING id""",
                (prefixo, tipo, janela, motivo, leitura["simulado"]),
            ).fetchone()
            if novo:
                mudancas.append(f"ABERTO {tipo} em {prefixo}: {motivo}")

    for tipo, (id_evento, inicio) in abertos.items():
        # Só resolve em uma janela posterior à de abertura.
        if tipo not in problemas and janela > inicio:
            conexao.execute("UPDATE eventos SET status = 'RESOLVIDO', fim = %s WHERE id = %s", (janela, id_evento))
            mudancas.append(f"RESOLVIDO {tipo} em {prefixo}, depois de {janela - inicio}")
    return mudancas


def contar_eventos_abertos(conexao) -> int:
    return conexao.execute("SELECT count(*) FROM eventos WHERE status = 'ABERTO'").fetchone()[0]


def gravar_resumo(conexao, inicio: datetime, fim: datetime) -> list[tuple]:
    """Calcula o resumo do período a partir das leituras e eventos e grava (ou regrava) em resumo_24h."""
    return conexao.execute(
        """INSERT INTO resumo_24h (periodo_fim, prefixo, periodo_inicio, leituras, sem_leitura, disponibilidade,
                                   leituras_rota_suspeita, eventos)
           SELECT %(fim)s, l.prefixo, %(inicio)s,
                  count(*) FILTER (WHERE l.situacao <> 'SEM_LEITURA'),
                  count(*) FILTER (WHERE l.situacao = 'SEM_LEITURA'),
                  round(100.0 * count(*) FILTER (WHERE l.situacao NOT IN ('SEM_LEITURA')
                                                   AND l.situacao NOT LIKE '%%PERDA_VISIBILIDADE%%')
                        / nullif(count(*) FILTER (WHERE l.situacao <> 'SEM_LEITURA'), 0), 2),
                  count(*) FILTER (WHERE l.situacao LIKE '%%ROTA_SUSPEITA%%'),
                  (SELECT count(*) FROM eventos e
                    WHERE e.prefixo = l.prefixo AND e.inicio >= %(inicio)s AND e.inicio < %(fim)s)
             FROM leituras l
            WHERE l.janela >= %(inicio)s AND l.janela < %(fim)s
            GROUP BY l.prefixo
           ON CONFLICT (periodo_fim, prefixo) DO UPDATE SET
               periodo_inicio = EXCLUDED.periodo_inicio, leituras = EXCLUDED.leituras,
               sem_leitura = EXCLUDED.sem_leitura, disponibilidade = EXCLUDED.disponibilidade,
               leituras_rota_suspeita = EXCLUDED.leituras_rota_suspeita, eventos = EXCLUDED.eventos,
               gerado_em = now()
           RETURNING prefixo, leituras, sem_leitura, disponibilidade, leituras_rota_suspeita, eventos""",
        {"inicio": inicio, "fim": fim},
    ).fetchall()


def eventos_do_periodo(conexao, inicio: datetime, fim: datetime) -> list[tuple]:
    """Eventos que começaram no período ou que ainda estavam abertos nele."""
    return conexao.execute(
        """SELECT prefixo, tipo, status, inicio, duracao, simulado FROM eventos
            WHERE inicio < %(fim)s AND (fim IS NULL OR fim >= %(inicio)s)
            ORDER BY inicio""",
        {"inicio": inicio, "fim": fim},
    ).fetchall()
