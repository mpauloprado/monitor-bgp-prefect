"""Gravações no Postgres. As tabelas são criadas por sql/init.sql na primeira subida."""
import os
from datetime import datetime

import psycopg


def conectar():
    # A URL (com usuário e senha) vem do docker-compose.yml, que lê o .env.
    return psycopg.connect(os.environ["DADOS_DB_URL"])


def gravar_leitura(conexao, janela: datetime, run_id: str, leitura: dict):
    # Chave (janela, prefixo): rodar de novo a mesma janela atualiza a linha em vez de duplicar.
    conexao.execute(
        """INSERT INTO leituras (janela, prefixo, peers, origens, visivel, rota_suspeita, motivo, simulado, flow_run_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (janela, prefixo) DO UPDATE SET
               peers = EXCLUDED.peers, origens = EXCLUDED.origens, visivel = EXCLUDED.visivel,
               rota_suspeita = EXCLUDED.rota_suspeita, motivo = EXCLUDED.motivo, simulado = EXCLUDED.simulado,
               flow_run_id = EXCLUDED.flow_run_id, lido_em = now()""",
        (janela, leitura["prefixo"], leitura["peers"], leitura["origens"], leitura["visivel"],
         leitura["rota_suspeita"], leitura["motivo"], leitura["simulado"], run_id),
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


def gravar_resumo(conexao, data: str) -> list[tuple]:
    """Calcula o resumo do dia a partir das leituras e eventos e grava (ou regrava) em resumo_diario."""
    return conexao.execute(
        """INSERT INTO resumo_diario (data, prefixo, leituras, leituras_visiveis, disponibilidade,
                                      leituras_rota_suspeita, eventos_abertos)
           SELECT %(data)s::date, l.prefixo, count(*), count(*) FILTER (WHERE l.visivel),
                  round(100.0 * count(*) FILTER (WHERE l.visivel) / count(*), 2),
                  count(*) FILTER (WHERE l.rota_suspeita),
                  (SELECT count(*) FROM eventos e
                    WHERE e.prefixo = l.prefixo AND (e.inicio AT TIME ZONE 'America/Sao_Paulo')::date = %(data)s::date)
             FROM leituras l
            WHERE (l.janela AT TIME ZONE 'America/Sao_Paulo')::date = %(data)s::date
            GROUP BY l.prefixo
           ON CONFLICT (data, prefixo) DO UPDATE SET
               leituras = EXCLUDED.leituras, leituras_visiveis = EXCLUDED.leituras_visiveis,
               disponibilidade = EXCLUDED.disponibilidade, leituras_rota_suspeita = EXCLUDED.leituras_rota_suspeita,
               eventos_abertos = EXCLUDED.eventos_abertos, gerado_em = now()
           RETURNING prefixo, leituras, disponibilidade, leituras_rota_suspeita, eventos_abertos""",
        {"data": data},
    ).fetchall()
