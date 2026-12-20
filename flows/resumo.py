"""Resumo das últimas 24 horas, para o início do turno do NOC.

Roda às 07:00 (America/Sao_Paulo) e cobre das 07:00 do dia anterior até as 07:00. Um Quick run cobre as 24 horas
até o momento em que foi disparado. O fim do período vem do horário agendado da run, então rodar de novo a
mesma run regrava o mesmo resumo em vez de duplicar.
"""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.runtime import flow_run

from flows import banco

BRASILIA = ZoneInfo("America/Sao_Paulo")


@task
def calcular_resumo(inicio: datetime, fim: datetime) -> tuple[list[tuple], list[tuple]]:
    with banco.conectar() as conexao:
        return banco.gravar_resumo(conexao, inicio, fim), banco.eventos_do_periodo(conexao, inicio, fim)


@flow(name="resumo-diario", log_prints=True)
def resumo_diario():
    agendada = datetime.fromtimestamp(flow_run.scheduled_start_time.timestamp(), tz=timezone.utc)
    fim = agendada.replace(second=0, microsecond=0)
    inicio = fim - timedelta(hours=24)
    periodo = f"{inicio.astimezone(BRASILIA):%d/%m %H:%M} a {fim.astimezone(BRASILIA):%d/%m %H:%M} (Brasília)"

    linhas, eventos = calcular_resumo(inicio, fim)
    linhas = sorted(linhas)
    if not linhas:
        print(f"Nenhuma leitura de {periodo}.")
        return

    print(f"Resumo de {periodo}")
    for prefixo, leituras, sem_leitura, disponibilidade, suspeitas, n_eventos in linhas:
        print(f"{prefixo:<16} {leituras:>3} leituras | disponibilidade {disponibilidade}% | "
              f"{suspeitas} com rota suspeita | {sem_leitura} sem leitura (falha da API) | {n_eventos} evento(s)")
    print(f"Eventos no período: {len(eventos)}")
    for prefixo, tipo, status, inicio_ev, duracao, simulado in eventos:
        print(f"  {inicio_ev.astimezone(BRASILIA):%d/%m %H:%M} {prefixo:<16} {tipo:<18} {status:<9} "
              f"{'duração ' + str(duracao) if duracao else 'ainda aberto'}{' (simulado)' if simulado else ''}")

    create_table_artifact(
        key="resumo-24h",
        table=[{"prefixo": p, "leituras": l, "disponibilidade (%)": float(d) if d is not None else None,
                "com rota suspeita": s, "sem leitura": sl, "eventos": e} for p, l, sl, d, s, e in linhas],
        description=f"Resumo de {periodo}. Eventos no período: {len(eventos)}.",
    )


if __name__ == "__main__":
    resumo_diario()
