"""Resumo diário: disponibilidade externa de cada prefixo e eventos do dia.

Roda às 07:00 (America/Sao_Paulo) e resume o dia anterior. Pode ser rodado para qualquer data pelo parâmetro
"data" (AAAA-MM-DD); rodar de novo regrava o resumo daquele dia.
"""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from prefect import flow, task

from flows import banco


@task
def calcular_resumo(data: str) -> list[tuple]:
    with banco.conectar() as conexao:
        return banco.gravar_resumo(conexao, data)


@flow(name="resumo-diario", log_prints=True)
def resumo_diario(data: str | None = None):
    if not data:
        data = (datetime.now(ZoneInfo("America/Sao_Paulo")).date() - timedelta(days=1)).isoformat()

    linhas = sorted(calcular_resumo(data))
    if not linhas:
        print(f"Nenhuma leitura em {data}.")
        return
    print(f"Resumo de {data}")
    for prefixo, leituras, disponibilidade, suspeitas, eventos in linhas:
        print(f"{prefixo:<16} {leituras:>3} leituras | disponibilidade {disponibilidade}% | "
              f"{suspeitas} leitura(s) com rota suspeita | {eventos} evento(s) no dia")


if __name__ == "__main__":
    resumo_diario()
