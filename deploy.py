"""Registra os dois deployments e cria as Variables de simulação.

Roda sozinho no container "deploy" a cada "docker compose up" (registrar de novo só atualiza).
"""
from pathlib import Path

from prefect import flow
from prefect.schedules import Cron
from prefect.variables import Variable

if __name__ == "__main__":
    codigo = str(Path(__file__).parent)          # /opt/monitor-bgp, dentro da imagem

    flow.from_source(source=codigo, entrypoint="flows/verificar.py:verificar_prefixos").deploy(
        name="a-cada-15-min",
        work_pool_name="monitor-bgp",
        schedules=[Cron("*/15 * * * *", timezone="America/Sao_Paulo")],
        tags=["bgp"],
    )
    flow.from_source(source=codigo, entrypoint="flows/resumo.py:resumo_diario").deploy(
        name="diario",
        work_pool_name="monitor-bgp",
        schedules=[Cron("0 7 * * *", timezone="America/Sao_Paulo")],
        tags=["bgp"],
    )

    # Variables usadas para demonstrar incidentes e o retry. Só cria se não existirem, para não desfazer
    # uma simulação em andamento quando o compose sobe de novo.
    for nome, valor in (("simular_incidente", {"prefixo": "", "tipo": ""}), ("simular_falha_api", False)):
        if Variable.get(nome) is None:
            Variable.set(nome, valor)

    print("Deployments verificar-prefixos/a-cada-15-min e resumo-diario/diario registrados no pool monitor-bgp.")
    print("Interface do Prefect: http://localhost:4200")
