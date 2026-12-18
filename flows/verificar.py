"""Verificação a cada 15 minutos: como a internet está vendo cada prefixo da rede.

Para cada prefixo do config/prefixos.yaml, consulta o Looking Glass do RIPEstat, avalia visibilidade, origem e
vizinho da origem, grava a leitura e abre ou resolve eventos. Se a API falhar mesmo depois das novas tentativas,
o prefixo fica sem leitura (falha da API não é alerta de rede) e a run termina em Failed.
"""
from datetime import datetime, timezone

from prefect import flow, task
from prefect.runtime import flow_run, task_run
from prefect.variables import Variable

from flows import banco, regras, ripestat


@task(retries=3, retry_delay_seconds=20, task_run_name="looking-glass-{prefixo}")
def consultar(prefixo: str) -> list[dict]:
    # Variable simular_falha_api = true: as duas primeiras tentativas falham, para ver o retry funcionando.
    if Variable.get("simular_falha_api", default=False) and task_run.run_count <= 2:
        raise RuntimeError(f"Falha simulada na API do RIPEstat (tentativa {task_run.run_count})")
    return ripestat.consultar_looking_glass(prefixo)


@task(task_run_name="avaliar-{cfg_prefixo[prefixo]}")
def avaliar(cfg_prefixo: dict, cfg_origens: dict, rotas: list[dict], simulacao: dict) -> dict:
    simulado = simulacao.get("prefixo") == cfg_prefixo["prefixo"]
    if simulado:
        rotas = regras.simular(rotas, simulacao.get("tipo"))
        print(f"SIMULAÇÃO '{simulacao.get('tipo')}' ativa em {cfg_prefixo['prefixo']}")
    problemas = regras.avaliar(cfg_prefixo, cfg_origens, rotas)
    tipos = [tipo for tipo, _ in problemas]
    return {
        "prefixo": cfg_prefixo["prefixo"],
        "peers": len(rotas),
        "origens": ", ".join(sorted({origem for origem, _ in regras.contar_origens(rotas)})),
        "visivel": "PERDA_VISIBILIDADE" not in tipos,
        "rota_suspeita": "ROTA_SUSPEITA" in tipos,
        "motivo": "; ".join(motivo for _, motivo in problemas) or None,
        "problemas": problemas,
        "simulado": simulado,
    }


@task
def gravar(janela: datetime, run_id: str, leituras: list[dict]) -> list[str]:
    # Uma transação só: ou grava a janela inteira, ou nada.
    mudancas = []
    with banco.conectar() as conexao:
        for leitura in leituras:
            banco.gravar_leitura(conexao, janela, run_id, leitura)
            mudancas += banco.atualizar_eventos(conexao, janela, leitura)
    return mudancas


def inicio_da_janela() -> datetime:
    # A janela vem do horário agendado da run (não do relógio), então uma nova tentativa da mesma run cai na
    # mesma janela. Ex.: run agendada para 10:15 -> janela 10:15; quick run às 10:22 -> janela 10:15.
    agendada = datetime.fromtimestamp(flow_run.scheduled_start_time.timestamp(), tz=timezone.utc)
    return agendada.replace(minute=agendada.minute // 15 * 15, second=0, microsecond=0)


@flow(name="verificar-prefixos", log_prints=True)
def verificar_prefixos():
    cfg = regras.carregar_config()
    janela = inicio_da_janela()
    simulacao = Variable.get("simular_incidente", default={}) or {}
    prefixos = cfg["prefixos"]
    print(f"Janela {janela:%d/%m/%Y %H:%M} UTC: {len(prefixos)} prefixos")

    # .map() cria uma task run por prefixo, executadas ao mesmo tempo (7 consultas; o RIPEstat aceita até 8).
    futuros = consultar.map([p["prefixo"] for p in prefixos])

    leituras, falhas = [], []
    for cfg_prefixo, futuro in zip(prefixos, futuros):
        try:
            rotas = futuro.result()
        except Exception as erro:
            falhas.append(cfg_prefixo["prefixo"])
            print(f"FALHA na consulta de {cfg_prefixo['prefixo']}: {erro}")
            continue
        leituras.append(avaliar(cfg_prefixo, cfg["origens"], rotas, simulacao))

    mudancas = gravar(janela, str(flow_run.id), leituras)

    for l in leituras:
        print(f"{l['prefixo']:<16} {l['peers']:>4} peers | origens {l['origens'] or '-'} | {l['motivo'] or 'ok'}")
    for m in mudancas:
        print(m)
    print(f"{len(leituras)} prefixos lidos, {sum(1 for l in leituras if l['problemas'])} com problema, "
          f"{len(mudancas)} mudança(s) de evento, {len(falhas)} sem leitura")

    if falhas:
        raise RuntimeError(f"Sem leitura de {len(falhas)} prefixo(s) por falha da API: {', '.join(falhas)}")


if __name__ == "__main__":
    verificar_prefixos()
