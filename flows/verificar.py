"""Verificação periódica (padrão: a cada 15 minutos): como a internet está vendo cada prefixo da rede.

Para cada prefixo do config/prefixos.yaml, consulta o Looking Glass do RIPEstat, avalia visibilidade, origem e
vizinho da origem, grava a leitura, abre ou resolve eventos e publica a situação de todos os prefixos num
Artifact do Prefect. Se a API falhar mesmo depois das novas tentativas, o prefixo fica como SEM_LEITURA (falha
da API não é alerta de rede) e a run termina em Failed.
"""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.runtime import flow_run, task_run
from prefect.variables import Variable

from flows import banco, regras, ripestat

BRASILIA = ZoneInfo("America/Sao_Paulo")


@task(retries=3, retry_delay_seconds=20, task_run_name="looking-glass-{prefixo}")
def consultar(prefixo: str) -> dict:
    # Variable simular_falha_api = true: as duas primeiras tentativas falham, para ver o retry funcionando.
    if Variable.get("simular_falha_api", default=False) and task_run.run_count <= 2:
        raise RuntimeError(f"Falha simulada na API do RIPEstat (tentativa {task_run.run_count})")
    return {"rotas": ripestat.consultar_looking_glass(prefixo), "tentativas": task_run.run_count}


@task(task_run_name="avaliar-{cfg_prefixo[prefixo]}")
def avaliar(cfg: dict, cfg_prefixo: dict, consulta: dict, simulacao: dict) -> dict:
    rotas = consulta["rotas"]
    simulado = simulacao.get("prefixo") == cfg_prefixo["prefixo"]
    if simulado:
        rotas = regras.simular(rotas, simulacao["tipo"])
        print(f"SIMULAÇÃO '{simulacao['tipo']}' ativa em {cfg_prefixo['prefixo']}")
    problemas = regras.avaliar(cfg, cfg_prefixo, rotas)
    origens, vizinhos = regras.resumir(rotas)
    return {
        "prefixo": cfg_prefixo["prefixo"],
        "situacao": " + ".join(tipo for tipo, _ in problemas) or "OK",
        "peers": len(rotas),
        "origens": origens,
        "vizinhos": vizinhos,
        "motivo": "; ".join(motivo for _, motivo in problemas) or None,
        "tentativas": consulta["tentativas"],
        "problemas": problemas,
        "simulado": simulado,
    }


def sem_leitura(prefixo: str, erro: Exception) -> dict:
    # A API falhou em todas as tentativas: fica registrado, mas não conta como problema na rede.
    tentativas = consultar.retries + 1
    return {"prefixo": prefixo, "situacao": "SEM_LEITURA", "peers": None, "origens": None, "vizinhos": None,
            "motivo": f"falha da API depois de {tentativas} tentativas ({type(erro).__name__})",
            "tentativas": tentativas, "problemas": [], "simulado": False}


@task
def gravar(janela: datetime, run_id: str, leituras: list[dict]) -> tuple[list[str], int]:
    # Uma transação só: ou grava a janela inteira, ou nada.
    mudancas = []
    with banco.conectar() as conexao:
        for leitura in leituras:
            banco.gravar_leitura(conexao, janela, run_id, leitura)
            if leitura["situacao"] != "SEM_LEITURA":
                mudancas += banco.atualizar_eventos(conexao, janela, leitura)
        abertos = banco.contar_eventos_abertos(conexao)
    return mudancas, abertos


def inicio_da_janela(intervalo: int) -> datetime:
    # A janela vem do horário agendado da run (não do relógio), então uma nova tentativa da mesma run cai na
    # mesma janela. Ex. com 15 min: run agendada para 10:15 -> janela 10:15; quick run às 10:22 -> janela 10:15.
    agendada = datetime.fromtimestamp(flow_run.scheduled_start_time.timestamp(), tz=timezone.utc)
    return agendada.replace(minute=agendada.minute // intervalo * intervalo, second=0, microsecond=0)


def ler_simulacao(cfg: dict) -> dict:
    simulacao = Variable.get("simular_incidente", default={}) or {}
    if not simulacao.get("prefixo"):
        return {}
    if simulacao.get("tipo") not in regras.TIPOS_SIMULACAO:
        print(f"AVISO: tipo de simulação '{simulacao.get('tipo')}' não existe. "
              f"Use {', '.join(regras.TIPOS_SIMULACAO)}. Simulação ignorada.")
        return {}
    if simulacao["prefixo"] not in [p["prefixo"] for p in cfg["prefixos"]]:
        print(f"AVISO: o prefixo '{simulacao['prefixo']}' não está em config/prefixos.yaml. Simulação ignorada.")
        return {}
    return simulacao


@flow(name="verificar-prefixos", log_prints=True)
def verificar_prefixos():
    cfg = regras.carregar_config()
    janela = inicio_da_janela(cfg["intervalo_minutos"])
    simulacao = ler_simulacao(cfg)
    prefixos = cfg["prefixos"]
    print(f"Janela {janela.astimezone(BRASILIA):%d/%m/%Y %H:%M} (Brasília): {len(prefixos)} prefixos")

    # .map() cria uma task run por prefixo, executadas ao mesmo tempo (5 consultas; o RIPEstat aceita até 8).
    futuros = consultar.map([p["prefixo"] for p in prefixos])

    leituras = []
    for cfg_prefixo, futuro in zip(prefixos, futuros):
        try:
            consulta = futuro.result()
        except Exception as erro:
            print(f"FALHA na consulta de {cfg_prefixo['prefixo']}: {erro}")
            leituras.append(sem_leitura(cfg_prefixo["prefixo"], erro))
            continue
        leituras.append(avaliar(cfg, cfg_prefixo, consulta, simulacao))

    mudancas, abertos = gravar(janela, str(flow_run.id), leituras)
    falhas = [l["prefixo"] for l in leituras if l["situacao"] == "SEM_LEITURA"]

    for l in leituras:
        peers = "-" if l["peers"] is None else l["peers"]
        print(f"{l['prefixo']:<16} {l['situacao']:<18} {peers:>4} peers | origem {l['origens'] or '-'} | "
              f"{l['motivo'] or 'ok'}")
    for m in mudancas:
        print(m)
    print(f"{len(leituras) - len(falhas)} prefixos lidos, {sum(1 for l in leituras if l['problemas'])} com problema, "
          f"{len(mudancas)} mudança(s) de evento, {abertos} evento(s) aberto(s), {len(falhas)} sem leitura")

    # Situação de todos os prefixos na aba Artifacts da interface: a "tela do NOC" de cada janela.
    create_table_artifact(
        key="situacao-prefixos",
        table=[{"prefixo": l["prefixo"], "situação": l["situacao"], "motivo": l["motivo"] or "", "peers": l["peers"],
                "origem": l["origens"], "tentativas": l["tentativas"], "simulado": "sim" if l["simulado"] else "",
                "vizinhos da origem": l["vizinhos"]} for l in leituras],
        description=(f"Janela {janela.astimezone(BRASILIA):%d/%m/%Y %H:%M} (Brasília). Eventos abertos agora: {abertos}. "
                     + ("Mudanças nesta run: " + " | ".join(mudancas) if mudancas else "Nenhuma mudança de evento.")),
    )

    if falhas:
        raise RuntimeError(f"Sem leitura de {len(falhas)} prefixo(s) por falha da API: {', '.join(falhas)}")


if __name__ == "__main__":
    verificar_prefixos()
