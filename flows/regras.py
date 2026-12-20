"""Regras que transformam as rotas do Looking Glass em problemas de disponibilidade ou de segurança."""
from collections import Counter
from pathlib import Path

import yaml

CONFIG = Path(__file__).parent.parent / "config" / "prefixos.yaml"

# ASN da faixa reservada para documentação (RFC 5398), usado só na simulação de incidente.
AS_SIMULADO = "64500"
TIPOS_SIMULACAO = ("perda_visibilidade", "origem", "vizinho")


def carregar_config() -> dict:
    with open(CONFIG, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if 60 % cfg["intervalo_minutos"] != 0:
        raise ValueError("intervalo_minutos precisa dividir 60 (1, 5, 10, 15, 30...)")
    return cfg


def caminho_sem_prepend(as_path: str) -> list[str]:
    """'3356 37468 22381 22381' -> ['3356', '37468', '22381'] (o prepend repete o mesmo AS)."""
    caminho = []
    for asn in as_path.split():
        if not caminho or caminho[-1] != asn:
            caminho.append(asn)
    return caminho


def contar_origens(rotas: list[dict]) -> Counter:
    """Quantos peers veem cada par (origem, vizinho da origem)."""
    pares = Counter()
    for rota in rotas:
        caminho = caminho_sem_prepend(rota["as_path"])
        origem = caminho[-1]
        vizinho = caminho[-2] if len(caminho) > 1 else None
        pares[(origem, vizinho)] += 1
    return pares


def resumir(rotas: list[dict]) -> tuple[str, str]:
    """Origens e vizinhos vistos, com o número de peers: ('22381 (352)', '37468 (90), 28329 (125)')."""
    origens, vizinhos = Counter(), Counter()
    for (origem, vizinho), peers in contar_origens(rotas).items():
        origens[origem] += peers
        if vizinho:
            vizinhos[vizinho] += peers
    texto = lambda c: ", ".join(f"{asn} ({n})" for asn, n in c.most_common())
    return texto(origens), texto(vizinhos)


def avaliar(cfg: dict, cfg_prefixo: dict, rotas: list[dict]) -> list[tuple[str, str]]:
    """Devolve a lista de problemas encontrados: (tipo, motivo). Lista vazia = prefixo ok."""
    problemas = []

    # Disponibilidade: o prefixo precisa ser visto por um número mínimo de peers.
    if len(rotas) < cfg_prefixo["min_peers"]:
        problemas.append(("PERDA_VISIBILIDADE", f"visto por {len(rotas)} peers, mínimo {cfg_prefixo['min_peers']}"))

    # Segurança: outro AS como origem (sequestro do prefixo, inclusive por um mais específico) ou
    # a origem certa recebida de um vizinho fora da lista (origem forjada no AS-path).
    asn = str(cfg["asn"])
    vizinhos = {str(v) for v in cfg["vizinhos_permitidos"]}
    origens_erradas, vizinhos_errados = Counter(), Counter()
    for (origem, vizinho), peers in contar_origens(rotas).items():
        if origem != asn:
            origens_erradas[origem] += peers
        elif vizinho is not None and vizinho not in vizinhos:
            vizinhos_errados[vizinho] += peers
    suspeitas = [f"origem AS{o} no lugar do AS{asn} ({n} peers)" for o, n in sorted(origens_erradas.items())]
    suspeitas += [f"AS{v} antes da origem AS{asn} não é vizinho permitido ({n} peers)"
                  for v, n in sorted(vizinhos_errados.items())]
    if suspeitas:
        problemas.append(("ROTA_SUSPEITA", "; ".join(suspeitas)))

    return problemas


def simular(rotas: list[dict], tipo: str) -> list[dict]:
    """Altera as rotas lidas para demonstrar um incidente (Variable simular_incidente)."""
    if tipo == "perda_visibilidade":
        return rotas[:1]                       # só 1 peer continua vendo o prefixo
    alteradas = []
    for i, rota in enumerate(rotas):
        caminho = rota["as_path"].split()
        if i < 3 and tipo == "origem":         # 3 peers passam a ver outro AS anunciando o prefixo
            caminho[-1] = AS_SIMULADO
        elif i < 3 and tipo == "vizinho":      # 3 peers veem a origem certa atrás de um AS desconhecido
            caminho.insert(len(caminho) - 1, AS_SIMULADO)
        alteradas.append(dict(rota, as_path=" ".join(caminho)))
    return alteradas
