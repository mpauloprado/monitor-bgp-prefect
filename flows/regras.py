"""Regras que transformam as rotas do Looking Glass em problemas de disponibilidade ou de segurança."""
from collections import Counter
from pathlib import Path

import yaml

CONFIG = Path(__file__).parent.parent / "config" / "prefixos.yaml"

# ASN da faixa reservada para documentação (RFC 5398), usado só na simulação de incidente.
AS_SIMULADO = "64500"


def carregar_config() -> dict:
    with open(CONFIG, encoding="utf-8") as f:
        return yaml.safe_load(f)


def caminho_sem_prepend(as_path: str) -> list[str]:
    """'917 52468 53013 53013' -> ['917', '52468', '53013'] (o prepend repete o mesmo AS)."""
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


def avaliar(cfg_prefixo: dict, cfg_origens: dict, rotas: list[dict]) -> list[tuple[str, str]]:
    """Devolve a lista de problemas encontrados: (tipo, motivo). Lista vazia = prefixo ok."""
    problemas = []

    # Disponibilidade: o prefixo precisa ser visto por um número mínimo de peers.
    if len(rotas) < cfg_prefixo["min_peers"]:
        problemas.append(("PERDA_VISIBILIDADE", f"visto por {len(rotas)} peers, mínimo {cfg_prefixo['min_peers']}"))

    # Segurança: origem fora da lista (sequestro do prefixo, inclusive por um mais específico) ou
    # origem certa recebida de um vizinho fora da lista (origem forjada no AS-path).
    suspeitas = []
    for (origem, vizinho), peers in sorted(contar_origens(rotas).items(), key=str):
        if not origem.isdigit() or int(origem) not in cfg_prefixo["origens_permitidas"]:
            suspeitas.append(f"origem AS{origem} não permitida ({peers} peers)")
        elif vizinho is not None and int(vizinho) not in cfg_origens.get(int(origem), {}).get("vizinhos_permitidos", []):
            suspeitas.append(f"AS{vizinho} antes da origem AS{origem} não é vizinho permitido ({peers} peers)")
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
