"""Consulta ao Looking Glass do RIPEstat.

O Looking Glass mostra como os coletores BGP do RIPE RIS (roteadores espalhados pelo mundo, com sessões
com centenas de operadoras) estão vendo um prefixo agora. A API é pública e não precisa de chave.
"""
import requests

URL = "https://stat.ripe.net/data/looking-glass/data.json"

# Identificador da aplicação, que o RIPEstat pede para quem usa a API com frequência.
SOURCEAPP = "monitor-bgp-prefect"


def consultar_looking_glass(prefixo: str) -> list[dict]:
    """Devolve uma rota por peer do RIS que vê o prefixo: coletor, IP do peer e AS-path."""
    resp = requests.get(URL, params={"resource": prefixo, "sourceapp": SOURCEAPP}, timeout=30)
    resp.raise_for_status()
    dados = resp.json()
    if dados.get("status") != "ok":
        raise RuntimeError(f"RIPEstat respondeu status '{dados.get('status')}': {dados.get('messages')}")

    rotas = []
    for coletor in dados["data"]["rrcs"]:
        for peer in coletor["peers"]:
            # A consulta é pelo prefixo exato, mas a resposta pode trazer outros; fica só o pedido.
            if peer["prefix"] == prefixo:
                rotas.append({"coletor": coletor["rrc"], "peer": peer["peer"], "as_path": peer["as_path"]})
    return rotas
