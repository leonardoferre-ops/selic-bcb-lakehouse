"""Conferência do arquivo de landing contra o corpo da API."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime


def conteudo_igual(esquerda: bytes, direita: bytes) -> bool:
    return esquerda == direita


def sha256_hex(conteudo: bytes) -> str:
    return hashlib.sha256(conteudo).hexdigest()


def resumir_serie(payload: bytes) -> dict:
    linhas = json.loads(payload.decode("utf-8"))
    if not isinstance(linhas, list) or not linhas:
        raise ValueError("A resposta da SGS 11 precisa ser uma lista JSON com pelo menos um dia")
    datas = []
    valores = []
    for linha in linhas:
        if not isinstance(linha, dict) or "data" not in linha or "valor" not in linha:
            raise ValueError("Cada item da SGS 11 precisa ter os campos data e valor")
        if set(linha) - {"data", "valor"}:
            raise ValueError("O JSON cru só pode ter os campos data e valor")
        datas.append(linha["data"])
        valores.append(linha["valor"])
    return {
        "linhas": len(linhas),
        "datas_distintas": len(set(datas)),
        "primeira": datas[0],
        "ultima": datas[-1],
        "datas": datas,
        "valores": valores,
    }


def datas_dentro_da_janela(datas: list[str], inicio: str, fim: str) -> bool:
    limite_inicio = datetime.strptime(inicio, "%d/%m/%Y")
    limite_fim = datetime.strptime(fim, "%d/%m/%Y")
    for texto in datas:
        dia = datetime.strptime(texto, "%d/%m/%Y")
        if dia < limite_inicio or dia > limite_fim:
            return False
    return True
