"""Transporte HTTP simulado que imita BCB, IBGE e Transparência.

Usado nos testes de unidade, via `replay_transport()`. Os números são sintéticos
(determinísticos via seed), mas o *formato* é idêntico ao das APIs reais:
datas dd/MM/aaaa, valores como texto, municípios aninhados, valores BRL '1.234,56'.
"""

from __future__ import annotations

import json
import math
import random
from datetime import date, datetime, timedelta
from urllib.parse import parse_qs, urlparse

import httpx

UFS = [
    ("SP", "São Paulo", 35, "SE", "Sudeste", 3),
    ("RJ", "Rio de Janeiro", 33, "SE", "Sudeste", 3),
    ("MG", "Minas Gerais", 31, "SE", "Sudeste", 3),
    ("BA", "Bahia", 29, "NE", "Nordeste", 2),
    ("PE", "Pernambuco", 26, "NE", "Nordeste", 2),
    ("RS", "Rio Grande do Sul", 43, "S", "Sul", 4),
    ("PR", "Paraná", 41, "S", "Sul", 4),
    ("AM", "Amazonas", 13, "N", "Norte", 1),
    ("GO", "Goiás", 52, "CO", "Centro-Oeste", 5),
    ("MT", "Mato Grosso", 51, "CO", "Centro-Oeste", 5),
]
_CAPITAIS = {
    "SP": "São Paulo",
    "RJ": "Rio de Janeiro",
    "MG": "Belo Horizonte",
    "BA": "Salvador",
    "PE": "Recife",
    "RS": "Porto Alegre",
    "PR": "Curitiba",
    "AM": "Manaus",
    "GO": "Goiânia",
    "MT": "Cuiabá",
}


def _municipios() -> list[dict]:
    out = []
    for sigla, nome, code, rs, rn, rid in UFS:
        for i in range(1, 6):
            mid = code * 100000 + i * 10 + 1
            uf = {
                "id": code,
                "sigla": sigla,
                "nome": nome,
                "regiao": {"id": rid, "sigla": rs, "nome": rn},
            }
            nome_m = _CAPITAIS[sigla] if i == 1 else f"Município {i} ({sigla})"
            m = {
                "id": mid,
                "nome": nome_m,
                "microrregiao": {
                    "id": code * 1000 + i,
                    "nome": "Micro",
                    "mesorregiao": {"id": code * 100 + i, "nome": "Meso", "UF": uf},
                },
            }
            if sigla == "MT" and i == 5:  # reproduz o caso real de microrregiao nula
                m["microrregiao"] = None
                m["regiao-imediata"] = {
                    "id": 1,
                    "nome": "Imediata",
                    "regiao-intermediaria": {"id": 1, "nome": "Inter", "UF": uf},
                }
            out.append(m)
    return out


def _series_value(series_id: int, d: date) -> str:
    t = (d - date(2010, 1, 1)).days
    rnd = random.Random(series_id * 100003 + t)
    match series_id:
        case 432:
            v = 10.5 + 3.5 * math.sin(t / 700) + 1.25 * math.sin(t / 220)
            return f"{round(v * 4) / 4:.2f}"
        case 11 | 12:
            annual = 10.5 + 3.5 * math.sin(t / 700)
            return f"{((1 + annual / 100) ** (1 / 252) - 1) * 100:.6f}"
        case 1:
            return f"{3.2 + t / 2500 + 0.15 * math.sin(t / 45) + rnd.gauss(0, 0.02):.4f}"
        case 433:
            return f"{0.38 + 0.25 * math.sin(t / 300) + rnd.gauss(0, 0.12):.2f}"
        case 13522:
            return f"{5.0 + 3.0 * math.sin(t / 400):.2f}"
        case 24363:
            return f"{135 + t / 400 + 3 * math.sin(t / 365) + rnd.gauss(0, 0.6):.2f}"
        case 24369:
            return f"{10.5 + 3 * math.sin(t / 900) + rnd.gauss(0, 0.2):.1f}"
    return f"{rnd.random():.4f}"


def _sgs(series_id: int, start: date, end: date) -> list[dict]:
    monthly = series_id in {433, 13522, 24363, 24369}
    out, d = [], start
    while d <= end:
        if monthly:
            if d.day == 1:
                out.append({"data": d.strftime("%d/%m/%Y"), "valor": _series_value(series_id, d)})
        elif d.weekday() < 5:
            out.append({"data": d.strftime("%d/%m/%Y"), "valor": _series_value(series_id, d)})
        d += timedelta(days=1)
    return out


def _agregado(agg: int, var: int) -> list[dict]:
    series = []
    for m in _municipios():
        rnd = random.Random(m["id"])
        base = 2_000_000 if m["id"] % 100000 == 11 else rnd.randint(8_000, 300_000)
        serie = {str(y): str(int(base * (1.007 ** (y - 2019)))) for y in range(2019, 2026)}
        if m["id"] % 7 == 0:
            serie["2022"] = "..."  # dado não disponível, como o SIDRA real
        series.append(
            {
                "localidade": {
                    "id": str(m["id"]),
                    "nivel": {"id": "N6", "nome": "Município"},
                    "nome": m["nome"],
                },
                "serie": serie,
            }
        )
    return [
        {
            "id": str(var),
            "variavel": "População residente estimada",
            "unidade": "Pessoas",
            "resultados": [{"classificacoes": [], "series": series}],
        }
    ]


def _despesas(params: dict[str, str]) -> list[dict]:
    page = int(params.get("pagina", "1"))
    if page > 2:
        return []
    ano, orgao = int(params.get("ano", "2024")), params.get("orgaoSuperior", "26000")
    rnd = random.Random(f"{ano}-{orgao}-{page}")
    nomes = {
        "26000": "Ministério da Educação",
        "36000": "Ministério da Saúde",
        "52000": "Ministério da Defesa",
    }

    def brl(x: float) -> str:
        return f"{x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

    rows = []
    for i in range(10):
        emp = rnd.uniform(1e6, 9e8)
        rows.append(
            {
                "ano": ano,
                "orgaoSuperior": nomes.get(orgao, orgao),
                "codigoOrgaoSuperior": orgao,
                "orgao": f"Unidade {page}-{i}",
                "codigoOrgao": f"{orgao[:2]}{page}{i:02d}",
                "empenhado": brl(emp),
                "liquidado": brl(emp * 0.82),
                "pago": brl(emp * 0.77),
            }
        )
    return rows


def handler(request: httpx.Request) -> httpx.Response:
    url = urlparse(str(request.url))
    q = {k: v[0] for k, v in parse_qs(url.query).items()}
    path = url.path
    if "bcdata.sgs." in path:
        sid = int(path.split("bcdata.sgs.")[1].split("/")[0])

        def p(s: str) -> date:
            return datetime.strptime(s, "%d/%m/%Y").date()

        data = _sgs(sid, p(q["dataInicial"]), p(q["dataFinal"]))
        return httpx.Response(200 if data else 404, json=data)
    if path.endswith("/localidades/municipios"):
        return httpx.Response(200, json=_municipios())
    if "/agregados/" in path:
        parts = path.split("/")
        return httpx.Response(
            200, json=_agregado(int(parts[parts.index("agregados") + 1]), int(parts[-1]))
        )
    if "/api-de-dados/" in path:
        if "chave-api-dados" not in request.headers:
            return httpx.Response(401, json={"erro": "chave ausente"})
        return httpx.Response(200, json=_despesas(q))
    return httpx.Response(404, content=json.dumps({"erro": path}))


def replay_transport() -> httpx.MockTransport:
    return httpx.MockTransport(handler)
