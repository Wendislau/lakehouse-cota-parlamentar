"""Testes da lógica pura do pipeline (sem rede e sem Spark)."""

import json
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cota_lib import (  # noqa: E402
    CAMPOS_CHAVE,
    TIPOS_SINAL_DIRETO,
    conteudo_mes,
    dia_semana,
    eh_redondo,
    faixa_concentracao,
    ids_para_status,
    legislaturas,
    meses_consulta,
    ordem_registro,
    paginar,
    proximo_link,
    sha256_hex,
    url_despesas,
    valor_liquido_normalizado,
)

RAIZ = Path(__file__).resolve().parents[1]


# --- legislaturas ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ano", "esperado"),
    [(2023, [56, 57]), (2024, [57]), (2025, [57]), (2026, [57]), (2027, [57, 58]), (2028, [58])],
)
def test_legislaturas(ano, esperado):
    assert legislaturas(ano) == esperado


# --- paginação ---------------------------------------------------------------------------------


def api_falsa(paginas: list[list[int]], total: int | None = None):
    """Simula a API: cada página devolve seus itens e o link next para a seguinte."""
    chamadas = []

    def get_json(url):
        chamadas.append(url)
        n = int(url.rsplit("=", 1)[1])
        links = [{"rel": "self", "href": url}]
        if n + 1 < len(paginas):
            links.append({"rel": "next", "href": f"https://api/x?pagina={n + 1}"})
        cabecalhos = {} if total is None else {"X-Total-Count": str(total)}
        return {"dados": paginas[n], "links": links}, cabecalhos

    return get_json, chamadas


def test_paginar_segue_next_ate_o_fim():
    get_json, chamadas = api_falsa([[1, 2], [3, 4], [5]], total=5)
    itens, paginas, total = paginar("https://api/x?pagina=0", get_json)
    assert itens == [1, 2, 3, 4, 5]
    assert paginas == 3
    assert total == 5
    assert len(chamadas) == 3


def test_paginar_pagina_unica_sem_cabecalho_usa_tamanho():
    get_json, _ = api_falsa([[1, 2, 3]])
    assert paginar("https://api/x?pagina=0", get_json) == ([1, 2, 3], 1, 3)


def test_paginar_vazio():
    get_json, _ = api_falsa([[]], total=0)
    assert paginar("https://api/x?pagina=0", get_json) == ([], 1, 0)


def test_paginar_expoe_divergencia_com_x_total_count():
    # A API diz 6, mas entrega 5: o notebook usa essa diferença para falhar o Job.
    get_json, _ = api_falsa([[1, 2], [3, 4], [5]], total=6)
    itens, _, total = paginar("https://api/x?pagina=0", get_json)
    assert len(itens) != total
    with pytest.raises(AssertionError):
        assert len(itens) == total


# --- modo incremental: meses consultados --------------------------------------------------------


@pytest.mark.parametrize(
    ("ano", "hoje", "esperado"),
    [
        (2026, date(2026, 12, 14), [11, 12]),  # ano corrente: mês corrente e anterior
        (2026, date(2026, 6, 1), [5, 6]),
        (2026, date(2026, 1, 15), [1]),  # janeiro: não sai do ano (dezembro é do ano anterior)
        (2025, date(2026, 12, 14), [11, 12]),  # ano fechado: os 2 últimos meses do ano
        (2025, date(2026, 1, 15), [11, 12]),
    ],
)
def test_meses_incremental(ano, hoje, esperado):
    assert meses_consulta("incremental", ano, hoje) == esperado


def test_meses_completo_sao_os_12():
    assert meses_consulta("completo", 2025, date(2026, 12, 14)) == list(range(1, 13))
    assert meses_consulta("completo", 2026, date(2026, 3, 1)) == list(range(1, 13))


def test_meses_incremental_com_janela_maior():
    assert meses_consulta("incremental", 2026, date(2026, 4, 30), recentes=3) == [2, 3, 4]
    assert meses_consulta("incremental", 2026, date(2026, 2, 1), recentes=3) == [1, 2]


@pytest.mark.parametrize(
    ("modo", "ano", "recentes"),
    [
        ("parcial", 2025, 2),
        ("INCREMENTAL", 2025, 2),
        ("incremental", 2027, 2),
        ("completo", 2027, 2),
        ("incremental", 2025, 0),
    ],
)
def test_meses_parametros_invalidos(modo, ano, recentes):
    with pytest.raises(ValueError):
        meses_consulta(modo, ano, date(2026, 12, 14), recentes=recentes)


def test_url_despesas():
    api = "https://api"
    assert url_despesas(api, 7, 2025, range(1, 13)) == "https://api/deputados/7/despesas?ano=2025&itens=100"
    assert url_despesas(api, 7, 2025, [12, 11]) == "https://api/deputados/7/despesas?ano=2025&mes=11&mes=12&itens=100"
    assert url_despesas(api, 7, 2026, [1]) == "https://api/deputados/7/despesas?ano=2026&mes=1&itens=100"


def test_ids_para_status():
    cache = {1: {"siglaPartido": "A"}, 2: {"siglaPartido": "B"}}
    assert ids_para_status("completo", [3, 1, 2, 1], cache) == [1, 2, 3]
    assert ids_para_status("incremental", [3, 1, 2], cache) == [3]
    assert ids_para_status("incremental", [1, 2], cache) == []
    assert ids_para_status("incremental", [1, 2], {}) == [1, 2]


def test_proximo_link():
    assert proximo_link([{"rel": "self", "href": "a"}, {"rel": "next", "href": "b"}]) == "b"
    assert proximo_link([{"rel": "self", "href": "a"}, {"rel": "last", "href": "c"}]) is None
    assert proximo_link([]) is None


# --- landing versionada por conteúdo -----------------------------------------------------------


def registro(id_dep, doc, parcela=0, valor=100.0, data="2025-01-10"):
    return {
        "idDeputado": id_dep,
        "codDocumento": doc,
        "parcela": parcela,
        "valorDocumento": valor,
        "dataDocumento": data,
        "mes": 1,
    }


def test_conteudo_mes_independe_da_ordem_das_threads():
    a = [registro(2, 10), registro(1, 30), registro(1, 20, parcela=1)]
    b = list(reversed(a))
    assert conteudo_mes(a) == conteudo_mes(b)
    assert sha256_hex(conteudo_mes(a)) == sha256_hex(conteudo_mes(b))


def test_conteudo_mes_muda_quando_um_valor_muda():
    a = [registro(1, 10), registro(2, 20)]
    b = [registro(1, 10), registro(2, 20, valor=101.0)]
    assert sha256_hex(conteudo_mes(a)) != sha256_hex(conteudo_mes(b))


def test_conteudo_mes_e_json_lines_utf8():
    linhas = conteudo_mes([registro(1, 10) | {"nomeFornecedor": "Ação Ltda"}]).decode("utf-8").splitlines()
    assert len(linhas) == 1
    assert json.loads(linhas[0])["nomeFornecedor"] == "Ação Ltda"


def test_ordem_registro_aceita_nulos():
    r = {"idDeputado": 1, "codDocumento": None, "parcela": None, "valorDocumento": None, "dataDocumento": None}
    assert ordem_registro(r)[:5] == (1, "None", 0, 0, "")


# --- sinal do valor líquido --------------------------------------------------------------------


@pytest.mark.parametrize("tipo", TIPOS_SINAL_DIRETO)
def test_sinal_direto_mantem_o_valor(tipo):
    assert valor_liquido_normalizado(tipo, Decimal("560.47")) == Decimal("560.47")
    assert valor_liquido_normalizado(tipo, Decimal("-560.47")) == Decimal("-560.47")


@pytest.mark.parametrize("tipo", ["COMBUSTÍVEIS E LUBRIFICANTES.", "DIVULGAÇÃO DA ATIVIDADE PARLAMENTAR.", "TELEFONIA"])
def test_reembolso_inverte_o_sinal(tipo):
    # Documento de R$ 190 sem glosa vem da API com líquido -190.
    assert valor_liquido_normalizado(tipo, Decimal("-190.00")) == Decimal("190.00")
    assert valor_liquido_normalizado(tipo, Decimal("25.50")) == Decimal("-25.50")


def test_sinal_com_valor_nulo():
    assert valor_liquido_normalizado("TELEFONIA", None) is None


# --- chave da Silver ---------------------------------------------------------------------------


def test_chave_tem_11_campos_unicos_com_o_valor_da_api():
    assert len(CAMPOS_CHAVE) == 11
    assert len(set(CAMPOS_CHAVE)) == 11
    # O valor da API (e não o normalizado) entra na chave: emissão e estorno do mesmo bilhete
    # só se distinguem por ele.
    assert "valor_liquido_api" in CAMPOS_CHAVE
    assert "valor_liquido" not in CAMPOS_CHAVE


def test_silver_declara_as_colunas_da_chave():
    silver = (RAIZ / "src" / "03_silver.py").read_text(encoding="utf-8")
    for campo in CAMPOS_CHAVE:
        assert f'.alias("{campo}")' in silver, campo


def test_gold_usa_a_mesma_regra_de_valor_redondo():
    gold = (RAIZ / "src" / "04_gold.sql").read_text(encoding="utf-8")
    assert "valor_liquido >= 1000 AND valor_liquido % 1000 = 0" in gold


# --- regras dos pontos de atenção --------------------------------------------------------------


@pytest.mark.parametrize(
    ("valor", "esperado"),
    [
        (Decimal("1000"), True),
        (Decimal("15000.00"), True),
        (Decimal("999"), False),
        (Decimal("1500"), False),
        (Decimal("-2000"), False),
        (Decimal("0"), False),
        (None, False),
    ],
)
def test_eh_redondo(valor, esperado):
    assert eh_redondo(valor) is esperado


@pytest.mark.parametrize(
    ("pct", "faixa"),
    [(0.0, "0–10%"), (0.099, "0–10%"), (0.30, "30–40%"), (0.462, "40–50%"), (0.91, "90–100%"), (1.0, "90–100%")],
)
def test_faixa_concentracao(pct, faixa):
    assert faixa_concentracao(pct) == faixa


@pytest.mark.parametrize(
    ("spark", "esperado"),
    [(1, (7, "dom")), (2, (1, "seg")), (6, (5, "sex")), (7, (6, "sáb"))],
)
def test_dia_semana(spark, esperado):
    assert dia_semana(spark) == esperado


# --- artefatos do bundle -----------------------------------------------------------------------


def test_painel_e_json_valido_com_datasets_e_paginas():
    painel = json.loads((RAIZ / "dashboards" / "cota_parlamentar.lvdash.json").read_text(encoding="utf-8"))
    assert len(painel["pages"]) == 3
    nomes = {d["name"] for d in painel["datasets"]}
    usados = {
        q["query"]["datasetName"] for p in painel["pages"] for w in p["layout"] for q in w["widget"].get("queries", [])
    }
    assert usados <= nomes
