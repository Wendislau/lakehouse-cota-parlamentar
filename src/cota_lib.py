"""Lógica pura do pipeline da cota parlamentar, sem Spark e sem rede.

Os notebooks importam daqui (``from cota_lib import ...``) e os testes em ``tests/`` cobrem cada
função. Assim a regra fica num lugar só e pode ser testada fora do Databricks.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable
from decimal import Decimal

# Tipos de despesa em que a API já publica o valorLiquido com o sinal certo. Nos demais
# (reembolsos), o sinal vem trocado: documento de R$ 190 aparece com líquido -190.
TIPOS_SINAL_DIRETO = (
    "PASSAGEM AÉREA - SIGEPA",
    "PASSAGEM AÉREA - RPA",
    "PASSAGEM AÉREA - MISSÃO OFICIAL",
    "COMPLEMENTAÇÃO DO AUXÍLIO-MORADIA",
)

# Campos da chave natural do lançamento na Silver (chave_despesa = sha2 desses campos).
CAMPOS_CHAVE = (
    "id_deputado",
    "id_documento",
    "num_documento",
    "parcela",
    "mes",
    "lote",
    "valor_documento",
    "valor_liquido_api",
    "data_emissao",
    "tipo_despesa",
    "cnpj_cpf_fornecedor",
)

LEGISLATURA_BASE, ANO_BASE = 57, 2023
DIAS_SEMANA = ("seg", "ter", "qua", "qui", "sex", "sáb", "dom")


def legislaturas(ano: int) -> list[int]:
    """Legislaturas que cobrem o ano. Cada uma dura 4 anos e começa em fevereiro (a 57ª em 2023);
    no ano de troca, janeiro ainda pertence à anterior."""
    leg = LEGISLATURA_BASE + (ano - ANO_BASE) // 4
    return [leg - 1, leg] if (ano - ANO_BASE) % 4 == 0 else [leg]


def proximo_link(links: Iterable[dict]) -> str | None:
    """URL do link ``rel == "next"`` da resposta paginada, ou None na última página."""
    return next((link["href"] for link in links if link.get("rel") == "next"), None)


def paginar(url: str, get_json: Callable[[str], tuple[dict, dict]]) -> tuple[list, int, int]:
    """Segue o link ``next`` até o fim.

    ``get_json(url)`` devolve (corpo, cabeçalhos). Retorna (itens, páginas, X-Total-Count da 1ª
    página; se o cabeçalho faltar, o tamanho da 1ª página)."""
    itens: list = []
    paginas, total = 0, None
    while url:
        corpo, cabecalhos = get_json(url)
        paginas += 1
        if total is None:
            total = int(cabecalhos.get("X-Total-Count", len(corpo["dados"])))
        itens += corpo["dados"]
        url = proximo_link(corpo.get("links", []))
    return itens, paginas, total or 0


def ordem_registro(registro: dict) -> tuple:
    """Chave de ordenação estável: o mesmo conteúdo gera sempre o mesmo arquivo, qualquer que seja
    a ordem em que as threads devolvem os deputados."""
    return (
        registro["idDeputado"],
        str(registro["codDocumento"]),
        registro["parcela"] or 0,
        registro["valorDocumento"] or 0,
        registro["dataDocumento"] or "",
        json.dumps(registro, sort_keys=True, ensure_ascii=False),
    )


def conteudo_mes(registros: Iterable[dict]) -> bytes:
    """JSON Lines (UTF-8) dos registros do mês, ordenados por ``ordem_registro``."""
    linhas = sorted(registros, key=ordem_registro)
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in linhas).encode("utf-8")


def sha256_hex(conteudo: bytes) -> str:
    return hashlib.sha256(conteudo).hexdigest()


def valor_liquido_normalizado(tipo_despesa: str | None, valor_liquido_api: Decimal | None) -> Decimal | None:
    """Corrige o sinal do valorLiquido da API: mantém nos tipos de sinal direto, inverte nos demais."""
    if valor_liquido_api is None:
        return None
    return valor_liquido_api if tipo_despesa in TIPOS_SINAL_DIRETO else -valor_liquido_api


def eh_redondo(valor: Decimal | None) -> bool:
    """Múltiplo exato de R$ 1.000, a partir de R$ 1.000."""
    return valor is not None and valor >= 1000 and valor % 1000 == 0


def faixa_concentracao(pct: float) -> str:
    """Faixa de 10 pontos da participação do maior fornecedor (0–10%, ..., 90–100%)."""
    inicio = min(int(pct * 10), 9) * 10
    return f"{inicio}–{inicio + 10}%"


def dia_semana(dayofweek_spark: int) -> tuple[int, str]:
    """Converte o ``dayofweek`` do Spark (1 = domingo ... 7 = sábado) para 1 = segunda ... 7 = domingo."""
    numero = (dayofweek_spark + 5) % 7 + 1
    return numero, DIAS_SEMANA[numero - 1]
