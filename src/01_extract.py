# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração da API REST → Landing
# MAGIC
# MAGIC Pagina a **API REST de Dados Abertos da Câmara dos Deputados** e grava as despesas da
# MAGIC **Cota para o Exercício da Atividade Parlamentar (CEAP)** do ano, **intactas**, no Volume de
# MAGIC landing, particionadas por mês em **JSON Lines** (um registro por linha).
# MAGIC
# MAGIC | Item | Valor |
# MAGIC |---|---|
# MAGIC | API | `https://dadosabertos.camara.leg.br/api/v2` (pública, sem chave) |
# MAGIC | Deputados | `GET /deputados?idLegislatura={leg}&itens=100`, seguindo o link `next` |
# MAGIC | Status de cada deputado | `GET /deputados/{id}` (nome, partido e UF do último status) |
# MAGIC | Despesas | `GET /deputados/{id}/despesas?ano={ano}&itens=100`, seguindo `next` até o fim |
# MAGIC | Limite | 100 itens por página (pedir mais devolve 100); total no cabeçalho `X-Total-Count` |
# MAGIC | Destino | `/Volumes/{catalogo}/bronze/landing/cota/ano={ano}/mes={MM}/cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json` |
# MAGIC | Idempotência | grava um novo arquivo **só quando o conteúdo do mês muda** (sha256); nunca sobrescreve |
# MAGIC | Conferência | Σ `X-Total-Count` = itens recebidos = registros gravados na landing |
# MAGIC
# MAGIC ### Parâmetros
# MAGIC - **`ano`** (padrão `2025`): ano das despesas.
# MAGIC - **`catalogo`** (padrão `camara_api`): catálogo do Unity Catalog.

# COMMAND ----------

dbutils.widgets.text("ano", "2025", "Ano de referência")
dbutils.widgets.text("catalogo", "camara_api", "Catálogo")
ano = int(dbutils.widgets.get("ano"))
CATALOGO = dbutils.widgets.get("catalogo")

API = "https://dadosabertos.camara.leg.br/api/v2"
# Legislaturas que cobrem o ano: cada uma dura 4 anos e começa em fevereiro (a 57ª em 2023).
# No ano de troca (2023, 2027, ...), janeiro ainda pertence à legislatura anterior.
_leg = 57 + (ano - 2023) // 4
LEGISLATURAS = [_leg - 1, _leg] if (ano - 2023) % 4 == 0 else [_leg]
DESTINO_ANO = f"/Volumes/{CATALOGO}/bronze/landing/cota/ano={ano}"
print(f"Ano: {ano} · legislatura(s): {LEGISLATURAS}\nCatálogo: {CATALOGO}\nDestino: {DESTINO_ANO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estrutura no Unity Catalog
# MAGIC Garante catálogo, schemas da arquitetura medalhão e volumes de landing e checkpoints.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing COMMENT 'Despesas cruas da API da Câmara (JSON Lines por mês)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Checkpoints e schemas do Auto Loader'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cliente da API
# MAGIC `requests` com User-Agent genérico, timeout e nova tentativa com espera crescente para 429, 5xx
# MAGIC e respostas interrompidas. `paginar` segue o link `next` e devolve também o `X-Total-Count`.

# COMMAND ----------

import json
import time
from concurrent.futures import ThreadPoolExecutor

import requests

sessao = requests.Session()
sessao.headers.update({"User-Agent": "lakehouse-cota-parlamentar/1.0 (projeto academico)",
                       "Accept": "application/json"})
estatisticas = {"requisicoes": 0, "novas_tentativas": 0}


def get_json(url: str, tentativas: int = 5, espera: int = 2):
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = sessao.get(url, timeout=60)
            estatisticas["requisicoes"] += 1
            if resposta.status_code == 429 or resposta.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resposta.status_code}", response=resposta)
            resposta.raise_for_status()
            return resposta.json(), resposta.headers
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError,
                requests.exceptions.ChunkedEncodingError, ValueError) as erro:
            status = getattr(getattr(erro, "response", None), "status_code", None)
            recuperavel = status is None or status == 429 or status >= 500
            if not recuperavel or tentativa == tentativas:
                raise
            estatisticas["novas_tentativas"] += 1
            time.sleep(espera * tentativa)


def paginar(url: str):
    """Segue o link `next` até o fim. Devolve (itens, páginas, X-Total-Count da 1ª página)."""
    itens, paginas, total = [], 0, None
    while url:
        corpo, cabecalhos = get_json(url)
        paginas += 1
        if total is None:
            total = int(cabecalhos.get("X-Total-Count", len(corpo["dados"])))
        itens += corpo["dados"]
        url = next((link["href"] for link in corpo["links"] if link["rel"] == "next"), None)
    return itens, paginas, total

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Deputados da legislatura (paginado)
# MAGIC Inclui quem saiu durante o mandato (suplentes, licenciados, cassados), porque todos podem ter
# MAGIC despesas no ano. O partido e a UF vêm do **último status** de cada deputado (`/deputados/{id}`).

# COMMAND ----------

inicio = time.time()
lista_deputados, paginas_deputados = [], 0
for leg in LEGISLATURAS:
    itens, paginas, total = paginar(f"{API}/deputados?idLegislatura={leg}&itens=100")
    assert len(itens) == total, f"/deputados legislatura {leg}: {len(itens)} itens, X-Total-Count {total}"
    lista_deputados += itens
    paginas_deputados += paginas
ids = sorted({d["id"] for d in lista_deputados})
print(f"/deputados: {len(lista_deputados)} registros em {paginas_deputados} páginas → {len(ids)} deputados distintos")


def status(id_deputado: int) -> dict:
    corpo, _ = get_json(f"{API}/deputados/{id_deputado}")
    ultimo = corpo["dados"].get("ultimoStatus") or {}
    return {"idDeputado": id_deputado, "nomeParlamentar": ultimo.get("nome"),
            "siglaPartido": ultimo.get("siglaPartido"), "siglaUf": ultimo.get("siglaUf")}


with ThreadPoolExecutor(max_workers=8) as executor:
    deputados = {d["idDeputado"]: d for d in executor.map(status, ids)}
print(f"Status de {len(deputados)} deputados em {time.time() - inicio:.0f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Despesas de cada deputado (paginado, 8 em paralelo)
# MAGIC Cada item da API vira um registro da landing, sem alteração, acrescido de `idDeputado`,
# MAGIC `nomeParlamentar`, `siglaPartido` e `siglaUf` do deputado.

# COMMAND ----------


def despesas(id_deputado: int):
    itens, paginas, total = paginar(f"{API}/deputados/{id_deputado}/despesas?ano={ano}&itens=100")
    return id_deputado, itens, paginas, total


inicio = time.time()
registros, paginas_despesas, soma_x_total, divergentes = [], 0, 0, []
with ThreadPoolExecutor(max_workers=8) as executor:
    for id_deputado, itens, paginas, total in executor.map(despesas, ids):
        paginas_despesas += paginas
        soma_x_total += total
        if len(itens) != total:
            divergentes.append((id_deputado, len(itens), total))
        registros += [{**deputados[id_deputado], **item} for item in itens]

com_despesa = len({r["idDeputado"] for r in registros})
print(f"Despesas: {len(registros):,} itens em {paginas_despesas:,} páginas · {com_despesa} deputados com despesa "
      f"· {time.time() - inicio:.0f}s")
print(f"Requisições: {estatisticas['requisicoes']:,} · novas tentativas: {estatisticas['novas_tentativas']}")
assert not divergentes, f"Itens recebidos ≠ X-Total-Count: {divergentes[:10]}"
assert len(registros) == soma_x_total
print(f"OK: Σ X-Total-Count = itens recebidos = {soma_x_total:,}")
total_fonte = len(registros)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gravação por mês: landing versionada por conteúdo
# MAGIC
# MAGIC Os registros de cada mês são **ordenados** (deputado, documento, parcela, valor, data) para que o
# MAGIC mesmo conteúdo gere sempre o mesmo arquivo, independentemente da ordem das threads. O conteúdo
# MAGIC do mês recebe um **sha256**:
# MAGIC - se algum arquivo da pasta do mês tiver o mesmo hash, **nada é gravado** ("sem mudança");
# MAGIC - caso contrário, grava-se um **novo** arquivo `cota_{ano}_{MM}_{yyyyMMddHHmmss}_{hash8}.json`,
# MAGIC   sem sobrescrever os anteriores.
# MAGIC
# MAGIC **Por quê:** o Auto Loader, com o padrão `cloudFiles.allowOverwrites = false`, ignora um arquivo
# MAGIC sobrescrito no mesmo caminho. Se a Câmara corrigir um mês (glosas chegam depois), a mudança
# MAGIC chega à Bronze num arquivo novo. A Silver deduplica pela chave, mantendo o maior `ingest_at`,
# MAGIC e o `MERGE` atualiza só o que mudou. Quando o conteúdo é igual, nada muda em nenhuma camada.

# COMMAND ----------

import hashlib
import os
from collections import defaultdict
from datetime import datetime, timezone


def sha256_arquivo(caminho: str) -> str:
    h = hashlib.sha256()
    with open(caminho, "rb") as f:
        for bloco in iter(lambda: f.read(1 << 20), b""):
            h.update(bloco)
    return h.hexdigest()


def ordem(r):
    return (r["idDeputado"], str(r["codDocumento"]), r["parcela"] or 0, r["valorDocumento"] or 0,
            r["dataDocumento"] or "", json.dumps(r, sort_keys=True, ensure_ascii=False))


por_mes = defaultdict(list)
for registro in registros:
    por_mes[int(registro["mes"])].append(registro)

carimbo = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
vigentes = {}       # mes -> (caminho do arquivo vigente, qtd de registros)
arquivos_novos = 0

for mes, linhas in sorted(por_mes.items()):
    pasta = f"{DESTINO_ANO}/mes={mes:02d}"
    os.makedirs(pasta, exist_ok=True)
    conteudo = "".join(json.dumps(linha, ensure_ascii=False) + "\n" for linha in sorted(linhas, key=ordem)).encode("utf-8")
    hash_atual = hashlib.sha256(conteudo).hexdigest()

    existente = next(
        (f"{pasta}/{nome}" for nome in sorted(os.listdir(pasta))
         if nome.endswith(".json") and sha256_arquivo(f"{pasta}/{nome}") == hash_atual),
        None,
    )
    if existente:
        vigentes[mes] = (existente, len(linhas))
        situacao = f"sem mudança     → {os.path.basename(existente)}"
    else:
        caminho = f"{pasta}/cota_{ano}_{mes:02d}_{carimbo}_{hash_atual[:8]}.json"
        with open(caminho, "wb") as arquivo:
            arquivo.write(conteudo)
        vigentes[mes] = (caminho, len(linhas))
        arquivos_novos += 1
        situacao = f"gravado novo    → {os.path.basename(caminho)}"
    print(f"mes={mes:02d}: {len(linhas):>7,} registros · {situacao}")

print(f"\nArquivos novos nesta execução: {arquivos_novos}")
dbutils.jobs.taskValues.set(key="arquivos_novos", value=arquivos_novos)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência: API = Landing (arquivo vigente de cada mês)
# MAGIC Lê de volta, com Spark, o arquivo cujo hash corresponde ao conteúdo atual da API em cada mês.

# COMMAND ----------

caminhos_vigentes = [caminho for caminho, _ in vigentes.values()]
total_landing = spark.read.json(caminhos_vigentes).count()
print(f"API (Σ X-Total-Count): {total_fonte:,}\nLanding:               {total_landing:,} "
      f"(arquivos vigentes de {len(caminhos_vigentes)} meses)")
assert total_fonte == total_landing, f"Divergência: api={total_fonte} landing={total_landing}"
print("OK: API = Landing")
dbutils.jobs.taskValues.set(key="total_fonte", value=total_fonte)
