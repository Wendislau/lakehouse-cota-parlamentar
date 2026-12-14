# Painel AI/BI

"Raio-X da Cota Parlamentar · Painel", 3 páginas sobre as tabelas Gold, publicado pelo bundle
([`resources/cota_parlamentar.dashboard.yml`](../resources/cota_parlamentar.dashboard.yml), definição em
[`dashboards/cota_parlamentar.lvdash.json`](../dashboards/cota_parlamentar.lvdash.json)). Só mostra dados
depois do primeiro run do Job.

**Convenções:** azul = valor, laranja = destaque, cinza = "Outros". Os números do país ficam no
subtítulo, depois de "Brasil:".

## 1 · Visão geral

*Quanto se gasta, em quê, quando e por quem?* Base: `gold.gasto_detalhado`. Filtros UF, Partido,
Deputado, Tipo de despesa e Mês valem para a página toda.

- 5 indicadores: total reembolsado, lançamentos, deputados, gasto médio por deputado, fornecedores.
- Gasto por tipo de despesa (8 maiores + "Outros"), por mês, por partido (10 maiores) e gasto médio
  por deputado por UF (Norte em laranja).

![Página 1: indicadores, gasto por tipo e por mês](evidencias/dashboard_visao_geral.png)

![Página 1: gasto por partido e gasto médio por deputado por UF](evidencias/dashboard_partidos_uf.png)

## 2 · Fornecedores e deputados

*Quem recebe e quem gasta em cada tipo de despesa?* Base: `gold.gasto_detalhado`,
`gold.fornecedores_por_tipo` e `gold.ranking_deputados`. Filtros: Tipo (um por vez; começa em
Divulgação), UF, Partido e Deputado.

- Fornecedores pagos pelos deputados da seleção (fornecedor × deputado, CNPJ/CPF, valor).
- Ranking de deputados no tipo: posição nacional no tipo e posição no gasto total do ano.

![Página 2: fornecedores e ranking](evidencias/dashboard_fornecedores_deputados.png)

## 3 · Pontos de atenção

*Onde o gasto foge do padrão?* Padrões, não irregularidades ([achados](insights.md#pontos-de-atenção)).
Base: `gold.divulgacao_mensal`, `gold.divulgacao_valores`, `gold.concentracao_fornecedor` e
`gold.combustivel_dia_semana`. Filtros UF, Partido e Deputado movem indicadores e gráficos; as frases
"Brasil:" e os 3 blocos de números descrevem o país todo.

- Indicadores: % da divulgação em valores redondos, % do gasto no maior fornecedor, % de notas de
  combustível no fim de semana, divulgação de dezembro vs. média jan–nov.
- Gráficos: notas redondas por faixa de valor, deputados por % no maior fornecedor, combustível por
  dia da semana, divulgação por mês; tabela de dependência do maior fornecedor.

![Página 3: pontos de atenção, sem filtros](evidencias/dashboard_pontos_atencao.png)

![Página 3: filtrada por uma deputada](evidencias/dashboard_pontos_atencao_deputado.png)
