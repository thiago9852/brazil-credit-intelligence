# Ciência de Dados

O estudo avaliou a previsão retrospectiva do saldo mensal agregado da carteira de crédito brasileira, série **SGS 20539**, em R$ milhões nominais. O recorte tem 236 competências. As 224 primeiras foram usadas no desenvolvimento, e as 12 entre novembro de 2025 e outubro de 2026 ficaram reservadas para a avaliação final.

| Etapa | Evidência |
| --- | --- |
| Evolução do estoque | [Série histórica](assets/data-science/credit-stock-history.png) |
| Tendência e sazonalidade | [Análise das componentes](assets/data-science/credit-trend-seasonality.png) |
| Validação em desenvolvimento | [Comparação dos modelos](assets/data-science/development-model-comparison.png) |
| Avaliação retrospectiva final | [Desempenho por horizonte](assets/data-science/retrospective-horizon-performance.png) e [observado versus previsto](assets/data-science/retrospective-observed-vs-predicted.png) |

A validação de desenvolvimento usou janela expansiva. A seleção congelou o Holt-Winters multiplicativo antes da avaliação final. O MAE primário dá peso igual aos horizontes. O MAE agrupado dá peso igual às previsões. A avaliação contém 99 registros no total entre os três modelos. Os resultados refletem séries revisadas, com disponibilidade point-in-time ainda sem comprovação.

[Notebooks](../notebooks/README.md) · [Protocolo de validação](../analytics/forecasting_protocol.v1.json) · [Fonte SGS 20539](https://dadosabertos.bcb.gov.br/dataset/20539-saldo-da-carteira-de-credito---total)
