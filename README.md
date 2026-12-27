# Brazil Credit Intelligence

[![Python 3.14.0](https://img.shields.io/badge/Python-3.14.0-3776AB?style=for-the-badge&logo=python&logoColor=white)](#como-rodar)
[![Airflow](https://img.shields.io/badge/Airflow-005AA6?style=for-the-badge&logo=apacheairflow&logoColor=white)](airflow/dags)
[![dbt Core](https://img.shields.io/badge/dbt_Core-A23626?style=for-the-badge)](analytics/dbt_sgs)
[![DuckDB](https://img.shields.io/badge/DuckDB-3D3521?style=for-the-badge&logo=duckdb)](analytics/dbt_sgs)<br>
[![MLflow](https://img.shields.io/badge/MLflow-0B5C85?style=for-the-badge&logo=mlflow&logoColor=white)](src/mlops)
[![FastAPI](https://img.shields.io/badge/FastAPI-006B62?style=for-the-badge&logo=fastapi&logoColor=white)](src/api)
[![Azure Blob](https://img.shields.io/badge/Azure_Blob-005EA2?style=for-the-badge)](docs/architecture/PIPELINE.md)
[![Power BI](https://img.shields.io/badge/Power_BI-76550B?style=for-the-badge)](bi)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)](compose.public.yml)

**Painel de crédito para uma instituição financeira fictícia.** Mostra como evoluem o saldo da carteira e as condições do crédito no Brasil a partir de dados públicos do Banco Central.

[Como rodar](#como-rodar) · [Notebooks](notebooks/README.md) · [Componentes e código](docs/COMPONENTES.md)

## O problema

Como acompanhar a carteira de crédito brasileira mês a mês e avaliar se um modelo melhora a previsão do saldo total nos próximos três meses?

As séries do **SGS** descrevem o saldo e as condições de crédito. Os dados agregados do **SCR** ajudam a avaliar a cobertura e a qualidade dos recortes. Como as fontes têm unidades, granularidades e calendários diferentes, o projeto mantém a competência, o recorte e a origem visíveis em cada produto analítico.

## A solução em uma imagem

![Página Visão geral do relatório Power BI, com o saldo da carteira, sua evolução e as condições do crédito.](docs/assets/dashboard/02-market-overview.png)

A página reúne o saldo na competência selecionada, a variação em 12 meses e indicadores de inadimplência e juros. A captura mostra o relatório implementado no Power BI com os dados históricos do estudo.

## Arquitetura

![Pipeline animado. Dados SGS e SCR entram nas camadas Bronze, Silver e Gold. O Airflow orquestra as etapas e os produtos abastecem notebooks, MLflow, FastAPI e Power BI.](docs/assets/infrastructure/credit-pipeline.gif)

A **Bronze** guarda o JSON de origem. A **Silver** valida contratos e gera Parquet. A **Gold** materializa tabelas analíticas com dbt e DuckDB. O Airflow coordena o processamento local, e o Power BI consome snapshots armazenados no Azure Blob. [Diagrama estático](docs/assets/infrastructure/credit-pipeline.png) · [DAGs e fluxo de dados](docs/architecture/PIPELINE.md)

## Como rodar

### Atualizar dados do Banco Central

No Windows x64, use PowerShell, Git e CPython 3.14.0 de 64 bits com o launcher `py`. Este perfil consulta o SCR por sub-região e a série SGS 20539, valida as duas fontes e guarda os resultados Bronze, Silver e Gold em uma raiz local. O processamento usa dbt e DuckDB e dispensa conta Azure.

```powershell
git clone https://github.com/thiago9852/brazil-credit-intelligence.git
Set-Location brazil-credit-intelligence

$work = Join-Path ([System.IO.Path]::GetTempPath()) ("bci-" + [guid]::NewGuid().ToString("N").Substring(0, 12))
New-Item -ItemType Directory -Path $work | Out-Null
py -3.14 -m venv "$work/venv"
$python = Join-Path $work "venv/Scripts/python.exe"

& $python -I -m pip --isolated install --index-url https://pypi.org/simple -r requirements-build.txt
& $python -I -m pip --isolated install --index-url https://pypi.org/simple --require-hashes -r requirements-dev-windows-py314.lock
& $python -I -m pip check
& $python -B -m src.orchestration.public_refresh --root "$work/bcb" --start 2026-09 --through 2026-09
Get-Content -LiteralPath "$work/bcb/latest.json"
```

Reutilize a mesma raiz e o mesmo `--start` para atualizar. No ensaio, avançar `--through` para `2026-10` adicionou a competência de outubro. Use apenas períodos já divulgados nas duas fontes. O arquivo `latest.json` aponta para os Parquets, manifests e bancos DuckDB da versão concluída.

[Perfil público e execução pelo Airflow](docs/PERFIL_BCB_LOCAL.md) · [Docker Compose para Airflow, PostgreSQL e MLflow](compose.public.yml)

### Testar com fixture

Com o mesmo ambiente Python, execute `& $python -B -m examples.sgs_demo --output "$work/sgs"`. O resumo em `$work/sgs/summary.json` mostra 1 observação sintética, 12 modelos e 33 testes dbt. [Guia de reprodução](docs/REPRODUCAO.md) · [ZIP da edição com fixture SGS](https://github.com/thiago9852/brazil-credit-intelligence/releases/tag/v0.1.0)

## Decisões e trade-offs

- **Processamento mensal com entradas versionadas.** A competência orienta o processamento. Cada revisão preservada ocupa espaço, e os manifests com SHA-256 permitem identificar qual versão dos dados deu origem a cada produto.
- **Modelos dbt separados para SGS e SCR.** Cada fonte mantém seus contratos e regras de agregação. A separação exige dois conjuntos de testes. No painel, o estoque usa o saldo da competência, e as razões são recalculadas com os numeradores e denominadores agregados.
- **Validação temporal com seleção congelada.** O desenvolvimento usa janelas expansivas e compara os modelos com Naive e Naive sazonal. A seleção fica fixa antes da reserva final. Como as séries podem sofrer revisões, o resultado mede desempenho retrospectivo com a versão dos dados estudada. [Protocolo](docs/DATA_SCIENCE.md) · [Notebooks](notebooks/README.md)

## Resultados e próximos passos

1. **Mercado.** Em outubro de 2026, o saldo total da carteira foi de **R$ 7,47 trilhões nominais**, com alta de **7,83% em 12 meses**. A inadimplência SGS era de **5,10%**.
2. **Forecasting.** Na avaliação retrospectiva de novembro de 2025 a outubro de 2026, o Holt-Winters multiplicativo reduziu o **MAE primário em 68,38%** frente ao Naive. Esse MAE dá o mesmo peso a cada horizonte de um a três meses. [Avaliação final e métricas](docs/DATA_SCIENCE.md)
3. **Reprodução.** O perfil público processou dados reais das duas APIs até o Gold, preservou os arquivos na repetição de setembro e acrescentou outubro. Os dois projetos dbt executaram **23 modelos e 110 testes**. Os ensaios anteriores da distribuição registraram **77 testes Python em fonte e 77 via wheel**.

Uma próxima avaliação poderia reconstruir as versões das séries disponíveis em cada origem para medir o efeito das revisões. A validação prospectiva acompanharia novas competências com previsões registradas antes da divulgação do saldo observado. A execução histórica dos notebooks e dos serviços depende dos recursos descritos no [guia dos componentes](docs/COMPONENTES.md).

[Licença MIT](LICENSE) · [Proveniência e fontes do Banco Central](PROVENIENCIA.md) · [Histórico do projeto](docs/HISTORICO.md)
