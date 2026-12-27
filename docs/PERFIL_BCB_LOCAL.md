# Reprodução local com dados públicos do Banco Central

O perfil baixa competências do SCR por sub-região e a série SGS 20539 de saldo total da carteira. Usa os coletores Python do projeto, contratos de Silver em Parquet e os projetos dbt SCR e SGS. As APIs podem revisar valores e publicar as duas fontes em datas diferentes. [SCR por sub-região](https://dadosabertos.bcb.gov.br/dataset/scr-por-sub-regiao/resource/536d02e5-34d1-424c-a397-41a7aeb5a1d9) · [Saldo total da carteira, série SGS 20539](https://dadosabertos.bcb.gov.br/dataset/20539-saldo-da-carteira-de-credito---total)

## Executar e atualizar

Prepare o Python e rode a primeira carga como indicado no [README](../README.md#atualizar-dados-do-banco-central). Em seguida, mantenha o início e a raiz e avance o fim do intervalo.

```powershell
& $python -B -m src.orchestration.public_refresh --root "$work/bcb" --start 2026-09 --through 2026-10
Get-Content -LiteralPath "$work/bcb/latest.json"
```

Cada execução processa até 12 competências a partir do último mês aceito, inclusive. O SCR consulta novamente a última competência aceita e incorpora as novas. O SGS coleta desde janeiro do ano inicial e revisita o ano da última competência. Quando entram revisões nesses períodos, os manifests registram a alteração e os produtos anteriores permanecem disponíveis. Para investigar revisões anteriores a essas janelas, use uma raiz independente com o intervalo que deseja consultar.

A raiz deve estar fora do checkout e começar vazia. O processamento valida as duas fontes antes de trocar `latest.json`. Quando uma competência ainda não existe, o comando falha e o último resultado aceito permanece disponível. Repetir a mesma solicitação com respostas idênticas reutiliza os snapshots. O processo preserva as respostas originais validadas e grava os produtos em diretórios versionados.

Os bancos DuckDB contêm os modelos dos dois projetos dbt. Os Parquets Gold exportados pelo recorte são `mart_data_coverage` e `mart_data_quality_monthly` para SCR e `mart_sgs_data_quality` para SGS. Os manifests de Gold incluem SHA-256 e evidências dbt. A série 20539 por si só deixa incompletos os marts SGS que dependem de outras séries. Consulte as tabelas `analytics.fct_credit_monthly` e `analytics.fct_sgs_monthly` para verificar a cobertura das fontes.

## Docker Compose

Use Docker Engine Linux amd64, Compose v2 com suporte a `additional_contexts` e espaço para os builds. As portas locais são 18088 (Airflow) e 5000 (Tracking). Execute um perfil por vez em computadores com pouca RAM. Os serviços usam volumes separados e o PostgreSQL fica em redes privadas. [Perfis do Docker Compose](https://docs.docker.com/compose/how-tos/profiles/)

Em PowerShell, dentro do checkout, gere a configuração uma vez e reutilize o mesmo arquivo para preservar os bancos.

```powershell
$configDir = Join-Path (Split-Path (Get-Location).Path -Parent) "bci-public-config"
python -B -m src.orchestration.public_config --directory $configDir
$dc = @("--env-file", (Join-Path $configDir "compose.env"), "-f", "compose.public.yml", "-p", "bci-public")
docker compose @dc --profile airflow --profile tracking --profile build-only config --quiet
```

No Linux, use um diretório privado para a configuração. No Windows, crie o diretório em uma área acessível apenas à sua conta. O comando cria senhas descartáveis e se recusa a sobrescrever o diretório. A senha do usuário local `bci` fica no campo `BCI_PUBLIC_AIRFLOW_UI_PASSWORD` de `compose.env`. Mantenha a pasta fora do controle de versão.

### Airflow, PostgreSQL, dbt e DuckDB

```powershell
docker compose @dc --profile airflow --profile build-only build airflow-db airflow
docker compose @dc --profile airflow up -d --no-build --pull never airflow
```

Em [Airflow local](http://127.0.0.1:18088), entre como `bci`, habilite a DAG `bci_public_refresh` e dispare uma execução com os campos `start` e `through` em formato AAAA-MM. Para repetir o ensaio, use `2026-09` nos dois campos e, na execução seguinte, altere só `through` para `2026-10`. A DAG começa pausada e o calendário fica sob controle de quem dispara, pois as duas APIs têm calendários de divulgação diferentes.

```powershell
docker compose @dc --profile airflow exec -T airflow cat /opt/airflow/state/public/latest.json
docker compose @dc --profile airflow stop airflow airflow-db
```

Na parada controlada (`stop_grace_period: 120s`), o container encerra primeiro o scheduler e o processador de DAGs, mantendo a API interna ativa para o `LocalExecutor`, depois finaliza o `api-server` e por último o PostgreSQL. Os dados ficam no volume `airflow-state`, sob `/opt/airflow/state/public`. O volume de logs é separado. Para consultar o resultado fora do container, copie desse volume somente a pasta ou o arquivo apontado pelo manifesto. As três DAGs históricas permanecem em [airflow/dags](../airflow/dags). Elas dependem dos recursos operacionais descritos na documentação do projeto.

### Tracking MLflow

O build Linux busca as revisões de segurança de `login.defs` e `passwd` nos repositórios assinados do Debian Trixie. Ambos os pacotes devem estar em `1:4.17.5-0+deb13u1` ou superior. O build falha se a resolução propuser alterar outros pacotes. O Dockerfile define o launcher como somente leitura para o usuário do serviço, inclusive em contextos reconstruídos com permissões restritas. [Aviso Debian DSA-6714-1](https://security-tracker.debian.org/tracker/DSA-6714-1)

```powershell
docker compose @dc --profile tracking build tracking-db tracking
docker compose @dc --profile tracking up -d --no-build --pull never tracking
docker compose @dc --profile tracking ps
```

Abra [MLflow local](http://127.0.0.1:5000) depois de o serviço ficar saudável. O servidor trabalha com PostgreSQL e armazenamento local de artefatos. É um perfil de demonstração para experimentos próprios. O pipeline público de ingestão e analytics termina nos produtos Gold. O estudo retrospectivo, o modelo congelado, a API sobre esses artefatos e a publicação no Power BI pertencem aos perfis documentados em [Como reproduzir](REPRODUCAO.md).

```powershell
docker compose @dc --profile tracking stop tracking tracking-db
```

O comando `stop` mantém os volumes e permite voltar a usar o mesmo banco e os mesmos artefatos com a configuração original.

## Validação desta configuração

| Ensaio | Resultado |
| --- | --- |
| Carga de setembro de 2026 | 1.624 registros SCR e 9 observações SGS, com 23 modelos e 110 testes dbt aprovados. |
| Reexecução de setembro | O manifesto corrente, os dois bancos e os dois manifests Gold mantiveram os mesmos SHA-256. |
| Atualização para outubro de 2026 | 3.246 registros SCR e 10 observações SGS. Os arquivos da versão anterior verificados mantiveram seus hashes. |
| Airflow e PostgreSQL | A DAG pública concluiu a carga real de setembro em container e gravou o manifesto no volume local. |
| MLflow 3.18.1 e PostgreSQL | Experimento de infraestrutura com parâmetro, métrica e artefato sintéticos. O mesmo run e artefato foram recuperados por HTTP após reinício, com SHA-256 coincidente. |

O ensaio com dados públicos reutilizou imagens locais. PostgreSQL, MLflow e a base de Analytics Linux também foram construídos a partir de um clone limpo. O ambiente de Analytics passou no `pip check` do build e em 11 testes direcionados sem rede.

O build final do Airflow 3.4.1 foi aprovado no GitHub Actions em Linux amd64. Na imagem recém-construída, o PostgreSQL e o Airflow passaram nos healthchecks, a DAG pública foi carregada pausada e a tarefa sintética importou os módulos de Analytics. A tarefa terminou com sucesso depois de o Docker enviar SIGTERM. O scheduler, o processador de DAGs e a API saíram com código 0, e o Docker registrou somente SIGTERM. A configuração mantém a API disponível enquanto o LocalExecutor conclui as tarefas.

O Dockerfile resolve a revisão candidata de `sudo` nos repositórios assinados do Debian Trixie e exige `1.9.16p2-3+deb13u9` como mínimo. O build registrou essa versão. Revisões de segurança posteriores podem mudar a identidade da imagem gerada. [Pacote sudo no Debian Trixie](https://packages.debian.org/en/trixie/amd64/sudo)
