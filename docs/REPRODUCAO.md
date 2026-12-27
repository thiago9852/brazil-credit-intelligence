# Reprodução local

O [perfil local do BCB](PERFIL_BCB_LOCAL.md) cobre coleta real do SCR e SGS 20539, atualização por competência, dbt, DuckDB e execução por Docker Compose.

## Requisitos

PowerShell em Windows x64, CPython 3.14.0 de 64 bits com o launcher `py` e acesso ao PyPI na instalação. O instalador do parser dbt pode consultar sua distribuição oficial quando precisar preparar o wheel. Reserve espaço para o ambiente virtual e os resultados temporários. Execute os comandos na pasta extraída, onde estão o README e o `pyproject.toml`.

## Instalação e demonstração

```powershell
$source = (Resolve-Path .).Path
$work = Join-Path ([System.IO.Path]::GetTempPath()) ("bci-" + [guid]::NewGuid().ToString("N").Substring(0, 12))
New-Item -ItemType Directory -Path $work | Out-Null
py -3.14 -m venv "$work/venv"
$python = Join-Path $work "venv/Scripts/python.exe"
& $python -I -m pip --isolated install --index-url https://pypi.org/simple -r "$source/requirements-build.txt"
& $python -I -m pip --isolated install --index-url https://pypi.org/simple --require-hashes -r "$source/requirements-dev-windows-py314.lock"
& $python -I -m pip check
& $python -B -m examples.sgs_demo --output "$work/sgs"
Get-Content -LiteralPath "$work/sgs/summary.json"
```

Interrompa a sequência se um comando falhar. Para repetir a demonstração, use um novo diretório de saída. A demonstração valida uma observação sintética, 12 modelos dbt, 33 testes dbt e a correspondência entre os hashes dos manifests Bronze e Silver e as referências na tabela Gold. O arquivo `summary.json` informa `dataset: synthetic` e `point_in_time_eligible: false`. O banco é gravado em `sgs/gold/sgs.duckdb` dentro de `$work`. O registro de exemplo usa o código SGS 20539 para exercitar os contratos.

## Testes Python em modo fonte

Na mesma sessão do PowerShell, mantenha a pasta extraída como diretório atual.

```powershell
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = "1"
& $python -B -m pytest -q -p no:cacheprovider --basetemp "$work/source-tests"
```

Resultado de referência para o conjunto incluído: 77 testes aprovados.

## Construção e validação do wheel

O wheel é construído em uma cópia de trabalho. O pacote instalado contém o código e os três contratos internos. A demonstração dbt utiliza os modelos SQL presentes na árvore extraída. Execute os testes do wheel em uma pasta que contenha somente os testes e suas configurações.

```powershell
$build = Join-Path $work "build-source"
Copy-Item -LiteralPath $source -Destination $build -Recurse
& $python -I -m pip --isolated wheel --no-index --no-deps --no-build-isolation --wheel-dir "$work/wheels" $build
$wheel = Get-ChildItem -LiteralPath "$work/wheels" -Filter "*.whl" -File
& $python -I -m pip --isolated install --no-index --no-deps $wheel.FullName
& $python -I -m pip check
$wheelTest = Join-Path $work "wheel-check"
New-Item -ItemType Directory -Path $wheelTest | Out-Null
Copy-Item -LiteralPath "$source/tests" -Destination $wheelTest -Recurse
Copy-Item -LiteralPath "$source/pyproject.toml" -Destination $wheelTest
Push-Location $wheelTest
try {
    & $python -I -c "from pathlib import Path; import src, sys; assert Path(src.__file__).is_relative_to(sys.prefix)"
    & $python -I -B -m pytest -q -p no:cacheprovider --basetemp "$work/wheel-tests"
} finally {
    Pop-Location
}
```

Resultado de referência: 77 testes aprovados importando o código instalado. Os produtos temporários e os ambientes Python ficam em `$work`.
