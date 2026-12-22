from decimal import Decimal
import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from src.forecasting.backtesting import canonical, evaluate
from src.forecasting.calendar import schedule
from src.forecasting.dataset import digest
from src.forecasting.model_selection import check_rows, choose, load_verified, paired
from src.forecasting.models.baselines import naive


def test_check_rows_and_reserved_boundary():
    index=pd.period_range("2017-01",periods=15,freq="M")
    data=pd.Series([Decimal(i) for i in range(100,115)],index=index)
    folds=schedule(index,12,[1,2,3],1,complete=True)
    rows,_=evaluate(data,folds,{"naive":naive},12,"fixture")
    dates=["origem","alvo","treino_início","treino_fim"]
    for frame in (rows,folds): frame[dates]=frame[dates].astype(str)
    check_rows(rows,folds,"2018-03")
    with pytest.raises(ValueError,match="fora do desenvolvimento"):
        check_rows(rows,folds,"2018-02")
    with pytest.raises(ValueError,match="Duplicidade"):
        check_rows(pd.concat([rows,rows]),folds,"2018-03")
    corrupt=rows.assign(erro=Decimal(999))
    with pytest.raises(ValueError,match="identidade do erro"):
        check_rows(corrupt,folds,"2018-03")


def test_paired_alignment_and_counts():
    keys={"fold":[1,2,3],"origem":["2019-10","2020-01","2020-02"],"alvo":["2019-11","2020-02","2020-03"],"h":[1,1,1]}
    left=pd.DataFrame({**keys,"status":"ok","erro_absoluto":list(map(Decimal,[1,2,3]))})
    right=left.assign(erro_absoluto=list(map(Decimal,[2,2,2]))).iloc[::-1]
    differences,summary=paired(left,right)
    assert differences["diferença"].tolist()==[-1,0,1]
    assert [summary[0][k] for k in ("vitórias","empates","derrotas")]==[1,1,1]


def test_selection_requires_all_gates_and_refuses_ambiguous_tie():
    rows=[]
    for name,score,old in [("naive",100,100),("seasonal_naive",150,150),("allowed",80,80),
                           ("unstable",70,101),("incomplete",60,60),("near",80,80)]:
        for period,value in [("total",score),("antes de 2020",old),("a partir de 2020",score)]:
            rows.append({"modelo":name,"período":period,"h":"todos","escore_mae":Decimal(value)})
    matrix=pd.DataFrame(rows)
    names=["naive","seasonal_naive","allowed","unstable"]
    rule={"tie_relative":0.01,"minimum_paired_win_share":0.5}
    pairs={(name,"naive"):{"fração_vitórias":Decimal(".75")} for name in ("allowed","unstable","near")}
    assert choose(matrix,names,pairs,rule)[0]=="allowed"
    assert choose(matrix,names[:2],pairs,rule)[0]=="naive"
    with pytest.raises(ValueError,match="Desempate"):
        choose(matrix,names+["near"],pairs,rule)


def test_experiment_manifest_and_tamper(tmp_path):
    contract={"contract":1,"model":"hw_mul"}
    contract["id"]=hashlib.sha256(canonical(contract)).hexdigest()
    identity={"selection":contract["id"]}
    identifier=hashlib.sha256(canonical(identity)).hexdigest()
    folder=tmp_path/identifier
    folder.mkdir()
    file=folder/"seleção.json"
    file.write_bytes(canonical(contract))
    manifest={"id":identifier,"identity":identity,"files":{file.name:digest(file)}}
    (folder/"manifest.json").write_bytes(canonical(manifest))
    assert load_verified(folder)==manifest
    payload=json.loads(file.read_bytes())
    payload["model"]="other"
    file.write_bytes(canonical(payload))
    with pytest.raises(ValueError,match="divergente"):
        load_verified(folder)
