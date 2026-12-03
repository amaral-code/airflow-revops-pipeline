"""Roda o dbt do projeto 07, que fica em DBT_PROJETO com o próprio ambiente (DBT_BIN)."""
import json
import os
import subprocess
import tempfile
from pathlib import Path


class DbtFalhou(Exception):
    """Não rodou até o fim (banco fora, por exemplo). Vale tentar de novo."""


class TestesFalharam(DbtFalhou):
    """O dado é que está errado. Tentar de novo não resolve."""


def montar(camada: str, dia: str, refazer: bool, saida: str) -> list[str]:
    cmd = [os.environ.get("DBT_BIN", "dbt"), "build", "--profiles-dir", ".", "--no-use-colors", "--target-path", saida,
           "--select", f"path:modelos/{camada}", "--vars", json.dumps({"hoje": dia})]
    # na camada limpa, só os testes que não dependem da estrela, que ainda não existe
    cmd += ["--indirect-selection", "cautious"] if camada == "limpo" else []
    return cmd + (["--full-refresh"] if refazer else [])


def construir(camada: str, dia: str, refazer: bool = False) -> None:
    with tempfile.TemporaryDirectory() as saida:
        r = subprocess.run(montar(camada, dia, refazer, saida), cwd=os.environ["DBT_PROJETO"], capture_output=True,
                           text=True, encoding="utf-8", env=os.environ | {"DBT_LOG_PATH": saida, "PYTHONUTF8": "1"})
        print(r.stdout[-4000:])
        if r.returncode:
            arq = Path(saida) / "run_results.json"
            ruins = []
            if arq.exists():
                resultados = json.loads(arq.read_text(encoding="utf-8"))["results"]
                ruins = [x["unique_id"].split(".")[2] for x in resultados if x["status"] == "fail"]
            if ruins:
                raise TestesFalharam(f"camada {camada}: {', '.join(ruins)}")
            raise DbtFalhou(f"camada {camada}: {(r.stderr or r.stdout)[-800:]}")
