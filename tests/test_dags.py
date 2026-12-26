"""Smoke-test DAG files without Airflow installed.

This only checks that each file under dags/ parses and defines a DAG with
a dag_id. It does NOT check Airflow imports or that the DAG loads in
Airflow -- that needs a full Airflow environment (see the Day 6 demo).
A weak check labelled as weak: do not present it as a DAG load test.
"""
import ast
from pathlib import Path

DAGS = Path(__file__).resolve().parent.parent / "dags"


def test_each_dag_file_defines_a_dag():
    dag_files = sorted(DAGS.glob("*.py"))
    assert dag_files, "No DAG files found"
    for f in dag_files:
        tree = ast.parse(f.read_text())
        assert tree, f"{f.name} did not parse"
        src = f.read_text()
        assert "DAG(" in src, f"{f.name} does not define a DAG"
        assert "dag_id" in src, f"{f.name} has no dag_id"
