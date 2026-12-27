"""Airflow DAG sözdizimi, import ve görev topolojisi doğrulama birim testleri."""

import ast
import importlib.util
import itertools
import sys
import types
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DAGS_DIR = PROJECT_ROOT / "dags"


class _StubTask:
    """Apache Airflow kurulu olmayan ortamlarda DAG topolojisini doğrulamak için hafif stub."""

    def __init__(self, task_id: str, python_callable=None, **kwargs):
        self.task_id = task_id
        self.python_callable = python_callable
        self.downstream_task_ids: set[str] = set()
        self.upstream_task_ids: set[str] = set()

    def __rshift__(self, other):
        self.downstream_task_ids.add(other.task_id)
        other.upstream_task_ids.add(self.task_id)
        return other


class _StubDAG:
    """Hafif DAG context manager stub'ı."""

    _active = None

    def __init__(self, dag_id: str, **kwargs):
        self.dag_id = dag_id
        self.kwargs = kwargs
        self.tasks: list[_StubTask] = []

    def __enter__(self):
        _StubDAG._active = self
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        _StubDAG._active = None


class _StubPythonOperator(_StubTask):
    def __init__(self, task_id: str, python_callable=None, **kwargs):
        super().__init__(task_id=task_id, python_callable=python_callable, **kwargs)
        if _StubDAG._active is not None:
            _StubDAG._active.tasks.append(self)


def test_all_dags_valid_python_syntax():
    """dags/ dizinindeki tüm Python dosyalarının sözdizimi hatasız olduğunu doğrular."""
    dag_files = sorted(DAGS_DIR.glob("*.py"))
    assert dag_files, "dags/ klasöründe en az bir DAG dosyası bulunmalıdır."
    for dag_file in dag_files:
        source = dag_file.read_text(encoding="utf-8")
        ast.parse(source, filename=str(dag_file))


def test_no_deprecated_first_pipeline_in_dags():
    """Eski deneme DAG'i first_pipeline.py dosyasının dags/ dışına alındığını doğrular."""
    assert not (DAGS_DIR / "first_pipeline.py").exists()


def test_dagbag_load_and_main_etl_topology():
    """Airflow DagBag (veya hafif stub) ile main_etl_pipeline import ve görev sırasını doğrular."""
    expected_order = [
        "staging_and_quarantine",
        "ods_and_dwh_transform",
        "dm_and_reconciliation",
        "collect_quality_metrics",
        "root_cause_analysis",
    ]

    try:
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
        assert dagbag.import_errors == {}, f"DAG import hataları: {dagbag.import_errors}"
        assert "main_etl_pipeline" in dagbag.dags

        dag = dagbag.get_dag("main_etl_pipeline")
        task_ids = [t.task_id for t in dag.tasks]
        assert set(expected_order) == set(task_ids)
        for upstream, downstream in itertools.pairwise(expected_order):
            assert downstream in dag.get_task(upstream).downstream_task_ids
        return
    except ImportError:
        pass

    # Airflow yüklü değilse (ör. Windows host veya hafif CI runner) hafif modül stub'ı ile yükle
    fake_airflow = types.ModuleType("airflow")
    fake_airflow.DAG = _StubDAG
    fake_providers = types.ModuleType("airflow.providers")
    fake_standard = types.ModuleType("airflow.providers.standard")
    fake_operators = types.ModuleType("airflow.providers.standard.operators")
    fake_python = types.ModuleType("airflow.providers.standard.operators.python")
    fake_python.PythonOperator = _StubPythonOperator

    injected = {
        "airflow": fake_airflow,
        "airflow.providers": fake_providers,
        "airflow.providers.standard": fake_standard,
        "airflow.providers.standard.operators": fake_operators,
        "airflow.providers.standard.operators.python": fake_python,
    }
    previous = {k: sys.modules.get(k) for k in injected}
    sys.modules.update(injected)
    try:
        spec = importlib.util.spec_from_file_location(
            "main_etl_pipeline_test_load", DAGS_DIR / "main_etl_pipeline.py"
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        dag = module.dag
        assert dag.dag_id == "main_etl_pipeline"
        task_map = {t.task_id: t for t in dag.tasks}
        assert list(task_map.keys()) == expected_order
        for task in dag.tasks:
            assert callable(task.python_callable)
        for upstream, downstream in itertools.pairwise(expected_order):
            assert downstream in task_map[upstream].downstream_task_ids
    finally:
        for k, old in previous.items():
            if old is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = old
