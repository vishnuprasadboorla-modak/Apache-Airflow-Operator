from __future__ import annotations

import json
from typing import Any, Mapping

# from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
from airflow.utils.context import Context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


# class YeeduDagRunOperator(BaseOperator):
#     """
#     Wrapper around TriggerDagRunOperator that only adds:
#       - loop_input templating
#       - your exact XCom push behavior for loop_input
#     """

#     template_fields = ("loop_input",)

#     def __init__(
#         self,
#         *,
#         trigger_dag_id: str,
#         conf: Mapping[str, Any] | None = None,
#         loop_input: Any = None,
#         wait_for_completion: bool = True,
#         poke_interval: int = 60,
#         reset_dag_run: bool = False,
#         **kwargs,
#     ):
#         super().__init__(**kwargs)
#         self.trigger_dag_id = trigger_dag_id
#         self.conf = dict(conf) if conf else {}
#         self.loop_input = loop_input

#         self.wait_for_completion = wait_for_completion
#         self.poke_interval = poke_interval
#         self.reset_dag_run = reset_dag_run

#     def execute(self, context: Context):
#         # ---- 1) COPY your loop_input XCom push logic (unchanged) ----
#         ti = context["ti"]
#         run_id = ti.run_id
#         map_index = ti.map_index
#         task_id = ti.task_id

#         composite_key = f"{run_id}__{task_id}__{map_index}"

#         value = self.loop_input
#         if not isinstance(value, (str, int, float, dict, list)):
#             value = str(value)

#         ti.xcom_push(key=composite_key, value=value)

#         # ---- 2) Internally call TriggerDagRunOperator ----
#         trigger = TriggerDagRunOperator(
#             # same as wrapper task_id (safe in this inline-execute pattern)
#             task_id=self.task_id,
#             trigger_dag_id=self.trigger_dag_id,
#             conf=self.conf,
#             wait_for_completion=self.wait_for_completion,
#             poke_interval=self.poke_interval,
#             reset_dag_run=self.reset_dag_run,
#         )

#         # IMPORTANT: since we're calling execute() directly, we must render templates ourselves
#         # (TriggerDagRunOperator has templated fields like trigger_dag_id, conf, etc.)
#         # trigger.render_template_fields(context)

#         return trigger.execute(context)

# Prefix of the one structured log line the Yeedu task logs API returns as pipeline_run_result
PIPELINE_RUN_RESULT_PREFIX = "Pipeline run result: "


class YeeduDagRunOperator(TriggerDagRunOperator):
    template_fields = tuple(
        f for f in TriggerDagRunOperator.template_fields if f != "conf"
    )
    def __init__(self, *, loop_input=None, deferrable=True, pipeline_name=None, **kwargs):
        # deferrable=True (default) frees the worker slot while the child pipeline runs, but
        # deferred task instances are not counted by max_active_tis_per_dag(run). A for_each
        # passes deferrable=False so the task stays RUNNING and its concurrency limit applies.
        super().__init__(
            wait_for_completion=True,
            deferrable=deferrable,
            poke_interval=60,
            **kwargs,
        )
        self.loop_input = loop_input
        # Name of the child pipeline, only used in log messages
        self.pipeline_name = pipeline_name

    def execute(self, context):
        # your XCom push logic (unchanged)
        ti = context["ti"]
        composite_key = f"{ti.run_id}__{ti.task_id}__{ti.map_index}"

        value = self.loop_input
        if not isinstance(value, (str, int, float, dict, list)):
            value = str(value)

        ti.xcom_push(key=composite_key, value=value)

        try:
            return super().execute(context)
        except Exception as e:
            # Airflow 3 creates the child run after this exception, so the run does not exist yet ("starting")
            run_id = getattr(e, "dag_run_id", None)
            if run_id:
                self._log_pipeline_run_result(run_id, "starting", f"Starting {self._child_label()}")
            raise

    def execute_complete(self, context, event):
        # Deferred runs resume here with the child run's final state; replaces Airflow's "failed with failed states" message
        data = event[1] if isinstance(event, (list, tuple)) and len(event) > 1 and isinstance(event[1], dict) else {}
        failed = []
        for run_id in data.get("run_ids") or []:
            state = str(getattr(data.get(run_id), "value", data.get(run_id)))
            if state in [str(getattr(s, "value", s)) for s in self.failed_states]:
                message = f"{self._child_label(True)} run {run_id} failed."
                self._log_pipeline_run_result(run_id, state, message)
                failed.append(message)
            else:
                self._log_pipeline_run_result(run_id, state, f"{self._child_label(True)}, run {run_id} finished: {state}")
        if failed:
            raise AirflowException(" ".join(failed))

    def _child_pipeline_id(self):
        # trigger_dag_id is "<workspace_id>_<pipeline_id>"
        tail = str(self.trigger_dag_id).rsplit("_", 1)[-1]
        return int(tail) if tail.isdigit() else None

    def _child_label(self, first=False):
        # "pipeline 'child' (1107)", or "pipeline 1107" when the name was not passed
        word = "Pipeline" if first else "pipeline"
        return f"{word} '{self.pipeline_name}' ({self._child_pipeline_id()})" if self.pipeline_name else f"{word} {self._child_pipeline_id()}"

    def _log_pipeline_run_result(self, run_id, state, message):
        result = {"pipeline_id": self._child_pipeline_id(), "pipeline_name": self.pipeline_name, "dag_run_id": run_id, "state": state, "message": message}
        self.log.info("%s%s", PIPELINE_RUN_RESULT_PREFIX, json.dumps(result, default=str))
