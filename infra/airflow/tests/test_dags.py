import runpy
import unittest

from pathlib import Path


DAG_DIRECTORY = (
    Path(__file__).resolve().parents[1] / "dags"
)


class AirflowDAGTests(unittest.TestCase):

    def load_dag(self, filename):

        namespace = runpy.run_path(
            str(DAG_DIRECTORY / filename)
        )

        return namespace["dag"]

    def assert_linear_pipeline(self, dag, expected):

        tasks = {
            task.task_id: task
            for task in dag.tasks
        }

        self.assertEqual(
            set(tasks), set(expected)
        )

        for index, name in enumerate(expected):

            upstream = (
                {expected[index - 1]}
                if index > 0 else set()
            )

            downstream = (
                {expected[index + 1]}
                if index + 1 < len(expected)
                else set()
            )

            self.assertEqual(
                tasks[name].upstream_task_ids,
                upstream
            )

            self.assertEqual(
                tasks[name].downstream_task_ids,
                downstream
            )

    def test_smoke_dag(self):

        dag = self.load_dag("mobility_smoke.py")

        self.assertEqual(
            dag.dag_id,
            "mobility_orchestration_smoke"
        )

        self.assert_linear_pipeline(dag, [
            "validate_project_environment",
            "validate_gold_storage"
        ])

    def test_historical_dag(self):

        dag = self.load_dag("mobility_historical.py")

        self.assertEqual(
            dag.dag_id,
            "mobility_historical_pipeline"
        )

        self.assert_linear_pipeline(dag, [
            "validate_source",
            "batch_ingestion",
            "azure_blob_publication",
            "spark_silver_processing",
            "gold_dimensional_modeling",
            "historical_quality_gate",
            "postgresql_publication",
            "postgresql_reconciliation"
        ])

        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.max_active_tasks, 1)
        self.assertFalse(dag.catchup)

    def test_streaming_dag(self):

        dag = self.load_dag("mobility_streaming.py")

        self.assertEqual(
            dag.dag_id,
            "mobility_streaming_pipeline"
        )

        self.assert_linear_pipeline(dag, [
            "validate_checkpoint_offsets",
            "poll_gbfs_and_publish",
            "streaming_bronze",
            "verify_consumed_offsets",
            "classify_silver_events",
            "deduplicate_silver_events",
            "build_availability_mart",
            "streaming_quality_gate",
            "publish_streaming_postgres",
            "postgres_streaming_quality"
        ])

        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.max_active_tasks, 1)
        self.assertFalse(dag.catchup)

    def test_recovery_dag(self):

        dag = self.load_dag("mobility_recovery.py")

        self.assertEqual(
            dag.dag_id,
            "mobility_failure_recovery"
        )

        self.assert_linear_pipeline(dag, [
            "controlled_failure",
            "validate_downstream_execution"
        ])

        self.assertEqual(
            dag.task_dict["controlled_failure"].retries,
            1
        )

        self.assertEqual(
            dag.task_dict["validate_downstream_execution"].retries,
            0
        )

    def assert_retry_policy(self, dag, retry_tasks):

        for task in dag.tasks:

            expected = int(task.task_id in retry_tasks)

            self.assertEqual(
                task.retries,
                expected,
                task.task_id
            )

            if expected:

                self.assertEqual(
                    task.retry_delay.total_seconds(),
                    30
                )

    def test_historical_retry_policy(self):

        dag = self.load_dag("mobility_historical.py")

        self.assert_retry_policy(dag, {
            "batch_ingestion",
            "azure_blob_publication",
            "postgresql_publication"
        })

    def test_streaming_retry_policy(self):

        dag = self.load_dag("mobility_streaming.py")

        self.assert_retry_policy(dag, {
            "poll_gbfs_and_publish",
            "publish_streaming_postgres"
        })


    def test_monitoring_dag(self):

        dag = self.load_dag("mobility_monitoring.py")

        self.assertEqual(
            dag.dag_id,
            "mobility_quality_monitoring"
        )

        self.assertEqual(
            set(dag.task_dict),
            {
                "validate_streaming_freshness",
                "validate_pipeline_health"
            }
        )

        for task in dag.tasks:

            self.assertEqual(task.upstream_task_ids, set())
            self.assertEqual(task.downstream_task_ids, set())
            self.assertEqual(task.retries, 0)

        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.max_active_tasks, 1)


    def test_quality_gate_validation_dag(self):

        dag = self.load_dag(
            "mobility_quality_gate_validation.py"
        )

        self.assertEqual(
            dag.dag_id,
            "mobility_quality_gate_validation"
        )

        self.assert_linear_pipeline(dag, [
            "controlled_quality_gate",
            "validate_downstream_execution"
        ])

        gate = dag.task_dict["controlled_quality_gate"]

        self.assertEqual(gate.retries, 0)
        self.assertFalse(gate.skip_on_exit_code)

        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.max_active_tasks, 1)
        self.assertFalse(dag.catchup)


if __name__ == "__main__":
    unittest.main()
