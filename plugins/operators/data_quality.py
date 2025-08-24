from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import logging


class DataQualityOperator(BaseOperator):
    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="redshift",
                 test_cases=None,  # List of dicts with keys: sql, expected result, description (optional)
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.test_cases = test_cases or []

    def execute(self, context):
        """
        Executes the data quality tests and raises an exception if any test fails.
        """

        redshift = PostgresHook(self.redshift_conn_id)

        if not self.test_cases:
            self.log.warning("No data quality test cases provided.")
            return

        failing_tests = []

        for idx, test_case in enumerate(self.test_cases, start=1):
            sql = test_case.get("sql")
            expected_result = test_case.get("expected_result")
            description = test_case.get("description", f"Test case {idx}")

            if not sql:
                self.log.warning(f"Skipping test case {idx} because no SQL query was provided.")
                continue

            self.log.info(f"Running Data Quality Test {idx}: {description}")
            self.log.info(f"Executing SQL: {sql}")

            try:
                records = redshift.get_records(sql)
            except Exception as e:
                self.log.error(f"Error executing SQL: {sql}")
                raise e

            if not records or len(records[0]) == 0:
                self.log.error(f"No results returned for test: {description}")
                failing_tests.append((description, "No result"))
                continue

            actual_result = records[0][0]
            self.log.info(f"Expected result: {expected_result}, Actual Result: {actual_result}")

            if actual_result != expected_result:
                self.log.error(f"Data quality check failed: {description}")
                failing_tests.append((description, actual_result))

        if failing_tests:
            failure_messages = "\n".join([f"❌ {desc} - Got: {result}" for desc, result in failing_tests])
            raise ValueError(f"Data quality check failed:\n{failure_messages}")

        self.log.info("✅ All data quality tests passed successfully.")