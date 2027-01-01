"""Local smoke test: proves Airflow parses and runs DAGs from this folder. No GCP access."""
from airflow.sdk import dag, task


@dag(schedule=None, catchup=False, tags=["sophia", "smoke-test"])
def sophia_smoke_test():
    @task
    def extract():
        return [1, 2, 3]

    @task
    def total(numbers):
        result = sum(numbers)
        if result != 6:
            raise ValueError(f"expected 6, got {result}")
        return result

    total(extract())


sophia_smoke_test()
