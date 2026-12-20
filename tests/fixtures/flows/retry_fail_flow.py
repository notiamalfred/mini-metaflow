import os

try:
    from mini_metaflow import FlowSpec, retry, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, retry, step


class RetryFailFlow(FlowSpec):
    @retry(times=1, minutes_between_retries=0)
    @step
    def start(self):
        path = os.environ["MINI_TEST_COUNTER"]
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("attempt\n")
        raise ValueError("always fails")
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    RetryFailFlow()
