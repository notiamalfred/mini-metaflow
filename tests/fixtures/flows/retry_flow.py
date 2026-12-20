import os

try:
    from mini_metaflow import FlowSpec, retry, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, retry, step


class RetryFlow(FlowSpec):
    @retry(times=2, minutes_between_retries=0)
    @step
    def start(self):
        path = os.environ["MINI_TEST_COUNTER"]
        attempts = 0
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as handle:
                attempts = len(handle.read().splitlines())
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("attempt\n")
        if attempts < 1:
            raise RuntimeError("transient failure")
        self.attempts_seen = attempts + 1
        self.next(self.end)

    @step
    def end(self):
        self.result = {"attempts_seen": self.attempts_seen}


if __name__ == "__main__":
    RetryFlow()
