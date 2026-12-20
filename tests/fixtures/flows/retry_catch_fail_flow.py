import os

try:
    from mini_metaflow import FlowSpec, catch, retry, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, catch, retry, step


class RetryCatchFlow(FlowSpec):
    @retry(times=1, minutes_between_retries=0)
    @catch(var="err")
    @step
    def start(self):
        path = os.environ["MINI_TEST_COUNTER"]
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("attempt\n")
        raise ValueError("always fails")
        self.next(self.end)

    @step
    def end(self):
        self.result = {"caught": self.err is not None}


if __name__ == "__main__":
    RetryCatchFlow()
