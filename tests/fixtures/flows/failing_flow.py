import os

try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class FailingFlow(FlowSpec):
    @step
    def start(self):
        self.next(self.a, self.b)

    @step
    def a(self):
        self.x = 1
        marker = os.environ.get("MINI_TEST_MARKER")
        if marker:
            with open(marker, "a", encoding="utf-8") as handle:
                handle.write("a\n")
        self.next(self.join)

    @step
    def b(self):
        if os.environ.get("FAIL_B", "1") == "1":
            raise ValueError("boom in b")
        self.x = 2
        self.next(self.join)

    @step
    def join(self, inputs):
        self.total = sum(inp.x for inp in inputs)
        self.next(self.end)

    @step
    def end(self):
        self.result = {"total": self.total}


if __name__ == "__main__":
    FailingFlow()
