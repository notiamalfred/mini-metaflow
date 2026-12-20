import time

try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class ParallelFlow(FlowSpec):
    @step
    def start(self):
        self.next(self.a, self.b)

    @step
    def a(self):
        time.sleep(1.0)
        self.val_a = 1
        self.next(self.join)

    @step
    def b(self):
        time.sleep(1.0)
        self.val_b = 2
        self.next(self.join)

    @step
    def join(self, inputs):
        self.total = inputs.a.val_a + inputs.b.val_b
        self.next(self.end)

    @step
    def end(self):
        self.result = {"total": self.total}


if __name__ == "__main__":
    ParallelFlow()
