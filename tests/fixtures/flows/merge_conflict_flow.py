try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class MergeConflictFlow(FlowSpec):
    @step
    def start(self):
        self.x = 1
        self.next(self.a, self.b)

    @step
    def a(self):
        self.x = 2
        self.next(self.join)

    @step
    def b(self):
        self.x = 3
        self.next(self.join)

    @step
    def join(self, inputs):
        self.merge_artifacts(inputs)
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    MergeConflictFlow()
