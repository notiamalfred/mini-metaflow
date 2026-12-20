try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class BranchFlow(FlowSpec):
    @step
    def start(self):
        self.x = 1
        self.shared = 10
        self.next(self.a, self.b)

    @step
    def a(self):
        self.x = 2
        self.a_only = "A"
        self.next(self.join)

    @step
    def b(self):
        self.x = 3
        self.b_only = "B"
        self.next(self.join)

    @step
    def join(self, inputs):
        self.a_x = inputs.a.x
        self.b_x = inputs.b.x
        self.total = sum(inp.x for inp in inputs)
        self.merge_artifacts(inputs, exclude=["x"])
        self.next(self.end)

    @step
    def end(self):
        self.result = {
            "total": self.total,
            "a_x": self.a_x,
            "b_x": self.b_x,
            "shared": self.shared,
            "a_only": self.a_only,
            "b_only": self.b_only,
        }


if __name__ == "__main__":
    BranchFlow()
