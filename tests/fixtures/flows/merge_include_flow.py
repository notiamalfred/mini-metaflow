try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class MergeIncludeFlow(FlowSpec):
    @step
    def start(self):
        self.common = 5
        self.pass_down = "a"
        self.next(self.a, self.b)

    @step
    def a(self):
        self.x = 1
        self.y = 3
        self.from_a = 6
        self.next(self.join)

    @step
    def b(self):
        self.x = 2
        self.y = 4
        self.next(self.join)

    @step
    def join(self, inputs):
        self.x = inputs.a.x
        self.merge_artifacts(inputs, exclude=["y"])
        self.next(self.end)

    @step
    def end(self):
        self.result = {
            "x": self.x,
            "common": self.common,
            "pass_down": self.pass_down,
            "from_a": self.from_a,
            "has_y": hasattr(self, "y"),
        }


if __name__ == "__main__":
    MergeIncludeFlow()
