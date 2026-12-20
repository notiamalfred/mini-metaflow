"""Static branch and join: start -> (a, b) -> join -> end."""

from mini_metaflow import FlowSpec, step


class BranchFlow(FlowSpec):
    @step
    def start(self):
        self.shared = 10
        self.next(self.a, self.b)

    @step
    def a(self):
        self.a_value = self.shared + 1
        self.x = 1
        self.next(self.join)

    @step
    def b(self):
        self.b_value = self.shared + 2
        self.x = 2
        self.next(self.join)

    @step
    def join(self, inputs):
        self.a_x = inputs.a.x
        self.b_x = inputs.b.x
        self.total = self.a_x + self.b_x
        self.merge_artifacts(inputs, exclude=["x"])
        self.next(self.end)

    @step
    def end(self):
        self.result = {
            "a": self.a_value,
            "b": self.b_value,
            "total": self.total,
            "shared": self.shared,
        }


if __name__ == "__main__":
    BranchFlow()
