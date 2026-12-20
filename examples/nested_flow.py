"""Nested foreach loops with two join levels."""

from mini_metaflow import FlowSpec, step


class NestedFlow(FlowSpec):
    @step
    def start(self):
        self.groups = ["g1", "g2"]
        self.next(self.group_step, foreach="groups")

    @step
    def group_step(self):
        self.values = [1, 2, 3]
        self.next(self.value_step, foreach="values")

    @step
    def value_step(self):
        self.entry = "%s:%d" % (self.foreach_stack()[0][2], self.input)
        self.next(self.inner_join)

    @step
    def inner_join(self, inputs):
        self.group_result = sorted(
            (inp.index, inp.entry) for inp in inputs
        )
        self.next(self.outer_join)

    @step
    def outer_join(self, inputs):
        self.labels = [inp.foreach_stack()[0][2] for inp in inputs]
        self.matrix = [inp.group_result for inp in inputs]
        self.next(self.end)

    @step
    def end(self):
        self.summary = {"labels": self.labels, "matrix": self.matrix}
        print("matrix:", self.matrix)


if __name__ == "__main__":
    NestedFlow()
