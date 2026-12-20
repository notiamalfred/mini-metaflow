try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class NestedForeachFlow(FlowSpec):
    @step
    def start(self):
        self.outer = [1, 2]
        self.next(self.outer_step, foreach="outer")

    @step
    def outer_step(self):
        self.inner = [10, 20]
        self.next(self.inner_step, foreach="inner")

    @step
    def inner_step(self):
        self.value = self.input
        self.outer_input = self.foreach_stack()[0][2]
        self.depth = len(self.foreach_stack())
        self.next(self.inner_join)

    @step
    def inner_join(self, inputs):
        self.inner_info = sorted(
            [inp.value, inp.outer_input, inp.index, inp.depth] for inp in inputs
        )
        self.next(self.outer_join)

    @step
    def outer_join(self, inputs):
        self.matrix = sorted(inp.inner_info for inp in inputs)
        self.next(self.end)

    @step
    def end(self):
        self.result = {"matrix": self.matrix}


if __name__ == "__main__":
    NestedForeachFlow()
