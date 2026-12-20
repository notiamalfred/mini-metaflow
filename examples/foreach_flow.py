"""Foreach fan-out: one task per item, then join in index order."""

from mini_metaflow import FlowSpec, step


class ForeachFlow(FlowSpec):
    @step
    def start(self):
        self.items = ["north", "south", "east"]
        self.next(self.process, foreach="items")

    @step
    def process(self):
        self.processed = "%s-%d" % (self.input, self.index)
        self.next(self.join)

    @step
    def join(self, inputs):
        self.results = [inp.processed for inp in inputs]
        self.next(self.end)

    @step
    def end(self):
        self.summary = {"results": self.results}
        print("results:", self.results)


if __name__ == "__main__":
    ForeachFlow()
