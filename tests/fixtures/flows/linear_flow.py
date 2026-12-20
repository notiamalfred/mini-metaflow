try:
    from mini_metaflow import FlowSpec, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, step


class LinearFlow(FlowSpec):
    @step
    def start(self):
        self.x = 1
        self.next(self.middle)

    @step
    def middle(self):
        self.y = self.x + 2
        self.next(self.end)

    @step
    def end(self):
        self.z = self.y * 3


if __name__ == "__main__":
    LinearFlow()
