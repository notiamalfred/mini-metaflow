try:
    from mini_metaflow import FlowSpec, Parameter, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, Parameter, step


class SwitchFlow(FlowSpec):
    choice = Parameter("choice", default="head")

    @step
    def start(self):
        self.next({"head": self.head, "tails": self.tails}, condition="choice")

    @step
    def head(self):
        self.path = "head"
        self.next(self.end)

    @step
    def tails(self):
        self.path = "tails"
        self.next(self.end)

    @step
    def end(self):
        self.result = {"path": self.path, "choice": self.choice}


if __name__ == "__main__":
    SwitchFlow()
