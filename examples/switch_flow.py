"""Conditional switch: exactly one branch executes, no join needed."""

from mini_metaflow import FlowSpec, Parameter, step


class SwitchFlow(FlowSpec):
    mode = Parameter("mode", default="fast", help="fast or careful")

    @step
    def start(self):
        self.next({"fast": self.fast, "careful": self.careful}, condition="mode")

    @step
    def fast(self):
        self.path = "fast"
        self.note = "quick path"
        self.next(self.end)

    @step
    def careful(self):
        self.path = "careful"
        self.note = "thorough path"
        self.next(self.end)

    @step
    def end(self):
        self.summary = {"path": self.path, "note": self.note}
        print("summary:", self.summary)


if __name__ == "__main__":
    SwitchFlow()
