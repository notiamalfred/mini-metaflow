"""Minimal linear flow: start -> middle -> end."""

from mini_metaflow import FlowSpec, step


class HelloFlow(FlowSpec):
    @step
    def start(self):
        self.x = 1
        print("start: x =", self.x)
        self.next(self.middle)

    @step
    def middle(self):
        self.y = self.x + 2
        print("middle: y =", self.y)
        self.next(self.end)

    @step
    def end(self):
        self.z = self.y * 3
        print("end: z =", self.z)


if __name__ == "__main__":
    HelloFlow()
