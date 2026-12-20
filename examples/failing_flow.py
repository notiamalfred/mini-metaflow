"""A flow that fails in one branch; fix the environment and run `resume`."""

import os

from mini_metaflow import FlowSpec, step


class FailingFlow(FlowSpec):
    @step
    def start(self):
        self.next(self.ok_branch, self.flaky_branch)

    @step
    def ok_branch(self):
        self.value = 1
        self.next(self.join)

    @step
    def flaky_branch(self):
        if os.environ.get("FAIL_BRANCH", "1") == "1":
            raise ValueError("set FAIL_BRANCH=0 and run: python failing_flow.py resume")
        self.value = 2
        self.next(self.join)

    @step
    def join(self, inputs):
        self.total = inputs.ok_branch.value + inputs.flaky_branch.value
        self.next(self.end)

    @step
    def end(self):
        self.summary = {"total": self.total}
        print("summary:", self.summary)


if __name__ == "__main__":
    FailingFlow()
