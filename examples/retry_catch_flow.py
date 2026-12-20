"""Retry a flaky step, then catch it if all retries fail."""

import os

from mini_metaflow import FlowSpec, catch, retry, step


class RetryCatchFlow(FlowSpec):
    @retry(times=2, minutes_between_retries=0)
    @catch(var="failure")
    @step
    def start(self):
        if os.environ.get("FLAKY_FAIL", "1") == "1":
            raise RuntimeError("simulated failure")
        self.ok = True
        self.next(self.end)

    @step
    def end(self):
        self.summary = {
            "caught": self.failure is not None,
            "ok": getattr(self, "ok", False),
        }
        print("summary:", self.summary)


if __name__ == "__main__":
    RetryCatchFlow()
