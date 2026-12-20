try:
    from mini_metaflow import FlowSpec, Parameter, catch, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, Parameter, catch, step


class CatchFlow(FlowSpec):
    should_fail = Parameter("should_fail", default="yes")

    @catch(var="err")
    @step
    def start(self):
        if self.should_fail == "yes":
            raise ValueError("caught boom")
        self.ok = True
        self.next(self.end)

    @step
    def end(self):
        self.result = {
            "caught": self.err is not None,
            "ok": getattr(self, "ok", False),
        }


if __name__ == "__main__":
    CatchFlow()
