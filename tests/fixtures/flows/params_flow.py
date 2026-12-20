try:
    from mini_metaflow import FlowSpec, JSONType, Parameter, step
except ImportError:  # real Metaflow oracle
    from metaflow import FlowSpec, JSONType, Parameter, step


class ParamsFlow(FlowSpec):
    alpha = Parameter("alpha", default=0.01, help="Learning rate")
    count = Parameter("count", type=int, default=3)
    label = Parameter("label", default="base")
    gdp = Parameter("gdp", type=JSONType, default='{"US": 1939}')
    req = Parameter("req", type=int, required=True)

    @step
    def start(self):
        self.summary = {
            "alpha": self.alpha,
            "count": self.count,
            "label": self.label,
            "gdp": self.gdp,
            "req": self.req,
        }
        self.next(self.end)

    @step
    def end(self):
        self.done = self.summary["count"] * self.summary["req"]


if __name__ == "__main__":
    ParamsFlow()
