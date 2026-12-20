"""Flow parameters: typed CLI inputs with defaults, JSON, and required values."""

from mini_metaflow import FlowSpec, JSONType, Parameter, step


class ParamsFlow(FlowSpec):
    alpha = Parameter("alpha", default=0.01, help="Learning rate")
    epochs = Parameter("epochs", type=int, default=3, help="Training epochs")
    label = Parameter("label", default="baseline", help="Run label")
    config = Parameter(
        "config",
        type=JSONType,
        default='{"batch_size": 32, "dropout": 0.1}',
        help="JSON configuration object",
    )
    seed = Parameter("seed", type=int, required=True, help="Random seed")

    @step
    def start(self):
        print("alpha=%s epochs=%s label=%s seed=%s" % (
            self.alpha, self.epochs, self.label, self.seed
        ))
        print("config:", self.config)
        self.summary = {
            "alpha": self.alpha,
            "epochs": self.epochs,
            "label": self.label,
            "config": self.config,
            "seed": self.seed,
        }
        self.next(self.end)

    @step
    def end(self):
        self.score = self.summary["epochs"] * self.summary["seed"]


if __name__ == "__main__":
    ParamsFlow()
