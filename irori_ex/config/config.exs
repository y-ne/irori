import Config

config :irori_ex, IroriEx.Repo,
  database: "irori",
  username: "irori",
  password: "irori",
  hostname: "localhost"

config :irori_ex, ecto_repos: [IroriEx.Repo]

config :irori_ex, Oban,
  engine: Oban.Engines.Basic,
  queues: [default: 10],
  lifeline: [rescue_after: {2, :hours}],
  pruner: [max_age: {1, :day}],
  repo: IroriEx.Repo
