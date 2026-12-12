defmodule IroriEx.Repo do
  use Ecto.Repo,
    otp_app: :irori_ex,
    adapter: Ecto.Adapters.Postgres
end
