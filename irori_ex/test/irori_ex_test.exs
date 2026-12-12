defmodule IroriExTest do
  use ExUnit.Case
  doctest IroriEx

  test "greets the world" do
    assert IroriEx.hello() == :world
  end
end
