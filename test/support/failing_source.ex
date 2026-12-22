defmodule Dataloader.FailingSource do
  @moduledoc false

  # A source whose `run/1` calls `fun`, for testing failures of a whole source.
  defstruct [:fun, async?: true, timeout: 200, pending?: false]

  defimpl Dataloader.Source do
    def load(source, _batch_key, _item_key), do: %{source | pending?: true}
    def run(source), do: source.fun.()
    def fetch(_source, _batch_key, _item_key), do: {:error, :not_loaded}
    def pending_batches?(source), do: source.pending?
    def put(source, _batch_key, _item_key, _item), do: source
    def timeout(source), do: source.timeout
    def async?(source), do: source.async?
  end
end
