defmodule PgQueue.Workflow.Mermaid do
  @moduledoc false

  # Renders a workflow's jobs as a Mermaid flowchart for
  # PgQueue.Workflow.to_mermaid/2. Each node is a map with :name, :deps,
  # :conditional (it routes through a router), :routes (the dependents a
  # completed job chose, nil when it chose none), :sent_by, :state (a status
  # atom, nil for a graph that has not run) and :breakpoints.

  @state_styles [
    pending: "fill:#ffffff,stroke:#90a4ae",
    interrupted: "fill:#fffde7,stroke:#f9a825",
    completed: "fill:#e8f5e9,stroke:#2e7d32",
    skipped: "fill:#f5f5f5,stroke:#9e9e9e,color:#757575,stroke-dasharray:4 3",
    cancelled: "fill:#fff3e0,stroke:#ef6c00",
    discarded: "fill:#ffebee,stroke:#c62828"
  ]

  @spec render([map()]) :: String.t()
  def render(nodes) do
    names = MapSet.new(nodes, & &1.name)
    ids = node_ids(nodes)

    lines =
      ["flowchart TD", "  __start__((start))"] ++
        node_lines(nodes, ids, names) ++
        ["  __end__((end))"] ++ edge_lines(nodes, ids) ++ class_lines(nodes, ids)

    Enum.join(lines, "\n") <> "\n"
  end

  # Mermaid ids must avoid reserved words (`end`) and punctuation: `j_` plus the
  # sanitized name, disambiguated when two names sanitize alike.
  defp node_ids(nodes) do
    {ids, _taken} =
      Enum.reduce(nodes, {%{}, MapSet.new()}, fn %{name: name}, {ids, taken} ->
        base = "j_" <> sanitize(name)
        id = if MapSet.member?(taken, base), do: "#{base}_#{map_size(ids)}", else: base
        {Map.put(ids, name, id), MapSet.put(taken, id)}
      end)

    ids
  end

  # Jobs nested by add_workflow/4 ("ingest/fetch") render inside a subgraph
  # per sub-workflow; a sent job ("plan/0") stays beside its sender.
  defp node_lines(nodes, ids, names) do
    {lines, open} =
      nodes
      |> Enum.with_index()
      |> Enum.sort_by(fn {node, index} -> {group_path(node.name, names), index} end)
      |> Enum.reduce({[], []}, fn {node, _index}, {lines, open} ->
        path = group_path(node.name, names)
        common = common_prefix(open, path)

        closing = for depth <- (length(open) - 1)..common//-1, do: indent(depth) <> "end"

        opening =
          for {group, depth} <- Enum.drop(Enum.with_index(path), common) do
            indent(depth) <> "subgraph g_#{sanitize(group)}[\"#{escape(last_segment(group))}\"]"
          end

        label =
          if path == [],
            do: node.name,
            else: String.replace_prefix(node.name, List.last(path) <> "/", "")

        line = indent(length(path)) <> "#{ids[node.name]}[\"#{escape(label)}\"]"

        {lines ++ closing ++ opening ++ [line], path}
      end)

    lines ++ for depth <- (length(open) - 1)..0//-1, do: indent(depth) <> "end"
  end

  defp group_path(name, names) do
    parts = String.split(name, "/")

    for count <- 1..(length(parts) - 1)//1,
        prefix = parts |> Enum.take(count) |> Enum.join("/"),
        not MapSet.member?(names, prefix),
        do: prefix
  end

  defp common_prefix([same | open], [same | path]), do: 1 + common_prefix(open, path)
  defp common_prefix(_open, _path), do: 0

  defp edge_lines(nodes, ids) do
    by_name = Map.new(nodes, &{&1.name, &1})
    depended_on = nodes |> Enum.flat_map(& &1.deps) |> MapSet.new()

    starts = for node <- nodes, node.deps == [], do: "  __start__ --> #{ids[node.name]}"

    deps =
      for node <- nodes, dep <- node.deps, upstream = by_name[dep], not is_nil(upstream) do
        "  #{ids[dep]} #{arrow(upstream, node)} #{ids[node.name]}"
      end

    ends =
      for node <- nodes, not MapSet.member?(depended_on, node.name) do
        "  #{ids[node.name]} --> __end__"
      end

    starts ++ deps ++ ends
  end

  # A sent job hangs off its sender. Once a job has routed, its chosen edges
  # are thick and the passed-over ones dotted; a router that has not decided
  # yet makes all its edges conditional (dotted), like LangGraph's.
  defp arrow(upstream, node) do
    cond do
      node.sent_by == upstream.name -> "-->|send|"
      is_list(upstream.routes) -> if node.name in upstream.routes, do: "==>", else: "-.->"
      upstream.conditional -> "-.->"
      true -> "-->"
    end
  end

  defp class_lines(nodes, ids) do
    by_state = nodes |> Enum.filter(& &1.state) |> Enum.group_by(& &1.state, &ids[&1.name])
    breakpoints = for node <- nodes, node.breakpoints != [], do: ids[node.name]

    states =
      for {state, style} <- @state_styles, members = by_state[state], members != nil do
        ["  classDef #{state} #{style}", "  class #{Enum.join(members, ",")} #{state}"]
      end

    breakpoint =
      if breakpoints == [],
        do: [],
        else: [
          "  classDef breakpoint stroke-width:3px,stroke-dasharray:6 3",
          "  class #{Enum.join(breakpoints, ",")} breakpoint"
        ]

    List.flatten(states) ++ breakpoint
  end

  defp indent(depth), do: String.duplicate("  ", depth + 1)
  defp last_segment(group), do: group |> String.split("/") |> List.last()
  defp sanitize(name), do: String.replace(name, ~r/[^A-Za-z0-9_]/, "_")
  defp escape(label), do: String.replace(label, "\"", "#quot;")
end
