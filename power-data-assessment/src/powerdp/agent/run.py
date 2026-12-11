"""Claude API tool-use loop for the power data agent."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import anthropic
from rich.console import Console
from rich.markdown import Markdown

from powerdp.agent.prompts import SYSTEM_PROMPT
from powerdp.agent.tools import (
    StateDailyInput, QualityNotesInput, CompareSourcesInput,
    get_state_daily, get_quality_notes, compare_sources,
)

console = Console()

TOOLS = [
    {
        "name": "get_state_daily",
        "description": (
            "Get daily electricity metrics (energy supplied, shortage, peak demand, etc.) "
            "for a state over a date range. "
            "state must be one of: IN-MH, IN-PB, IN-KL. "
            "metrics must be from: energy_requirement_mu, energy_supplied_mu, "
            "energy_shortage_mu, energy_shortage_pct, peak_demand_mw, "
            "peak_demand_met_mw, peak_shortage_mw, cross_source_delta_pct."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "state": {"type": "string", "description": "ISO 3166-2 state code, e.g. IN-PB"},
                "start_date": {"type": "string", "format": "date"},
                "end_date": {"type": "string", "format": "date"},
                "metrics": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "List of metric columns to return",
                },
            },
            "required": ["state", "start_date", "end_date", "metrics"],
        },
    },
    {
        "name": "get_quality_notes",
        "description": (
            "Get data quality check results and known limitations for a state/date range."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "state": {"type": "string"},
                "start_date": {"type": "string", "format": "date"},
                "end_date": {"type": "string", "format": "date"},
            },
            "required": ["state", "start_date", "end_date"],
        },
    },
    {
        "name": "compare_sources",
        "description": (
            "Compare NLDC and RLDC observations for a specific (state, date). "
            "Useful when cross_source_delta_pct is high or the user asks about data discrepancies."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "state": {"type": "string"},
                "data_date": {"type": "string", "format": "date"},
            },
            "required": ["state", "data_date"],
        },
    },
]


def _dispatch_tool(name: str, tool_input: dict, data_dir: Path) -> str:
    try:
        if name == "get_state_daily":
            inp = StateDailyInput(
                state=tool_input["state"],
                start_date=date.fromisoformat(tool_input["start_date"]),
                end_date=date.fromisoformat(tool_input["end_date"]),
                metrics=tool_input["metrics"],
            )
            result = get_state_daily(inp, data_dir)
        elif name == "get_quality_notes":
            inp2 = QualityNotesInput(
                state=tool_input["state"],
                start_date=date.fromisoformat(tool_input["start_date"]),
                end_date=date.fromisoformat(tool_input["end_date"]),
            )
            result = get_quality_notes(inp2, data_dir)
        elif name == "compare_sources":
            inp3 = CompareSourcesInput(
                state=tool_input["state"],
                data_date=date.fromisoformat(tool_input["data_date"]),
            )
            result = compare_sources(inp3, data_dir)
        else:
            result = {"error": f"Unknown tool: {name}"}
    except Exception as exc:
        result = {"error": str(exc)}
    return json.dumps(result, default=str)


def run_agent(data_dir: Path) -> None:
    """Interactive REPL loop for the power data agent."""
    client = anthropic.Anthropic()
    messages: list[dict] = []

    console.print("[bold blue]Power Data Agent[/bold blue]")
    console.print("Ask questions about Maharashtra, Punjab or Kerala electricity data (9–15 Oct 2026).")
    console.print("Type [bold]quit[/bold] to exit.\n")

    while True:
        try:
            user_input = input("You: ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if user_input.lower() in ("quit", "exit", "q"):
            break
        if not user_input:
            continue

        messages.append({"role": "user", "content": user_input})

        # Agentic loop
        while True:
            response = client.messages.create(
                model="claude-sonnet-4-6",
                max_tokens=2048,
                system=SYSTEM_PROMPT,
                tools=TOOLS,  # type: ignore[arg-type]
                messages=messages,
            )

            # Collect text and tool calls
            assistant_content: list[dict] = []
            tool_calls: list[dict] = []

            for block in response.content:
                if block.type == "text":
                    assistant_content.append({"type": "text", "text": block.text})
                elif block.type == "tool_use":
                    assistant_content.append({
                        "type": "tool_use",
                        "id": block.id,
                        "name": block.name,
                        "input": block.input,
                    })
                    tool_calls.append({"id": block.id, "name": block.name, "input": block.input})

            messages.append({"role": "assistant", "content": assistant_content})

            if response.stop_reason == "end_turn" or not tool_calls:
                # Print final text response
                for block in assistant_content:
                    if block["type"] == "text":
                        console.print(Markdown(f"**Agent:** {block['text']}"))
                break

            # Execute tool calls and feed results back
            tool_results: list[dict] = []
            for call in tool_calls:
                result_str = _dispatch_tool(call["name"], call["input"], data_dir)
                tool_results.append({
                    "type": "tool_result",
                    "tool_use_id": call["id"],
                    "content": result_str,
                })

            messages.append({"role": "user", "content": tool_results})
