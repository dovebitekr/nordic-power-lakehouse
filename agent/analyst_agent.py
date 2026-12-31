"""
Read-only Finland power & carbon analyst agent built with the official google-genai SDK.
Uses an explicit tool-calling loop with self-correction, step limits, and full SQL audit tracing.
"""
from contextlib import contextmanager
import os
from pathlib import Path
import re
import socket
import sys
import threading
import time
from dotenv import load_dotenv
from google import genai
from google.genai import errors as genai_errors
from google.genai import types

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from agent.duckdb_tools import (
    compare_wind_regimes,
    get_schema,
    run_readonly_sql,
)

load_dotenv(BASE_DIR / ".env")

MODEL_NAME = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
MAX_STEPS = 6

SYSTEM_INSTRUCTION = """You are a careful Finland power grid and carbon data analyst.
You have read-only access to local DuckDB tools covering Finland (FI) 15-minute electricity generation,
day-ahead spot prices, and weather data (Nov 1, 2025 to Jan 30, 2026).

Rules:
- Never guess or invent numbers. Every number in your final answer must come from a tool call result.
- For wind drought or low-wind vs high-wind comparisons, use compare_wind_regimes(start_date, end_date).
- For any other data question, call get_schema() first if you have not checked the schema yet, then run_readonly_sql(query).
- Never put SQL comments (-- or /*) inside queries.
- If a power plant returns 0 rows in vw_unit_generation_360, check dim_power_unit once to see if it is retired (is_active = FALSE) or absent, then answer immediately without repeating queries.
- If a requested date falls outside the dataset range (Nov 1, 2025 to Jan 30, 2026), state clearly that the data is not available and do not invent figures.
- If a tool returns ok=False, read the error message, fix your arguments or SQL, and retry.
- Keep answers concise, clear, and grounded. Include units (MWh, EUR/MWh, gCO2/kWh, m/s, tonnes) next to numbers.
- Respond in the same language as the user's question.
"""

TOOL_FUNCTIONS = [get_schema, run_readonly_sql, compare_wind_regimes]
TOOL_REGISTRY = {fn.__name__: fn for fn in TOOL_FUNCTIONS}


def _execute_tool(name: str, args: dict) -> dict:
    """Safely invoke a registered tool by name and always return a JSON-serialisable dict."""
    fn = TOOL_REGISTRY.get(name)
    if fn is None:
        return {"ok": False, "error": f"Unknown tool: {name}"}
    try:
        return fn(**(args or {}))
    except Exception as exc:
        return {"ok": False, "error": f"Tool execution error: {exc}"}


_ORIG_GETADDRINFO = socket.getaddrinfo
_GETADDRINFO_LOCK = threading.Lock()
_GETADDRINFO_DEPTH = 0


def _ipv4_preferred_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    """Prefer IPv4 when family is unspecified to avoid 50s IPv6 connect timeouts."""
    if family == socket.AF_UNSPEC:
        family = socket.AF_INET
    return _ORIG_GETADDRINFO(host, port, family, type, proto, flags)


@contextmanager
def _prefer_ipv4():
    """Temporarily prefer IPv4 DNS resolution and always restore socket.getaddrinfo on exit."""
    global _GETADDRINFO_DEPTH
    with _GETADDRINFO_LOCK:
        if _GETADDRINFO_DEPTH == 0:
            socket.getaddrinfo = _ipv4_preferred_getaddrinfo
        _GETADDRINFO_DEPTH += 1
    try:
        yield
    finally:
        with _GETADDRINFO_LOCK:
            _GETADDRINFO_DEPTH -= 1
            if _GETADDRINFO_DEPTH == 0:
                socket.getaddrinfo = _ORIG_GETADDRINFO


def _generate_with_retry(client, model: str, contents, config, max_retries: int = 3):
    """Call Gemini generate_content with automatic wait-and-retry on HTTP 429/503 transient errors."""
    for attempt in range(1, max_retries + 1):
        try:
            return client.models.generate_content(
                model=model,
                contents=contents,
                config=config,
            )
        except (genai_errors.ClientError, genai_errors.ServerError) as exc:
            if exc.code not in (429, 500, 503) or attempt == max_retries:
                raise
            match = re.search(r"retry in (\d+(?:\.\d+)?)s", str(exc), re.IGNORECASE)
            wait_s = min(65.0, float(match.group(1)) + 2.0) if match else 10.0 * attempt
            time.sleep(wait_s)


def ask_agent(question: str, verbose: bool = True, max_steps: int = MAX_STEPS) -> dict:
    """Run an explicit ReAct tool-calling loop to answer a question grounded in DuckDB."""
    api_key = os.getenv("GEMINI_API_KEY")
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is not set in .env or environment variables.")

    with _prefer_ipv4():
        client = genai.Client(api_key=api_key)

        config = types.GenerateContentConfig(
            system_instruction=SYSTEM_INSTRUCTION,
            tools=TOOL_FUNCTIONS,
            # Disable hidden auto-calling so our loop explicitly controls step limits and audit logs
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
            temperature=0.0,
        )

        if verbose:
            print(f"Question: {question}", flush=True)
            print(f"Model: {MODEL_NAME} (loading DuckDB + waiting for response...)", flush=True)

        messages: list[types.Content] = [
            types.Content(role="user", parts=[types.Part.from_text(text=question)])
        ]
        tool_trace: list[dict] = []

        for step in range(1, max_steps + 1):
            response = _generate_with_retry(
                client=client,
                model=MODEL_NAME,
                contents=messages,
                config=config,
            )

            # Guard against safety-blocked or empty responses before indexing candidates[0]
            candidates = response.candidates or []
            if not candidates or candidates[0].content is None:
                feedback = getattr(response, "prompt_feedback", None)
                reason = getattr(feedback, "block_reason", None)
                msg = (
                    f"Model returned no content (blocked: {reason})."
                    if reason
                    else "Model returned an empty response."
                )
                return {
                    "answer": msg,
                    "tool_calls": tool_trace,
                    "steps": step,
                }

            # Preserve the model's exact Content (including function_call parts) in history
            model_content = candidates[0].content
            messages.append(model_content)

            function_calls = response.function_calls
            if not function_calls:
                return {
                    "answer": response.text or "",
                    "tool_calls": tool_trace,
                    "steps": step,
                }

            tool_response_parts: list[types.Part] = []
            for fc in function_calls:
                args = dict(fc.args) if fc.args else {}
                if verbose:
                    print(f"[Step {step}] Calling tool: {fc.name}({args})", flush=True)

                result = _execute_tool(fc.name, args)

                if verbose:
                    status = "OK" if result.get("ok") else f"ERROR: {result.get('error')}"
                    print(f"[Step {step}] Tool result: {status}", flush=True)

                tool_trace.append({
                    "step": step,
                    "tool": fc.name,
                    "args": args,
                    "ok": bool(result.get("ok")),
                    "error": result.get("error"),
                    "result": result,
                })

                tool_response_parts.append(
                    types.Part.from_function_response(name=fc.name, response=result)
                )

            messages.append(types.Content(role="user", parts=tool_response_parts))

        return {
            "answer": f"Stopped after reaching max_steps ({max_steps}) without a final answer.",
            "tool_calls": tool_trace,
            "steps": max_steps,
        }


def main() -> None:
    if len(sys.argv) < 2:
        print('Usage: python agent/analyst_agent.py "Your question about Finland power data"')
        sys.exit(1)

    question = " ".join(sys.argv[1:])
    result = ask_agent(question, verbose=True)

    print("\n=== FINAL ANSWER ===")
    print(result["answer"])
    print(f"\n=== AUDIT TRACE ({len(result['tool_calls'])} tool calls in {result['steps']} steps) ===")
    for call in result["tool_calls"]:
        print(f"- Step {call['step']}: {call['tool']} | ok={call['ok']}")
        if "query" in call["args"]:
            print(f"  SQL: {call['args']['query']}")


if __name__ == "__main__":
    main()
