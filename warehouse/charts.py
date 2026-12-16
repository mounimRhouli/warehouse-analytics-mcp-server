"""Generate charts exclusively from catalog queries and typed dates."""

from html import escape

from .metrics import MAX_ROWS, Series, metric_sql


def render(result: Series, fmt: str) -> str:
    sql = metric_sql(result.metric, result.granularity) + f" limit {MAX_ROWS + 1}"
    dates = [d.isoformat() for d in (result.start_date, result.end_date)]
    title = result.metric.replace("_", " ").title() + " (" + result.unit + ")"
    if fmt == "sql_query":
        return sql.replace("$1", f"DATE '{dates[0]}'").replace("$2", f"DATE '{dates[1]}'") + ";"
    if fmt == "plotly_python":
        return f"""import asyncio
import os
from datetime import date

import asyncpg
import plotly.graph_objects as go


async def build_figure():
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=10, command_timeout=10,
                                 server_settings={{"default_transaction_read_only":"on","timezone":"UTC"}})
    try:
        rows = await conn.fetch({sql!r}, date.fromisoformat({dates[0]!r}), date.fromisoformat({dates[1]!r}))
    finally:
        await conn.close()
    if len(rows) > {MAX_ROWS}:
        raise ValueError("Result limit exceeded")
    traces = {{}}
    for row in rows:
        label = row.get("feature_name", {result.metric!r})
        x, y = traces.setdefault(label, ([], []))
        x.append(row["period"])
        y.append(float(row["value"]) if row["value"] is not None else None)
    figure = go.Figure()
    for label, (x, y) in traces.items():
        figure.add_scatter(x=x, y=y, name=label, mode="lines+markers")
    figure.update_layout(title={title!r}, yaxis_title={result.unit!r})
    return figure


if __name__ == "__main__":
    asyncio.run(build_figure()).show()
"""
    maximum = max((p.value for p in result.data if p.value is not None), default=1) or 1
    rows = []
    for p in result.data:
        value = str(p.value) if p.value is not None else "—"
        bar = (
            "" if p.value is None else f'<meter min="0" max="{maximum}" value="{p.value}"></meter>'
        )
        rows.append(
            f"<tr><td>{p.period}</td><td>{escape(p.feature_name or '')}</td><td>{value}</td><td>{bar}</td></tr>"
        )
    return (
        f'<!doctype html><html lang="en"><meta charset="utf-8"><title>{escape(title)}</title>'
        f"<h1>{escape(title)}</h1><p>{dates[0]} to {dates[1]} UTC · {result.provenance.quality}</p>"
        "<table><thead><tr><th>Date</th><th>Feature</th><th>Value</th><th>Relative value</th></tr></thead>"
        "<tbody>" + "".join(rows) + "</tbody></table></html>"
    )
