import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell
def _():
    import altair as alt
    import marimo as mo
    import pandas as pd
    from db_access import DEFAULT_DB, contract_slice, coverage, preview, select_query, tables

    path = mo.cli_args().get("db", str(DEFAULT_DB))
    table_names = tables(path)
    return alt, contract_slice, coverage, mo, path, pd, preview, select_query, table_names


@app.cell
def _(mo, path, table_names):
    mo.vstack([
        mo.md("# SQLite Explorer"),
        mo.md("Local, read-only SQLite analysis. Change the database using the launcher's `-Db` option."),
        mo.md(f"Database: `{path}` · **{len(table_names)} tables and views**"),
    ])
    return


@app.cell
def _(mo, table_names):
    table = mo.ui.dropdown(table_names, value="standards" if "standards" in table_names else next(iter(table_names), None), label="Table or view")
    row_limit = mo.ui.dropdown({"50 rows": 50, "100 rows": 100, "500 rows": 500}, value="100 rows", label="Preview size")
    mo.vstack([mo.md("## Tables and columns"), mo.hstack([table, row_limit])])
    return row_limit, table


@app.cell
def _(mo, path, preview, row_limit, table):
    if table.value is None:
        preview_panel = mo.md("No tables or views in this file.")
    else:
        try:
            schema_frame, rows_frame = preview(path, table.value, row_limit.value)
            preview_panel = mo.vstack([
                mo.ui.table(schema_frame, selection=None),
                mo.md("**Row preview** (limited; not a representative sample)"),
                mo.ui.table(rows_frame, selection=None),
            ])
        except Exception as exc:
            preview_panel = mo.callout(str(exc), kind="danger")
    preview_panel
    return


@app.cell
def _(mo):
    sql_form = mo.ui.text_area(value="SELECT name, type FROM sqlite_schema ORDER BY name", rows=4, label="SQLite SELECT").form(submit_button_label="Run query")
    mo.vstack([mo.md("## Read-only SQL"), mo.md("One query at a time. Displays up to 1,000 rows with a query timeout. Use SQL aggregates for whole-slice statistics."), sql_form])
    return (sql_form,)


@app.cell
def _(mo, path, select_query, sql_form):
    if not sql_form.value:
        query_panel = mo.md("Submit a SELECT to see results.")
    else:
        try:
            sql_frame, truncated = select_query(path, sql_form.value)
            query_panel = mo.vstack([
                mo.md("Showing up to the first 1,000 rows." if truncated else f"Returned {len(sql_frame):,} rows."),
                mo.ui.table(sql_frame, selection=None),
            ])
        except Exception as exc:
            query_panel = mo.callout(str(exc), kind="danger")
    query_panel
    return


@app.cell
def _(coverage, mo, path, table_names):
    pilot = {"local_windows", "local_certified_observations", "standards"}.issubset(table_names)
    if pilot:
        windows = coverage(path)
        day_filter = mo.ui.dropdown(["All dates", *sorted(windows["day"].unique())], value="All dates", label="Collection date")
        coverage_panel = mo.vstack([
            mo.md("## G2B pilot coverage"),
            mo.md("Completed and incomplete collection windows are listed separately by status. This pilot is not a representative market sample."),
            mo.ui.table(windows, selection=None),
            mo.md("## Completed contract windows"),
            day_filter,
        ])
    else:
        day_filter = None
        coverage_panel = mo.md("This database does not expose the G2B pilot schema; generic exploration above remains available.")
    coverage_panel
    return day_filter, pilot


@app.cell
def _(contract_slice, day_filter, mo, path, pilot):
    if pilot:
        day_contracts = contract_slice(path, day=day_filter.value)
        category_filter = mo.ui.dropdown(["All categories", *sorted(day_contracts["business"].dropna().unique())], value="All categories", label="Business category")
    else:
        day_contracts, category_filter = None, None
    category_filter
    return category_filter, day_contracts


@app.cell
def _(alt, category_filter, day_contracts, mo, pd, pilot):
    if pilot:
        filtered = day_contracts
        if category_filter.value != "All categories":
            filtered = filtered[filtered["business"] == category_filter.value]
        counts = filtered.groupby("business", dropna=False).size().reset_index(name="rows")
        numeric = pd.to_numeric(filtered["amount"], errors="coerce")
        stats = pd.DataFrame({"observations": [len(filtered)], "distinct_source_versions": [filtered["src"].nunique()], "nonempty_unified_numbers": [filtered["unified_no"].replace("", None).nunique()], "numeric_amounts": [int(numeric.notna().sum())], "median_reported_amount": [numeric.median()]})
        contract_panel = mo.vstack([
            mo.md(f"Showing **{len(filtered):,} source observations**. Source observations are not unique contracts. The amount is a raw reported value; currencies are not harmonized. The chart counts observations, not contract value."),
            mo.ui.table(stats, selection=None),
            alt.Chart(counts).mark_bar().encode(x=alt.X("business:N", title="Business category"), y=alt.Y("rows:Q", title="Source observations"), tooltip=["business", "rows"]),
            mo.md("**Preview (up to 100 of the filtered observations)**"),
            mo.ui.table(filtered.head(100), selection=None),
        ])
    else:
        contract_panel = mo.md("")
    contract_panel
    return


if __name__ == "__main__":
    app.run()
