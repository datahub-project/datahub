"""New optional `datahub check --explain` reporting flag (docs-impact probe)."""

import click

@click.command("explain")
@click.option("--explain", is_flag=True, default=False, help="Print an explanation of the check.")
def explain(explain: bool) -> None:
    """Print a short explanation of the check result."""
    click.echo("explain: " + str(explain))
