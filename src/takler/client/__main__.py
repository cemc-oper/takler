"""Run the installed CLI and retain the importable Typer application."""

if __name__ == "__main__":
    from takler.client._console import main

    main()
else:
    from takler.client.cli import app as app
