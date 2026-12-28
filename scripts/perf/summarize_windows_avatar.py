"""Command-line entry point and compatibility import for 60-second avatar summaries."""

from harness.windows_summary import main, summarize

__all__ = ["main", "summarize"]


if __name__ == "__main__":
    raise SystemExit(main())
