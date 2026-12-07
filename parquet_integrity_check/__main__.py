import sys

from .cli import main


def main_cli() -> int:
    """Console-script entry point: run main on the process arguments."""
    return main(sys.argv[1:])


if __name__ == "__main__":
    sys.exit(main_cli())
