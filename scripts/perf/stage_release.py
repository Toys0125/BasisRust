"""Stage a qualified target-native PGO export for a platform release."""
import argparse
from pathlib import Path

from server_pgo import TARGETS, stage_release_package


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='Completed native PGO run')
    parser.add_argument('--checkout', type=Path, required=True, help='Checkout used to train the binaries')
    parser.add_argument('--target', choices=TARGETS, required=True)
    parser.add_argument('--package', type=Path, required=True, help='New package directory')
    args = parser.parse_args()
    stage_release_package(args.output, args.checkout, args.target, args.package)


if __name__ == '__main__':
    main()
