import sys


def main() -> int:
    if len(sys.argv) < 2:
        return 0

    try:
        code = int(sys.argv[1])
    except ValueError:
        return 2

    return max(0, min(code, 255))


if __name__ == "__main__":
    raise SystemExit(main())

