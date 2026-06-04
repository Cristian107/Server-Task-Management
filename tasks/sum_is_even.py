import sys


def main() -> int:
    try:
        numbers = [int(item) for item in sys.argv[1:]]
    except ValueError:
        return 2

    return 0 if sum(numbers) % 2 == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())

