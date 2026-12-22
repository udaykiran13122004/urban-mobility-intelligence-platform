import argparse
import re

from pathlib import Path


def verify_log(path, minimum_tests):

    content = Path(path).read_text()

    matches = re.findall(
        r"^Ran (\d+) tests? in ([\d.]+)s",
        content,
        re.MULTILINE
    )

    if len(matches) != 1:

        raise RuntimeError("Missing or ambiguous test summary")

    count, duration = matches[0]

    if int(count) < minimum_tests:

        raise RuntimeError(
            f"Expected at least {minimum_tests} tests, got {count}"
        )

    if not re.search(
        r"^OK[ \t\r]*$", content, re.MULTILINE
    ):

        raise RuntimeError(
            "Test suite failed or contains skipped tests"
        )

    print("Tests passed:", count)
    print("Duration:", duration, "seconds")
    print("CI TEST RESULT VALIDATION: PASSED")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("log")
    parser.add_argument("minimum_tests", type=int)

    args = parser.parse_args()

    verify_log(args.log, args.minimum_tests)


if __name__ == "__main__":
    main()
