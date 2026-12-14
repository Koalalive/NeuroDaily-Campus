"""Read one portable profile from stdin inside the offline validator."""

import json
import sys


def main():
    sys.path.insert(0, "/checks")
    from profile_rules import validate_document

    document = json.load(sys.stdin)
    errors, warnings = validate_document(document)
    if sys.argv[1] == "scholar" and not errors:
        from scholar_rules import validate

        scholar_errors, scholar_warnings = validate(document)
        errors.extend(scholar_errors)
        warnings.extend(scholar_warnings)
    print(json.dumps({
        "errors": [str(message)[:300] for message in errors[:12]],
        "warnings": [str(message)[:300] for message in warnings[:12]],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
