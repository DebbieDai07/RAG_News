
import json, sys

REQUIRED_KEYS = {"bill_id", "bill_title", "sponsor_bioguide_id", "bill_committee_ids", "article_content"}

def main(path):
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert isinstance(data, list), "Output must be a JSON array"
    for i, item in enumerate(data, 1):
        missing = REQUIRED_KEYS - set(item.keys())
        if missing:
            raise AssertionError(f"Item {i} missing keys: {missing}")
        assert isinstance(item["bill_committee_ids"], list), "bill_committee_ids must be a list"
        assert isinstance(item["article_content"], str) and item["article_content"].strip(), "article_content must be non-empty"
    print(f"OK: {len(data)} articles valid")

if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "output/articles.json"
    main(path)
