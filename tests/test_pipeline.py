import csv
import io
import itertools
import sys
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pipeline import count_pairs, normalize_skills, pairs_csv, read_pairs


class PairTests(unittest.TestCase):
    def test_hw3_normalization(self):
        self.assertEqual(normalize_skills(" Java;JAVA; SQL ; ;Straße;STRASSE"), ["java", "sql", "strasse"])

    def test_csv_partitions_preserve_multiline_records(self):
        rows = [{"key_skills": "Java;SQL;SQL", "description": 'First\nline, "quoted"'},
                {"key_skills": "Git;Java", "description": "text"},
                {"key_skills": "", "description": "empty"},
                {"key_skills": "Java;SQL;Git", "description": "more\r\nlines"}]
        combined = Counter()
        row_count = 0
        for part in (rows[::2], rows[1::2]):
            stream = io.StringIO(newline="")
            writer = csv.DictWriter(stream, fieldnames=["key_skills", "description"])
            writer.writeheader()
            writer.writerows(part)
            counter, total, _ = count_pairs(csv.DictReader(io.StringIO(stream.getvalue(), newline="")))
            combined.update(read_pairs(pairs_csv(counter)))
            row_count += total
        full, total, skilled = count_pairs(rows)
        self.assertEqual(combined, full)
        self.assertEqual(row_count, total)
        self.assertEqual(skilled, 3)
        self.assertEqual(full[("java", "sql")], 2)

    def test_ties_are_lexicographic(self):
        self.assertEqual(list(read_pairs(pairs_csv(Counter({("b", "c"): 2, ("a", "b"): 2})))),
                         [("a", "b"), ("b", "c")])


if __name__ == "__main__":
    unittest.main()
