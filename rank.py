#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
rank.py - assign frequency ranks to words from frequency-list text files.

COMMAND LINE
    python rank.py <source_directory>

    Reads every *.txt file in <source_directory> (not recursive), reads
    ./rank.cfg from the current directory, and writes ./ranked.txt to the
    current directory (overwritten if it exists). All files are UTF-8
    (a leading BOM is tolerated).

INPUT FILE FORMAT (*.txt)
    One entry per line:
        <word> <frequency>[,optional trailer]
    <word> and <frequency> are separated by whitespace; <frequency> is a
    non-negative integer. Everything from the first comma after the frequency
    is an optional trailer and is ignored.
    Example:   արտաքին 194463,NOUN,կերպարանք, տեսք
    Blank lines are skipped silently and are not errors.

OUTPUT FILE FORMAT (ranked.txt)
    One entry per line:   <word> <rank>
    Sorted by rank (ascending), then frequency (descending), then word.

RANK.CFG FORMAT
    One range per line:   [n:m] <rank>
    n, m, rank are integers 0..infinity. m may be written as ∞ (or "inf").
    A word with frequency f gets <rank> when n < f < m (both bounds
    exclusive). Spaces inside the brackets are ignored; at least one space
    (or tab) must separate "]" and <rank>. Blank lines and lines starting
    with '#' are ignored.
    Example:
        [0:25001] 4
        [25000:50001] 3
        [50000:100001] 2
        [100000:∞] 1
    Ranges are tested in file order and the first match wins. Because the
    bounds are exclusive, a frequency matching no range (e.g. 100001 in the
    example above, or 0) is "unranked": it is not written to the output and
    is counted separately.

PROCESSING
    1. rank.cfg is read and validated.
    2. Every *.txt file in the source directory is read (sorted by name).
       For each valid line, the rank is looked up from the frequency.
    3. The results of all files are merged into one table. If the same word
       occurs more than once (in one file or in several), the occurrence with
       the highest frequency is kept, so each word appears once in the output.
    4. ranked.txt is written.

REPORT (printed to standard output)
    For every rank listed in rank.cfg (in order of first appearance):
        <rank> <word count> <percentage of total successfully processed words>
    Then:
        <total successfully processed word count> <percentage of successfully processed words>
    "Successfully processed" = words that were parsed and received a rank.
    The last percentage is relative to all correctly parsed words
    (ranked + unranked). Unranked words are reported on a separate line
    when there are any.

ERROR HANDLING
    a. rank.cfg errors are reported in plain language with the line number,
       all of them at once, and processing stops (no output is written).
       Checked: bad range syntax, n not smaller than m, bad rank value.
    b. Input format errors: a line is incorrect if <word> and <frequency>
       cannot be extracted. For each source file with at least one such
       line, the count and comma-separated line numbers are reported.
       Files with zero errors are not mentioned. Bad lines are skipped.
    Missing directory, missing rank.cfg or unreadable files stop the script
    with a message.
"""

import os
import re
import sys

CFG_NAME = "rank.cfg"
OUT_NAME = "ranked.txt"
INF = float("inf")

RANGE_RE = re.compile(r"^\s*\[\s*(\d+)\s*:\s*(\d+|∞|inf)\s*\]\s*(.*)$", re.IGNORECASE)
LINE_RE = re.compile(r"^(\S+)\s+(\d+)\s*(?:,.*)?$")


def read_lines(path):
    with open(path, "r", encoding="utf-8-sig") as f:
        return f.read().splitlines()


def load_config(path):
    """Return list of (n, m, rank) or exit after reporting errors."""
    ranges, errors = [], []
    for num, raw in enumerate(read_lines(path), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        mt = RANGE_RE.match(line)
        if not mt:
            errors.append(
                f"Range format is incorrect in line {num}. A range is a sequence "
                f"of '[' <integer> ':' <integer> ']' (the second integer may be ∞); "
                f"spaces between these components are ignored.")
            continue
        n = int(mt.group(1))
        m = INF if mt.group(2).lower() in ("∞", "inf") else int(mt.group(2))
        tail = mt.group(3)
        if not re.fullmatch(r"\d+", tail) or not raw.split("]", 1)[1][:1].isspace():
            errors.append(
                f"Rank is incorrect in line {num}. The range must be followed by "
                f"a space and a non-negative integer rank.")
            continue
        if n >= m:
            errors.append(
                f"Range in line {num} is empty: the first number ({n}) must be "
                f"less than the second.")
            continue
        ranges.append((n, m, int(tail)))
    if not errors and not ranges:
        errors.append("rank.cfg contains no ranges.")
    if errors:
        for e in errors:
            print(f"{CFG_NAME}: {e}")
        print("Processing stopped because of rank.cfg errors.")
        sys.exit(1)
    return ranges


def find_rank(freq, ranges):
    for n, m, r in ranges:
        if n < freq < m:
            return r
    return None


def main():
    if len(sys.argv) != 2:
        print("Usage: python rank.py <source_directory>")
        sys.exit(2)
    src = sys.argv[1]
    if not os.path.isdir(src):
        print(f"Source directory not found: {src}")
        sys.exit(2)
    if not os.path.isfile(CFG_NAME):
        print(f"{CFG_NAME} not found in the current directory.")
        sys.exit(2)

    ranges = load_config(CFG_NAME)
    rank_order = []
    for _, _, r in ranges:
        if r not in rank_order:
            rank_order.append(r)

    files = sorted(f for f in os.listdir(src)
                   if f.lower().endswith(".txt")
                   and os.path.isfile(os.path.join(src, f)))
    if not files:
        print(f"No *.txt files found in {src}")
        sys.exit(2)

    table = {}      # word -> (freq, rank)
    unranked = {}   # word -> freq (highest seen)
    file_errors = []

    for name in files:
        try:
            lines = read_lines(os.path.join(src, name))
        except (OSError, UnicodeDecodeError) as e:
            print(f"Cannot read {name}: {e}")
            sys.exit(2)
        bad = []
        for num, raw in enumerate(lines, 1):
            line = raw.strip()
            if not line:
                continue
            mt = LINE_RE.match(line)
            if not mt:
                bad.append(num)
                continue
            word, freq = mt.group(1), int(mt.group(2))
            rank = find_rank(freq, ranges)
            if rank is None:
                if freq > unranked.get(word, -1):
                    unranked[word] = freq
                continue
            if word not in table or freq > table[word][0]:
                table[word] = (freq, rank)
        if bad:
            file_errors.append((name, bad))

    for w in list(unranked):
        if w in table:
            del unranked[w]

    with open(OUT_NAME, "w", encoding="utf-8", newline="\n") as out:
        for w, (f, r) in sorted(table.items(), key=lambda kv: (kv[1][1], -kv[1][0], kv[0])):
            out.write(f"{w} {r}\n")

    if file_errors:
        print("Format errors:")
        for name, bad in file_errors:
            print(f"{name}: {len(bad)} format error(s) in line(s) {','.join(map(str, bad))}")
        print()

    total = len(table)
    counts = {r: 0 for r in rank_order}
    for _, r in table.values():
        counts[r] += 1
    for r in rank_order:
        pct = 100.0 * counts[r] / total if total else 0.0
        print(f"{r} {counts[r]} {pct:.2f}%")
    all_ok = total + len(unranked)
    pct = 100.0 * total / all_ok if all_ok else 0.0
    print(f"{total} {pct:.2f}%")
    if unranked:
        print(f"{len(unranked)} word(s) matched no range in {CFG_NAME} and were not written.")


if __name__ == "__main__":
    main()
