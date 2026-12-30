#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
letter-stat.py - letter frequency statistics for words of any Unicode script.

INVOCATION
    python letter-stat.py -n <n> [-s <s>] [-t <t>] [-l <lang>] <directory>

    -n <n>     word length threshold: only words LONGER than n letters are
               processed (n=3 means words of 4 or more letters). Required.
    -s <s>     number of positions from the start of the word to report
               (s1, s2, ... s<s>). Default 0.
    -t <t>     number of positions from the end of the word to report
               (t<t>, ..., t2, t1; t1 is the last letter). Default 0.
    -l <lang>  optional four-letter ISO 15924 script code, case-insensitive
               (e.g. Armn, Latn, Cyrl, Grek, Hebr; list:
               https://www.unicode.org/iso15924/iso15924-codes.html).
               Only words written in that script are analysed. Without -l,
               any uninterrupted sequence of Unicode letters is a word,
               whatever its script. Only scripts known to the Unicode
               database (and thus to the 'regex' module) can be used.
    <directory>  directory with the *.txt input files (UTF-8, not recursive).
    -h, --help   prints the option summary and exits.

    Examples:
        python letter-stat.py -n 3 -s 2 -t 1 -l armn texts
        python letter-stat.py -n 2 -s 1 -t 1 texts

    Requires Python 3 and the 'regex' module (pip install regex).

WHAT IS A WORD
    Text is first normalized to Unicode NFC. A letter is a character of
    general category Lu, Ll, Lt or Lo (modifier letters, Lm, are not
    letters), together with any combining marks (category M) that follow it;
    such a letter-with-marks counts as ONE letter. With -l, a letter must
    also belong to the given script.
    A word is a maximal uninterrupted run of letters. Tonal and
    apostrophe-like signs may occur inside (or at the edge of) the run
    without interrupting it, and they are removed immediately after the run
    is extracted, before the length and positions are calculated:
        U+055A-U+055F  Armenian apostrophe, shesht ՛, bats'akanchakan ՜,
                       comma ՝, harts'akan ՞, abbreviation mark ՟
        U+0027 ' , U+2018 ‘ , U+2019 ’ , U+02BC ʼ , U+0060 ` , U+00AD (soft hyphen)
    Any other character (space, digit, hyphen, other punctuation, a letter of
    another script when -l is used, ...) ends the word. A run with no
    letters left after the removal is not a word.
    Letters are lowercased (Ա and ա are the same letter).

WHAT IS COUNTED
    Only words with length > n are processed. For each processed word:
    - every letter adds to the letter's overall count;
    - the letter at position i from the start adds to the letter's s<i>
      count (i = 1..s);
    - the letter at position j from the end adds to the letter's t<j>
      count (j = 1..t).
    A position that does not exist in a word (only possible when s or t is
    larger than the word length) is skipped, and that word is excluded from
    the denominator of that position's percentage.

OUTPUT FILE
    <directory>/<last part of directory name>-stat.txt, e.g. texts/texts-stat.txt.
    The first line is the title row:
        letter, per, rnk, s1per, s1rnk, ..., t2per, t2rnk, t1per, t1rnk, name
    followed by one line per letter, sorted alphabetically (by Unicode code
    point of the lowercase letter):
        <letter>, <per>, <rnk>, <s1per>, <s1rnk>, ..., <t1per>, <t1rnk>, <name>
    - per:  letter's share (%) of all letters in all processed words.
    - sNper / tNper: percentage of processed words with this letter at
      position N from the start / from the end.
    - rnk, sNrnk, tNrnk: rank of the letter by the corresponding percentage:
      1 for the most frequent letter, 2 for the next one, etc. Letters with
      equal counts share a rank and the following rank is skipped
      (1, 2, 2, 4). A letter absent at a position gets the lowest rank
      (count 0) there.
    - name: Unicode name(s) of the letter (base letter and its marks joined
      by '+').
    Percentages have 3 decimals. No trailing comma. An existing stat file is
    overwritten and is never read as an input file.

CONSOLE REPORT
    For every input file:
        <file-name> <number of words processed> <percentage of processed
        words among all words of the file>
    followed by a TOTAL line. "All words" means every word found (after mark
    removal), whatever its length; with -l, only words of that script.

ERRORS
    Invalid arguments, an unknown script code, a missing directory, no *.txt
    files, a missing 'regex' module or an unreadable file stop the script
    with a message.
"""

import argparse
import os
import sys
import unicodedata
from collections import Counter

try:
    import regex
except ImportError:
    sys.exit("This script needs the 'regex' module: pip install regex")

IGNORABLE = ("\u055A\u055B\u055C\u055D\u055E\u055F"
             "\u0027\u2018\u2019\u02BC\u0060\u00AD")
LETTER_CLASS = r"[\p{Lu}\p{Ll}\p{Lt}\p{Lo}]"


def pct(a, b):
    return 100.0 * a / b if b else 0.0


def build_patterns(lang):
    letter = LETTER_CLASS
    if lang:
        letter = r"(?=" + LETTER_CLASS + r")\p{Script=" + lang + "}"
    unit = letter + r"\p{M}*"
    ign = "[" + "".join("\\u%04x" % ord(c) for c in IGNORABLE) + "]"
    word_re = regex.compile(r"(?:%s|%s)+" % (unit, ign))
    unit_re = regex.compile(unit)
    return word_re, unit_re


def rank_map(counts, letters):
    """Competition ranking (1, 2, 2, 4): higher count = better rank."""
    ordered = sorted(letters, key=lambda l: -counts.get(l, 0))
    ranks, prev, rank = {}, None, 0
    for i, l in enumerate(ordered, 1):
        c = counts.get(l, 0)
        if c != prev:
            rank, prev = i, c
        ranks[l] = rank
    return ranks


def letter_name(unit):
    return "+".join(unicodedata.name(c, "U+%04X" % ord(c)) for c in unit)


def parse_args():
    p = argparse.ArgumentParser(
        usage="letter-stat.py -n <n> [-s <s>] [-t <t>] [-l <lang>] <directory>",
        description="Letter frequency statistics for words of any Unicode script.")
    p.add_argument("-n", type=int, required=True,
                   help="process words longer than N letters")
    p.add_argument("-s", type=int, default=0,
                   help="number of positions from the start of the word")
    p.add_argument("-t", type=int, default=0,
                   help="number of positions from the end of the word")
    p.add_argument("-l", dest="lang", default=None,
                   help="four-letter ISO 15924 script code, e.g. Armn, Latn, Cyrl")
    p.add_argument("directory", help="directory with *.txt files")
    a = p.parse_args()
    if a.n < 0 or a.s < 0 or a.t < 0:
        p.error("-n, -s and -t must be non-negative integers")
    if a.lang is not None:
        if not (len(a.lang) == 4 and a.lang.isalpha() and a.lang.isascii()):
            p.error("-l must be a four-letter ISO 15924 script code, e.g. Armn")
        a.lang = a.lang.capitalize()
        try:
            regex.compile(r"\p{Script=%s}" % a.lang)
        except regex.error:
            p.error(f"unknown or unsupported script code: {a.lang}")
    return a


def main():
    a = parse_args()
    if not os.path.isdir(a.directory):
        sys.exit(f"Directory not found: {a.directory}")
    word_re, unit_re = build_patterns(a.lang)
    ign_table = {ord(c): None for c in IGNORABLE}

    name = os.path.basename(os.path.normpath(a.directory)) or "root"
    out_name = f"{name}-stat.txt"
    out_path = os.path.join(a.directory, out_name)
    files = sorted(f for f in os.listdir(a.directory)
                   if f.lower().endswith(".txt") and f != out_name
                   and os.path.isfile(os.path.join(a.directory, f)))
    if not files:
        sys.exit(f"No *.txt files found in {a.directory}")

    overall = Counter()
    head = [Counter() for _ in range(a.s)]
    tail = [Counter() for _ in range(a.t)]
    head_den = [0] * a.s
    tail_den = [0] * a.t
    total_letters = 0
    grand_all = grand_ok = 0
    report = []

    for fn in files:
        try:
            with open(os.path.join(a.directory, fn), "r", encoding="utf-8-sig") as f:
                text = unicodedata.normalize("NFC", f.read())
        except (OSError, UnicodeDecodeError) as e:
            sys.exit(f"Cannot read {fn}: {e}")
        all_words = ok = 0
        for run in word_re.findall(text):
            cleaned = run.translate(ign_table).lower()
            letters = unit_re.findall(cleaned)
            if not letters:
                continue
            all_words += 1
            L = len(letters)
            if L <= a.n:
                continue
            ok += 1
            overall.update(letters)
            total_letters += L
            for i in range(min(a.s, L)):
                head[i][letters[i]] += 1
                head_den[i] += 1
            for j in range(min(a.t, L)):
                tail[j][letters[L - 1 - j]] += 1
                tail_den[j] += 1
        grand_all += all_words
        grand_ok += ok
        report.append(f"{fn} {ok} {pct(ok, all_words):.2f}%")

    alphabet = sorted(overall)
    r_over = rank_map(overall, alphabet)
    r_head = [rank_map(c, alphabet) for c in head]
    r_tail = [rank_map(c, alphabet) for c in tail]

    title = ["letter", "per", "rnk"]
    for i in range(1, a.s + 1):
        title += [f"s{i}per", f"s{i}rnk"]
    for j in range(a.t, 0, -1):
        title += [f"t{j}per", f"t{j}rnk"]
    title.append("name")
    lines = [", ".join(title)]

    for ch in alphabet:
        cols = [ch, f"{pct(overall[ch], total_letters):.3f}", str(r_over[ch])]
        for i in range(a.s):
            cols += [f"{pct(head[i][ch], head_den[i]):.3f}", str(r_head[i][ch])]
        for j in range(a.t - 1, -1, -1):
            cols += [f"{pct(tail[j][ch], tail_den[j]):.3f}", str(r_tail[j][ch])]
        cols.append(letter_name(ch))
        lines.append(", ".join(cols))

    with open(out_path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")

    print("\n".join(report))
    print(f"TOTAL {grand_ok} {pct(grand_ok, grand_all):.2f}%")
    print(f"Statistics written to {out_path}")


if __name__ == "__main__":
    main()