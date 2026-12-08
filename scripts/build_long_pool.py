#!/usr/bin/env python3
"""Build the curated + long-word candidate pools for the scout.

usage: python3 -I scripts/build_long_pool.py SOURCE_DIR OUT_DIR

SOURCE_DIR: <lang>_50k.txt frequency lists (hermitdave/FrequencyWords, 2018) for
en de es fr it pt tr ru id.

Writes:
  OUT_DIR/pool-curated.txt    lists/curated.txt sections (else lists/curated.example.txt) + combos (catlover, gamergirl...)
  OUT_DIR/pool-long.txt       en_long: English 7-11 letters (top 50k by frequency)
                              lang_long_<xx>: other languages, 7-10 letters (top 20k)
  OUT_DIR/pool-meta-long.tsv  name, category, frequency rank (rank uses cur_* categories
                              to override whatever pool a name was first classified in)
"""
import os
import re
import sys
import unicodedata

SRC, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)
VALID = re.compile(r"[a-z][a-z0-9_]{3,30}[a-z0-9]")

RU = dict(zip("абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
              ["a", "b", "v", "g", "d", "e", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s",
               "t", "u", "f", "kh", "ts", "ch", "sh", "shch", "", "y", "", "e", "yu", "ya"]))


def valid(w):
    return VALID.fullmatch(w) and "__" not in w


def deaccent(w):
    w = w.replace("ß", "ss").replace("ı", "i").replace("ø", "o").replace("æ", "ae").replace("œ", "oe")
    return "".join(c for c in unicodedata.normalize("NFKD", w) if not unicodedata.combining(c))


def freq(lang, top):
    conv = (lambda w: "".join(RU.get(c, "?") for c in w)) if lang == "ru" else deaccent
    rank = 0
    for line in open(f"{SRC}/{lang}_50k.txt", encoding="utf-8"):
        parts = line.split()
        if not parts:
            continue
        rank += 1
        if rank > top:
            break
        w = conv(parts[0].lower())
        if re.fullmatch(r"[a-z]+", w):
            yield w, rank


en_rank = {w: r for w, r in freq("en", 50000)}
meta, pools = {}, {}


def add(pool, cat, w, rank=0):
    w = w.strip().lower()
    if not valid(w) or w in meta:
        return
    meta[w] = (cat, rank or en_rank.get(w, 0))
    pools.setdefault(pool, []).append((cat, w))


# 1. Hand-curated sections.
cat = None
curated = "lists/curated.txt" if os.path.exists("lists/curated.txt") else "lists/curated.example.txt"
for line in open(curated, encoding="utf-8"):
    line = line.split("#", 1)[0].strip()
    if not line:
        continue
    if line.startswith("["):
        cat = line.strip("[]")
        continue
    for w in line.split():
        add("curated", cat, w)

# 2. Combos people actually use as handles.
PRE = "cat dog night book coffee tea wine music movie film game anime art travel plant beach gym pizza " \
      "sushi moon star sun dream love sad dark soft pink black gold crypto tech code meme food fit".split()
SUF = "person lover lovers addict fan fans girl boy queen king life club world daily vibes mood gang " \
      "squad zone land hub news".split()
for p in PRE:
    for s in SUF:
        add("curated", "cur_combo", p + s)

# 2b. Fan-made variants of club names (the official ones are often reserved):
# underscore splits at real word boundaries (liver_pool, man_utd, real_madrid) and fan
# suffixes (liverpoolfans, chelsea_army). Never "official": that would claim to be the club.
CLUB_TOKENS = set("""man manchester united utd city real madrid barca fc cf ac as ss inter milan roma
bayern munich muenchen borussia dortmund liver pool west ham aston villa crystal palace atletico
athletic club paris saint germain boca juniors river plate red devils star zvezda sporting olympique
leeds newcastle hamburger werder bremen eintracht frankfurt union berlin st pauli lazio napoli
juve torino genoa sevilla valencia betis celtic rangers ajax porto benfica galatasaray fener
esteghlal persepolis perspolis tractor sepahan forza halla hala viva visca mia san""".split())
FAN = "fans fan nation army family news daily hq world ultras forever tv lovers".split()
clubs = [w for w, (c, _) in list(meta.items()) if c == "cur_club"]


def word(t):
    return t in CLUB_TOKENS or (len(t) >= 3 and en_rank.get(t, 10**9) <= 20000)


for name in clubs:
    for i in range(2, len(name) - 1):
        a, b = name[:i], name[i:]
        if word(a) and word(b):
            add("curated", "cur_clubfan", a + "_" + b)
    for f in FAN:
        if "_" not in name:  # real_madridfans looks wrong; real_madrid_fans is fine
            add("curated", "cur_clubfan", name + f)
        add("curated", "cur_clubfan", name + "_" + f)
for v in "man_utd man_united man_city real_madrid ac_milan inter_milan as_roma ss_lazio fc_barcelona " \
         "fc_bayern bayern_munich borussia_dortmund paris_sg psg_fans fc_porto sl_benfica boca_juniors " \
         "river_plate red_devils the_reds the_blues the_gunners liver_pool la_liga premier_league " \
         "serie_a champions_league ucl_fans worldcup world_cup team_melli teammelli".split():
    add("curated", "cur_clubfan", v)

# 3. Long common words: English 7-11 letters, other languages 7-10.
for w, r in freq("en", 50000):
    if 7 <= len(w) <= 11:
        add("long", "en_long", w, r)
for lang in "de es fr it pt tr ru id".split():
    for w, r in freq(lang, 20000):
        if 7 <= len(w) <= 10:
            add("long", f"lang_long_{lang}", w, r)

for pool, rows in pools.items():
    with open(f"{OUT}/pool-{pool}.txt", "w") as f:
        f.write("# generated by scripts/build_long_pool.py\n")
        last = None
        for c, w in rows:
            if c != last:
                f.write(f"[{c}]\n")
                last = c
            f.write(w + "\n")
with open(f"{OUT}/pool-meta-long.tsv", "w") as f:
    f.write("# name\tcategory\trank\n")
    for w, (c, r) in meta.items():
        f.write(f"{w}\t{c}\t{r}\n")

counts = {}
for c, r in meta.values():
    counts[c] = counts.get(c, 0) + 1
for c in sorted(counts, key=lambda c: (not c.startswith("cur_"), c)):
    print(f"{c:16} {counts[c]:6}")
print(f"{'total':16} {len(meta):6}")
