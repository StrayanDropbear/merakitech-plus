#!/usr/bin/env python3
"""pin_bins.py — copy fresh builds into bin/ and update every checksum that pins them.

    ./build.sh                                     # official zig 0.17.1, own ZIG_GLOBAL_CACHE_DIR
    zig cc -target x86_64-linux-musl -DMERAKIPLUS_SIM -O2 -static -s src/merakiplus.c -lm \\
        -o build/merakiplus_sim-linux-x86_64        # optional, the Linux SIM
    zig cc -DMERAKIPLUS_SIM -O2 -s src/merakiplus.c -lm -o build/merakiplus_sim-macos-arm64   # optional, on macOS
    python3 tools/pin_bins.py                      # --dry-run: only show what would change

For each file listed in bin/MD5SUMS whose fresh build in build/ differs, the build is copied into bin/ and its old
md5 is replaced by the new one in bin/MD5SUMS, BIN_MD5 in tools/merakiplus.py and bin/README.md's table; its old
SHA-256 is replaced in BIN_SHA256. A shipped program that bin/ does not have yet (NEW) is added to all of them.
Files without a fresh build are left alone. Nothing else is touched (the provenance paragraph in bin/README.md is
written by hand).

Two uses (docs/release-process.md):
  * the release PR: bin/ is rebuilt from the release source and pinned (CI checks it strictly);
  * an unreleased development build for your own machine: build, pin, install with --allow-unsigned — and do not
    commit bin/ in a feature or fix PR (it is rebuilt in the release PR).

Standard library only.
"""
import hashlib
import pathlib
import shutil
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
BIN, BUILD = ROOT / "bin", ROOT / "build"
# shipped programs that may be missing from bin/ until the release PR adds them: name -> its text in bin/README.md
NEW = {"merakiplus_mqtt": "the publish-only MQTT helper"}
PINNED = (BIN / "MD5SUMS", ROOT / "tools" / "merakiplus.py", BIN / "README.md")


def digest(p, algo):
    return hashlib.new(algo, p.read_bytes()).hexdigest()


def main(dry):
    names = [ln.split()[1] for ln in (BIN / "MD5SUMS").read_text().splitlines() if ln.strip()]
    texts = {p: p.read_text(encoding="utf-8") for p in PINNED}
    changed = 0
    for name in [n for n in NEW if n not in names and (BUILD / n).is_file()]:
        md5, sha = digest(BUILD / name, "md5"), digest(BUILD / name, "sha256")
        print(f"  [added]   {name}  {md5}")
        sums, inst, readme = PINNED
        texts[sums] = "".join(sorted(texts[sums].splitlines(True) + [f"{md5}  {name}\n"], key=lambda ln: ln.split()[1]))
        for table, value in (("BIN_MD5", md5), ("BIN_SHA256", sha)):
            head, rest = texts[inst].split(f"\n{table} = {{\n", 1)
            body, tail = rest.split("\n}\n", 1)
            texts[inst] = f'{head}\n{table} = {{\n{body}\n    "{name}": "{value}",\n}}\n{tail}'
        rows = [ln for ln in texts[readme].splitlines(True) if ln.startswith("| `merakiplus_nfc`") and "./build.sh" in ln]
        texts[readme] = texts[readme].replace(rows[0], rows[0] + f"| `{name}` ({NEW[name]}) | `{md5}` | `./build.sh` → `build/{name}` |\n")
        if not dry:
            shutil.copyfile(BUILD / name, BIN / name)
        changed += 1
    for name in names:
        fresh, committed = BUILD / name, BIN / name
        if not fresh.is_file():
            continue
        old_md5, new_md5 = digest(committed, "md5"), digest(fresh, "md5")
        if old_md5 == new_md5:
            print(f"  [same]    {name}  {new_md5}")
            continue
        old_sha, new_sha = digest(committed, "sha256"), digest(fresh, "sha256")
        print(f"  [pinned]  {name}  {old_md5} -> {new_md5}")
        for p in PINNED:
            texts[p] = texts[p].replace(old_md5, new_md5)
        texts[PINNED[1]] = texts[PINNED[1]].replace(old_sha, new_sha)
        if not dry:
            shutil.copyfile(fresh, committed)
        changed += 1
    if not dry:
        for p, t in texts.items():
            p.write_text(t, encoding="utf-8")
    print(f"PIN: {changed} file(s) {'would be ' if dry else ''}updated")
    return 0


if __name__ == "__main__":
    sys.exit(main("--dry-run" in sys.argv[1:]))
