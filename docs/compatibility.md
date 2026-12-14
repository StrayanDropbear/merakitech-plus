# Compatibility

Three things decide whether Meraki+ works on your machine: the **machine generation**, the **stock display build**
(the manufacturer's display software, e.g. `1.1.1-69`) and the **controller (MCU) firmware** (e.g. `V5.1.4`).
Meraki+ replaces neither of the last two: it runs next to the stock display software and talks to the controller.

## Confirmed working

| Machine | Stock display build | Controller firmware | Confirmed by | What was checked |
|---|---|---|---|---|
| **Gen 1**, 230 V (display module Sanbon SAT62091M, Linux 4.9) | `1.1.1-69` | `V5.1.4` (`MEM03_V514_260923`) | Maintainer — the reference machine | Everything. Meraki+ is developed and hardware-verified on this machine; every frame it sends was reverse-engineered from and verified against these two versions. |
| **Gen 1** | `1.1.1-69` | `V4.0.6` | Community report ([PR #27](https://github.com/thomasgrastein/merakitech-plus/pull/27)) | Installs and runs (a v6.26 development build); manual hot water with the weight display. Hot water by weight is not available on this controller (see below). V4.0.6 never reports the end of pre-infusion (WORK_STA bit 9), so up to v6.28 a brew showed PRE-INFUSION throughout ([issue #36](https://github.com/thomasgrastein/merakitech-plus/issues/36)); since then Meraki+ switches to EXTRACTION once the pre-infusion time has passed (not yet confirmed on a V4.0.6 machine). |
| **Gen 2** | not reported | not reported | Community report ([issue #1](https://github.com/thomasgrastein/merakitech-plus/issues/1)) | v6.23 installs and runs healthy. The register map, controller firmware and error bits have not been verified on Gen 2, so some messages may differ. |
| **120 V** US machine (generation not reported) | **`1.1.1-70`** | `V5.1.4` | Community report (an owner on Reddit, December 2026; full results to follow) | v6.26: install, grind, brew, steam and revert all work. One problem: a brew temperature that the stock UI shows as 88 °C was reported as *CONFIG OUT OF SPEC* and blocked every start until it was raised to 85.0 in Meraki+ (see the note below). |

Only the first row is a full hardware verification. A community report means that one owner installed Meraki+ and it
runs; it does not mean that every function was tested.

**Stock display build `1.1.1-70`** (offered by the manufacturer since December 2026): besides the report above, a
file-by-file comparison with `1.1.1-69` (2026-12-10) found no change in anything Meraki+ relies on — see
[issue #26](https://github.com/thomasgrastein/merakitech-plus/issues/26). A manufacturer update can remove Meraki+
from the start-up path; run `./install.sh` again afterwards ([Security and OTA](../README.md#security-and-ota)).

**Brew temperature note (up to v6.27):** if the brew temperature in the stock UI is set below 90 °C, Meraki+ reports
*CONFIG OUT OF SPEC* and blocks starts until you set *BREW TEMP* to 85.0 or higher in Meraki+. This happens on every
stock display build, not only `1.1.1-70`: these versions show the stored value, where the stock UI shows it 5 °C higher.
Meraki+ v6.28 shows and accepts brew temperatures exactly like the stock UI ([CHANGELOG](../CHANGELOG.md)).

## Not confirmed yet

| | Status |
|---|---|
| Other stock display builds (older than `1.1.1-69`) | Not tested. |
| Controller firmware other than `V5.1.4` and `V4.0.6` | Not tested. Hot water by weight is used only when the controller reports a version **> 5.1.2** (the stock UI's own rule); older or unreadable versions get manual hot water. On a controller that reports a version **below 5.0**, a brew switches from PRE-INFUSION to EXTRACTION after the pre-infusion time (words 112/113, else the config) instead of on WORK_STA bit 9 ([issue #36](https://github.com/thomasgrastein/merakitech-plus/issues/36)). |
| 100–120 V machines beyond the one report above | The ≈BAR pressure estimate is anchored on a 230 V machine and reads about 25 % high on 120 V ([docs/mains-voltage.md](mains-voltage.md)); nobody has compared it on a 120 V machine yet. |

## Tell us what you run

If Meraki+ runs on a combination that is not in the table — or does not — please open an issue with:

- the machine (Gen 1 or Gen 2, and its mains voltage),
- the Meraki+ version (*DIAGNOSTICS → VERSION*),
- the controller firmware (*DIAGNOSTICS → CONTROLLER → FIRMWARE*),
- the stock display build (the stock UI shows it in its settings, for example `1.1.1-70`).

