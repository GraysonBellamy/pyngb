---
seo_title: How to Open NETZSCH .ngb Files Without Proteus | pyngb
description: What NETZSCH .ngb-ss3, .ngb-ds3, .ngb-sd7, .ngb-st9, .ngb-dla and other NGB files are, and how to open them without Proteus using a free browser converter or Python.
---

# Open NETZSCH NGB files without Proteus

NGB files are the measurement files NETZSCH thermal analysis instruments save.
They're normally opened in NETZSCH Proteus, but you can read them without it:

- **In your browser:** use the [NGB to CSV converter](ngb-to-csv.md). There's
  nothing to install, and your files aren't uploaded.
- **In Python:** run `pip install pyngb`, then follow
  [Getting Started](getting-started.md).

## What each file extension means

| Extension | Instrument | Contents | Supported |
|-----------|------------|----------|-----------|
| `.ngb-ss3` | STA (TGA-DSC) | Sample run | Yes |
| `.ngb-bs3` | STA (TGA-DSC) | Correction run, also called the baseline | Yes |
| `.ngb-ds3` | STA (TGA-DSC) | Sample run plus the correction it was measured against | Yes |
| `.ngb-sd7` | DSC (204 F1) | Sample run | Yes |
| `.ngb-st9` | TGA (209 F1) | Sample run | Yes |
| `.ngb-dla` | Dilatometer | Sample run plus the correction it was measured against | Yes |
| `.ngb-cla` | Dilatometer | Correction run | Yes |

Other `.ngb-` extensions haven't been tested. If you have one you can share,
[open an issue](https://github.com/GraysonBellamy/pyngb/issues) and we can look
at adding it.

## What's inside an NGB file

Most NGB files are ZIP archives that hold binary data streams. Renaming one to
`.zip` lets you see those streams, but not read them, because the measurements
inside are in NETZSCH's own binary format. Older files, such as DSC files saved
by Proteus 5, hold the same data without the ZIP archive, and pyngb reads those
too. A file contains:

- the recorded channels, such as time, temperature, mass or length change, DSC
  signal and gas flows
- the sample, crucible, instrument and operator details
- the temperature program
- the calibration that was active for the run

pyngb documents the format in detail on the [Binary Format](binary-format.md)
page.

## Why the numbers can differ from Proteus

**The correction hasn't been subtracted.** A `.ngb-ds3` or `.ngb-dla` file
stores the sample and correction runs separately, and Proteus subtracts one from
the other when it displays them. In Python, ask for the same thing with `run`:

```python
from pyngb import read_ngb

raw = read_ngb("run.ngb-ds3")
corrected = read_ngb("run.ngb-ds3", run="corrected")
```

**The units are different.** The file stores the DSC signal in µV and mass as a
change in mg from the start of the run. Proteus usually shows mW/mg and %. The
[converter](ngb-to-csv.md) adds those columns for you, and the
[User Guide](user-guide.md) shows how to calculate them in Python.

**Proteus is changing the curve for display.** Smoothing and the automatic
baseline correction for TG 209 F1 curves are applied when Proteus shows or
exports the data. pyngb gives you the curve as it was recorded, so a corrected
TG 209 F1 curve can differ by several percent at high temperature.

**The DSC sign is flipped.** Proteus can show exothermic peaks up or down.
pyngb keeps the sign stored in the file, which depends on where the sample and
reference crucibles were placed. The converter can
[invert it](ngb-to-csv.md#dsc-sign).

*pyngb is an independent project. It is not affiliated with or endorsed by
NETZSCH-Gerätebau GmbH. NETZSCH and Proteus are used here only to describe
compatibility.*
