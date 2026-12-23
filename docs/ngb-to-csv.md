---
hide:
  - navigation
  - toc
seo_title: Convert NETZSCH NGB Files to CSV or Excel (Free, No Upload) | pyngb
description: Free online converter for NETZSCH NGB files. Turn .ngb-ss3, .ngb-ds3, .ngb-sd7, .ngb-st9, .ngb-dla and other NGB files into CSV or Excel in your browser, without Proteus and without uploading your data.
---

# Convert NETZSCH NGB files to CSV or Excel

Open NETZSCH STA, TGA-DSC and dilatometer files without Proteus. This free
converter runs the open-source pyngb parser inside your browser, so your
measurements are never uploaded.

<div id="ngb-converter">
  <p>The converter needs JavaScript. You can also convert files with the
  <a href="#convert-ngb-files-with-python">Python package</a>.</p>
</div>

## Which files work

| Extension | Measurement | What you get |
|-----------|-------------|--------------|
| `.ngb-ss3` | STA sample | Temperature, mass, DSC, gas flows |
| `.ngb-bs3` | STA correction (baseline) | The same channels, for the empty run |
| `.ngb-ds3` | STA Sample + Correction | Corrected curves, or either raw run |
| `.ngb-sd7` | DSC sample | Temperature, DSC, gas flows |
| `.ngb-st9` | TGA sample | Temperature, mass, gas flows |
| `.ngb-dla` | Dilatometer Sample + Correction | Corrected length change, or either raw run |
| `.ngb-cla` | Dilatometer correction | Length change, force, gas flows |

pyngb is tested on files from the STA 449 F3, DSC 204 F1, TG 209 F1 and DIL 402
Expedis Select, including DSC files from 2013. If a file from another instrument
doesn't open, please [open an issue](https://github.com/GraysonBellamy/pyngb/issues). See
[Open NGB files without Proteus](open-ngb-files.md) for more on each type.

## What's in the output

- **Every recorded channel**, with units in the column names.
- **Mass % and DTG** for STA and TGA files, calculated from the sample mass stored in
  the file. You can choose how strongly DTG is smoothed.
- **DSC in mW/mg** when the file contains a sensitivity calibration. The
  original µV signal is kept too. See [DSC sign](#dsc-sign) for which way peaks
  point.
- **dL/L0 in %** for dilatometer files.
- **Segment number**, so you can split a run into its heating, cooling and
  isothermal steps later.
- **Metadata**: sample, instrument, operator, crucible, gases, temperature
  program and calibration. It's a second sheet in the Excel file, or a separate
  JSON download.

## Correct a run with its baseline

Sample + Correction files hold their own correction run and are corrected by
default. For a plain `.ngb-ss3` file, open its `.ngb-bs3` file together with it. The
sample file stores the name of its correction file, so the converter pairs them for
you, also when you open several samples with different corrections. Each result says
which file was subtracted.

To use a different correction, or one that has been renamed, choose it under
"Correction file". It then applies to every plain sample file that is open.

Both runs must use the same temperature program, but their starting temperatures can
be set up to 5 °C apart. If they differ, the converter tells you.

## Plot or export part of a run

Each file lists the steps of its temperature program. Tick the ones you want, or
use the Heating, Cooling and Isothermal buttons. The plot and the downloads then
contain only those rows. To compare the first and second heating of a DSC run,
tick both and plot them against temperature.

"Expand" shows one plot over the whole window, with its segments and downloads. Press
Esc or "Close" to go back.

Values don't change when you pick fewer segments: mass % still refers to the
initial sample mass, and time still counts from the start of the run.

## Compare several files

Open more than one file and an "All files" card appears first, with every run on
one plot. You can add files later, also from another folder, and remove them one by
one. A correction file that was paired with a sample is listed last and isn't on this
plot. Untick files to hide them. It uses the segments chosen on each file's
card, or you can set the same type of segment for every file at once, such as only
the heating ramps. "All files as CSV" saves a ZIP with a CSV and a metadata file for
each run.

If some files are corrected and others aren't, the card says so and marks each one.
Corrected data also gets `.corrected` in its file name when you download it.

Ramps are labeled with the temperatures the sample reached and the programmed
rate. Isothermal steps show the set temperature.

## Choose the subtraction axis

A correction run never heats exactly like the sample run, so the converter has to
decide which points to match. "Subtraction axis" sets this for the ramps.
Isothermal steps are always matched on time.

- **Time** is the default, and comes closest to Proteus in the STA and dilatometer
  files we could check.
- **Sample temperature** matches points where the sample was equally hot, but a
  reaction shifts that temperature compared with the empty run.
- **Furnace temperature** isn't shifted by heat released or absorbed by the
  sample.

The difference is usually largest at the start of a ramp. See
[which axis to use](user-guide.md#which-axis-to-use) for numbers.

## DSC sign

The file doesn't say whether exothermic peaks point up or down. That depends on
which side of the sensor the sample was on. In the default position, heat taken in
by the sample reads positive, so exothermic peaks point down. If the sample and
reference crucibles were swapped, they point up.

If you aren't sure, look at a step you know, such as melting or drying, which takes
in heat. Set "DSC sign" to "Inverted" to turn the curve over. The columns are then
named `dsc_inverted` and `dsc_signal_inverted`, so the change stays visible in the
exported file.

## DTG smoothing

DTG is the slope of the mass curve after Savitzky-Golay smoothing, which fits a
short polynomial around each point. Light uses 7 points, Medium 25 and Strong 51. In
Python these are `smooth="strict"`, `"medium"` and `"loose"`. A window of points
covers less time in a file recorded faster, so compare runs with the same sampling
rate.

## Convert NGB files with Python

For many files, or as part of an analysis, install the package:

```bash
pip install pyngb
```

Convert from the command line:

```bash
# One file
pyngb convert sample.ngb-ss3 -f csv

# A folder of files, subtracting the same correction from each
pyngb convert *.ngb-ss3 -b baseline.ngb-bs3 -f csv -o converted/

# Sample + Correction file, corrected as in Proteus
pyngb convert run.ngb-ds3 --run corrected -f csv
```

Or from Python:

```python
import polars as pl

from pyngb import read_ngb

df = pl.from_arrow(read_ngb("sample.ngb-ss3"))
df.write_csv("sample.csv")
```

The command line writes the recorded channels only. To add DTG, mass
normalization or calibrated DSC in Python, see the [User Guide](user-guide.md). Python and the command line give time in seconds.

## Common questions

### Is my data uploaded anywhere?

No. The page downloads Python, its data libraries and pyngb to your browser (about
37 MB the first time), and your files are read there. You can check this in your browser's network tab.

### Do I need Proteus or a NETZSCH license?

No. pyngb reads the files directly and works on Windows, macOS and Linux.

### Why does my CSV open in one column in Excel?

Your Excel probably uses a decimal comma. Choose "1234,5" next to the CSV button,
which also separates columns with semicolons, or download the Excel file instead.

### How do I cite pyngb?

Use the citation details in the
[GitHub repository](https://github.com/GraysonBellamy/pyngb).

*pyngb is an independent project. It is not affiliated with or endorsed by
NETZSCH-Gerätebau GmbH. NETZSCH and Proteus are used here only to describe
compatibility.*
