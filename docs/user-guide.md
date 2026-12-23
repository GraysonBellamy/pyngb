---
description: Learn the pyngb API for reading NETZSCH NGB files (STA, DSC, TGA and dilatometer), working with Polars DataFrames and PyArrow tables, and accessing embedded experiment metadata.
---

# User Guide

This guide covers the essential functionality of pyngb for parsing and analyzing NETZSCH NGB files.

## Core Functions

### Loading NGB Files

The primary function for loading NGB files is `read_ngb()`:

```python
from pyngb import read_ngb
import polars as pl
import json

# Basic loading
table = read_ngb("sample.ngb-ss3")
df = pl.from_arrow(table)

# Load with metadata separated
metadata, table = read_ngb("sample.ngb-ss3", return_metadata=True)

# Access embedded metadata
metadata_json = json.loads(table.schema.metadata[b'file_metadata'])
print(f"Sample: {metadata_json.get('sample_name', 'Unknown')}")
```

### Baseline Subtraction

Automatically subtract baseline measurements from sample data:

```python
# Baseline subtraction integrated with loading
corrected_table = read_ngb(
    "sample.ngb-ss3",
    baseline_file="baseline.ngb-bs3"
)

# Custom dynamic axis for alignment
corrected_table = read_ngb(
    "sample.ngb-ss3",
    baseline_file="baseline.ngb-bs3",
    dynamic_axis="furnace_temperature"  # or "time" (default), "sample_temperature"
)
```

**How it works:**
- Subtracts each stage of the program separately, using the stage boundaries
  recorded in the files
- Isothermal stages align on time
- Aligns dynamic segments on the specified axis (default: `time`)
- Subtracts only the `mass`, `dsc_signal` and `length_change` columns
- Preserves time, temperature, and flow data from sample
- Refuses a baseline with a different temperature program. Only the programmed
  starting temperature may differ, by up to 5 °C, and a warning is logged if it does

#### Which axis to use

The two runs never heat identically, so `dynamic_axis` decides which baseline
point is subtracted from each sample point. The choice matters most where the
furnace is still settling at the start of a ramp.

- `"time"` (default) comes closest to Proteus. Against Proteus's own corrected exports of
  nine public STA files, the largest mass difference was typically 0.004 % of the
  sample mass, compared with 0.1 % for `"furnace_temperature"` and 0.4 % for
  `"sample_temperature"`.
- `"sample_temperature"` compares the runs at the same sample temperature, but a
  reaction in the sample shifts its temperature relative to the empty run.
- `"furnace_temperature"` isn't affected by the sample's own heat in that way.

### Working With Program Segments

Slice out one heating, cooling or isothermal step with
[`get_segments`](api-reference.md#get_segments):

```python
from pyngb import get_segments, read_ngb

table = read_ngb("run.ngb-sd7")
ramps = [
    table.slice(s.start, s.end - s.start)
    for s in get_segments(table)
    if s.kind == "dynamic"
]
```

### Sample + Correction Files (.ngb-ds3, .ngb-dla)

Measurements saved in Proteus' "Sample + Correction" mode embed **two
complete raw measurements** in one `.ngb-ds3` (STA) or `.ngb-dla`
(dilatometer) file: the sample run and a
verbatim copy of the correction run it was measured against. Nothing is
pre-subtracted — Proteus applies the correction at display time, and so can
you:

```python
raw = read_ngb("run.ngb-ds3")                      # raw sample run (default)
corr = read_ngb("run.ngb-ds3", run="correction")   # embedded correction run

# Corrected curves, as Proteus displays them — the file is its own baseline:
corrected = read_ngb("run.ngb-ds3", run="corrected")
```

Any `.ngb-ds3` or `.ngb-dla` passed as `baseline_file` contributes its
embedded correction run, so a correction shared by several measurements can
be taken from any of them. Metadata always describes the sample measurement;
the correction it was measured against is identified by the
`correction_file_path` key, and the run a table holds is recorded in its
schema metadata under `run`.

### Dilatometer Files (.ngb-dla, .ngb-cla)

Push-rod dilatometer measurements (NETZSCH DIL 402) read exactly like STA
files. Instead of `mass` and `dsc_signal` they carry `length_change` (the
push-rod displacement dL, in µm), `force` and `force_setpoint` (N); the
metadata adds the initial sample length `sample_length` (mm), the sample
diameter and cross-section, the push-rod `force_setpoint`, and the
`expansion_standard` the instrument is corrected against.

A dilatometer's correction run is measured blank, without a sample, and
records the expansion of the sample holder and push rod. Correcting a run
takes two steps, which `run="corrected"` performs: subtract the correction
run, then add back the reference standard's literature expansion over the
sample length (the blank run removed it along with the holder's). The result
is the corrected dL that Proteus displays; divide by L0 for dL/L0:

```python
from pyngb import normalize_to_initial_length, read_ngb

corrected = read_ngb("run.ngb-dla", run="corrected")   # corrected dL (µm)
relative = normalize_to_initial_length(corrected)      # dL/L0 (µm/µm)

# A stand-alone correction file works as a baseline too:
same = read_ngb("run.ngb-dla", baseline_file="run_Correction.ngb-cla")
```

This reproduces Proteus's exported dL/L0 to about 2e-6. Only blank
corrections are supported; a correction measured with a reference sample
raises `ValueError`.

### DTG Analysis

Calculate derivative thermogravimetry with smart defaults:

```python
from pyngb.api.analysis import add_dtg

# Add DTG column to your table (recommended)
table_with_dtg = add_dtg(table, method="savgol", smooth="medium")
df = pl.from_arrow(table_with_dtg)

# Alternative: Standalone DTG calculation
from pyngb import dtg
# pyngb exposes measurement time in seconds.
time = df.get_column('time').to_numpy()
mass = df.get_column('mass').to_numpy()
dtg_values = dtg(time, mass)
```

**Smoothing options:**
- `"strict"` - Preserve all features (quantitative analysis)
- `"medium"` - Balanced smoothing (default, recommended)
- `"loose"` - Heavy smoothing (noisy data)

**Methods:**
- `"savgol"` - Savitzky-Golay (recommended, smooth and accurate)
- `"gradient"` - NumPy gradient (fast, simple)

## Batch Processing

Process multiple files efficiently:

```python
from pyngb import BatchProcessor

# Initialize processor
processor = BatchProcessor(max_workers=4, verbose=True)

# Process multiple files
results = processor.process_files(
    ["file1.ngb-ss3", "file2.ngb-ss3", "file3.ngb-ss3"],
    output_format="parquet",
    output_dir="./processed_data/"
)

# Check results
successful = [r for r in results if r["status"] == "success"]
print(f"Successfully processed {len(successful)} files")
```

## Data Export Formats

### Parquet (Recommended)

Preserves all data types and metadata:

```python
import pyarrow.parquet as pq

# Export table directly
pq.write_table(table, "output.parquet")

# Load back with metadata intact
loaded_table = pq.read_table("output.parquet")
metadata = json.loads(loaded_table.schema.metadata[b'file_metadata'])
```

### CSV Export

```python
# Convert to DataFrame first
df = pl.from_arrow(table)
df.write_csv("output.csv")

# Note: Metadata is lost in CSV format
```

### JSON Metadata

```python
# Extract and save metadata
metadata = json.loads(table.schema.metadata[b'file_metadata'])
with open("metadata.json", "w") as f:
    json.dump(metadata, f, indent=2)
```

## Data Integration

### Working with Pandas

pandas is not a pyngb dependency — install it separately if you want these conversions.

```python
import pandas as pd  # requires: pip install pandas

# Convert PyArrow table to Pandas
df_pandas = table.to_pandas()

# Or via Polars
df_polars = pl.from_arrow(table)
df_pandas = df_polars.to_pandas()
```

### Working with NumPy

```python
import numpy as np

# Extract columns as NumPy arrays
temperature = table['sample_temperature'].to_numpy()
mass = table['mass'].to_numpy()
time = table['time'].to_numpy()  # seconds

# Perform NumPy operations
mass_loss = (mass[0] - mass) / mass[0] * 100  # Mass loss percentage
```

## Common Analysis Patterns

### Temperature Range Analysis

```python
df = pl.from_arrow(table)

if "sample_temperature" in df.columns:
    temp_stats = df.select([
        pl.col("sample_temperature").min().alias("temp_min"),
        pl.col("sample_temperature").max().alias("temp_max"),
        pl.col("sample_temperature").mean().alias("temp_mean")
    ])
    print(temp_stats)
```

### Mass Loss Calculation

```python
if "mass" in df.columns:
    initial_mass = df["mass"].max()
    final_mass = df["mass"].min()
    total_loss = initial_mass - final_mass
    percent_loss = (total_loss / initial_mass) * 100

    print(f"Initial mass: {initial_mass:.3f} mg")
    print(f"Final mass: {final_mass:.3f} mg")
    print(f"Mass loss: {total_loss:.3f} mg ({percent_loss:.2f}%)")
```

### Peak Detection in DTG

```python
from scipy.signal import find_peaks
import numpy as np

# Calculate DTG
table_with_dtg = add_dtg(table, smooth="medium")
df = pl.from_arrow(table_with_dtg)

# Extract arrays
temperature = df["sample_temperature"].to_numpy()
dtg_values = df["dtg"].to_numpy()

# Find peaks (negative for mass loss)
peaks, properties = find_peaks(-dtg_values, height=0.01, distance=50)

# Peak temperatures
peak_temps = temperature[peaks]
print(f"DTG peaks at: {peak_temps} °C")
```

### Data Quality Checks

```python
# Check for missing values
missing_data = df.null_count()
print("Missing values per column:", missing_data)

# Check data ranges
if "mass" in df.columns:
    mass_range = df["mass"].max() - df["mass"].min()
    if mass_range < 0.1:  # Very small mass change
        print("Warning: Very small mass change detected")

# Check temperature program
if "sample_temperature" in df.columns:
    temp_range = df["sample_temperature"].max() - df["sample_temperature"].min()
    if temp_range < 50:  # Less than 50°C range
        print("Warning: Small temperature range")
```

## Command Line Usage

### Basic Conversion

```bash
# Convert single file to Parquet
python -m pyngb convert sample.ngb-ss3

# Convert to CSV
python -m pyngb convert sample.ngb-ss3 --format csv

# Convert to both formats
python -m pyngb convert sample.ngb-ss3 --format both

# Sample + Correction files: raw sample run (default), embedded correction
# run, or corrected curves (subtract the file's own embedded correction)
python -m pyngb convert run.ngb-ds3
python -m pyngb convert run.ngb-ds3 --run correction
python -m pyngb convert run.ngb-ds3 --run corrected
```

### Batch Processing with CLI

```bash
# Process all files in directory
python -m pyngb convert *.ngb-ss3 --output ./processed/

# With baseline correction
python -m pyngb convert *.ngb-ss3 --baseline baseline.ngb-bs3 --output ./corrected/

# Verbose output
python -m pyngb convert *.ngb-ss3 --verbose --format parquet
```

### Advanced CLI Options

```bash
# Custom dynamic axis for baseline subtraction
python -m pyngb convert sample.ngb-ss3 --baseline baseline.ngb-bs3 --dynamic-axis furnace_temperature

# Specific output directory with both formats
python -m pyngb convert experiments/*.ngb-ss3 --format both --output ./results/

# Inspect file structure / run quality checks
python -m pyngb inspect sample.ngb-ss3
python -m pyngb validate sample.ngb-ss3
```

## Performance Tips

### Memory Management

```python
# For large files, process in chunks
chunk_size = 10000
for i in range(0, table.num_rows, chunk_size):
    chunk = table.slice(i, chunk_size)
    # Process chunk...
```

### Parallel Processing

```python
# Use BatchProcessor for multiple files
processor = BatchProcessor(max_workers=4)  # Adjust based on CPU cores
results = processor.process_files(file_list)
```

### Efficient Data Access

```python
# Access specific columns efficiently
temperature_col = table.column('sample_temperature')
mass_col = table.column('mass')

# Convert to NumPy only when needed
temp_array = temperature_col.to_numpy()
```

## Error Handling

```python
from pyngb import read_ngb, NGBParseError, NGBCorruptedFileError

try:
    table = read_ngb("sample.ngb-ss3")
except FileNotFoundError:
    print("File not found")
except NGBCorruptedFileError as e:
    print(f"Corrupted file (stream={e.stream}, offset={e.offset}): {e}")
except NGBParseError as e:
    print(f"Parsing failed: {e}")
```

## Next Steps

- **[API Reference](api-reference.md)** - Complete function documentation
- **[Troubleshooting](troubleshooting.md)** - Common issues and solutions
- **[Contributing](contributing.md)** - Development guidelines

This guide covers the essential workflows for most thermal analysis applications. For advanced customization and additional features, refer to the complete API documentation.
