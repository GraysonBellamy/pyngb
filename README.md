# pyNGB - NETZSCH NGB File Parser

[![PyPI version](https://badge.fury.io/py/pyngb.svg)](https://badge.fury.io/py/pyngb)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Tests](https://github.com/GraysonBellamy/pyngb/workflows/Tests/badge.svg)](https://github.com/GraysonBellamy/pyngb/actions)

A high-performance Python library for parsing NETZSCH NGB files from STA (Simultaneous Thermal Analysis), DSC and TGA instruments and push-rod dilatometers (DIL), with comprehensive metadata extraction and analysis tools.

**[Documentation](https://pyngb.graysonbellamy.dev/)** | **[Convert NGB files to CSV or Excel in your browser](https://pyngb.graysonbellamy.dev/ngb-to-csv/)** (nothing to install, no upload)

**⚠️ Disclaimer**: This package is not affiliated with NETZSCH-Gerätebau GmbH. NETZSCH is a trademark of NETZSCH-Gerätebau GmbH.

## Features

- **Strict Binary Parsing**: a record-grammar tokenizer parses every byte of the file — no pattern-match guessing (tens of milliseconds per file)
- **Complete Metadata**: Extract instrument settings, sample info, and experimental conditions
- **Baseline Correction**: Automatic baseline subtraction with validation, including the correction run embedded in Sample + Correction (`.ngb-ds3`, `.ngb-dla`) files
- **Dilatometry**: Dilatometer files (`.ngb-dla`, `.ngb-cla`) with the corrected length change and dL/L0 that Proteus displays
- **DSC and TGA**: DSC 204 F1 (`.ngb-sd7`) and TG 209 F1 (`.ngb-st9`) files, including DSC files from before NGB files became ZIP archives
- **DTG Analysis**: Derivative thermogravimetry calculation with smoothing options
- **Batch Processing**: Parallel processing of multiple files
- **Data Export**: Convert data to Parquet or CSV; export metadata to JSON
- **CLI Support**: Command-line interface for automation

## Installation

```bash
pip install pyngb
```

## Quick Example

```python
from pyngb import read_ngb
import polars as pl
import json

# Load NGB file with embedded metadata
table = read_ngb("experiment.ngb-ss3")
df = pl.from_arrow(table)

# Access data
print(f"Loaded {df.height} data points")
print(f"Temperature range: {df['sample_temperature'].min():.1f} to {df['sample_temperature'].max():.1f} °C")

# Access metadata
metadata = json.loads(table.schema.metadata[b'file_metadata'])
print(f"Sample: {metadata.get('sample_name', 'Unknown')}")

# Baseline correction
corrected = read_ngb("sample.ngb-ss3", baseline_file="baseline.ngb-bs3")

# Sample + Correction files (.ngb-ds3): raw sample run by default, the
# embedded correction run, or the corrected curves Proteus displays
raw = read_ngb("run.ngb-ds3")
corr = read_ngb("run.ngb-ds3", run="correction")
corrected = read_ngb("run.ngb-ds3", run="corrected")

# Dilatometer: corrected length change, then dL/L0
from pyngb import normalize_to_initial_length
dl_l0 = normalize_to_initial_length(read_ngb("run.ngb-dla", run="corrected"))

# DTG analysis
from pyngb.api.analysis import add_dtg
table_with_dtg = add_dtg(table, method="savgol", smooth="medium")
```

## Command Line Usage

The CLI is available as the `pyngb` console script (or equivalently `python -m pyngb`):

```bash
# Convert single file
pyngb convert sample.ngb-ss3

# Batch processing with baseline correction
pyngb convert *.ngb-ss3 -b baseline.ngb-bs3 -f parquet -o ./processed/

# Inspect file structure / run data-quality checks
pyngb inspect sample.ngb-ss3
pyngb validate sample.ngb-ss3

# Get help
pyngb --help
```

## Documentation

- **[Getting Started](docs/getting-started.md)** - Installation and first steps
- **[User Guide](docs/user-guide.md)** - Core functionality and examples
- **[API Reference](docs/api-reference.md)** - Complete function documentation
- **[Troubleshooting](docs/troubleshooting.md)** - Common issues and solutions
- **[Contributing](docs/contributing.md)** - Development guidelines

## License

MIT License. See [LICENSE](LICENSE) for details.

## Support

- **Issues**: [GitHub Issues](https://github.com/GraysonBellamy/pyngb/issues)
- **Discussions**: [GitHub Discussions](https://github.com/GraysonBellamy/pyngb/discussions)

---

Made with ❤️ for the scientific community
