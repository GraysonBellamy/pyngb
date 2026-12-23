"""
Batch processing tools for handling multiple NGB files.
"""

from __future__ import annotations

import logging
import time
import zipfile
import multiprocessing as mp
from concurrent.futures import Future, ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import TypedDict
from collections.abc import Callable, Sequence

import polars as pl
import pyarrow.parquet as pq

from .api.loaders import read_ngb, read_ngb_metadata
from .constants import FileMetadata
from .exceptions import NGBParseError
from .util import get_hash

__all__ = [
    "BatchProcessor",
    "BatchResult",
    "NGBDataset",
    "process_directory",
    "process_files",
]


class BatchResult(TypedDict):
    """Per-file outcome from batch processing.

    ``rows``, ``columns``, and ``sample_name`` are populated only on success;
    ``error`` is populated only on failure.
    """

    file: str
    status: str  # "success" or "error"
    rows: int | None
    columns: int | None
    sample_name: str | None
    processing_time: float
    error: str | None


logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())

#: Default directory patterns: every file type whose primary content is a
#: sample measurement — STA, DSC and TGA sample files, and the STA's and
#: dilatometer's Sample + Correction files (read_ngb returns the sample run
#: of these two). Correction-only files (.ngb-bs3, .ngb-cla) are left
#: out.
DEFAULT_PATTERNS: tuple[str, ...] = (
    "*.ngb-ss3",
    "*.ngb-ds3",
    "*.ngb-sd7",
    "*.ngb-st9",
    "*.ngb-dla",
)


def _matching_files(directory: Path, pattern: str | Sequence[str]) -> list[Path]:
    """Files under ``directory`` matching one pattern or any of several."""
    patterns = (pattern,) if isinstance(pattern, str) else tuple(pattern)
    matched: set[Path] = set()
    for entry in patterns:
        matched.update(directory.glob(entry))
    return sorted(matched)


def _process_single_file_worker(
    file_path: str | Path,
    output_format: str,
    output_dir: str | Path,
    skip_errors: bool,
) -> BatchResult:
    """Top-level worker function to process a single file (multiprocessing-safe).

    Using a module-level function avoids pickling bound methods and reduces
    fork-related issues with libraries like PyArrow/Polars when using processes.
    """
    import json

    start_time = time.perf_counter()
    file_p = Path(file_path)
    out_dir = Path(output_dir)

    try:
        metadata, data = read_ngb(file_p, return_metadata=True)
        base_name = file_p.stem

        if output_format in ("parquet", "both"):
            # Attach metadata to Arrow table and write parquet
            metadata_json = json.dumps(metadata, default=str)
            existing_meta = data.schema.metadata or {}
            new_meta = {**existing_meta, b"file_metadata": metadata_json.encode()}
            table_with_meta = data.replace_schema_metadata(new_meta)
            pq.write_table(
                table_with_meta, out_dir / f"{base_name}.parquet", compression="snappy"
            )

        if output_format in ("csv", "both"):
            # Optimize: Only convert to Polars when needed for CSV output
            df = pl.from_arrow(data)
            if isinstance(df, pl.Series):
                df = pl.DataFrame(df)
            df.write_csv(out_dir / f"{base_name}.csv")

            # Also save metadata JSON alongside
            metadata_path = out_dir / f"{base_name}_metadata.json"
            with metadata_path.open("w") as f:
                json.dump(metadata, f, indent=2, default=str)

        processing_time = time.perf_counter() - start_time
        return {
            "file": str(file_p),
            "status": "success",
            "rows": data.num_rows,
            "columns": data.num_columns,
            "sample_name": metadata.get("sample_name"),
            "processing_time": processing_time,
            "error": None,
        }

    except (NGBParseError, OSError, ValueError, zipfile.BadZipFile) as e:
        # NGBParseError: NGB parsing failures (corrupted files, unsupported format, etc.)
        # OSError: File I/O errors (missing files, permission denied, etc.)
        # ValueError: Invalid parameter values or data format issues
        # zipfile.BadZipFile: Invalid ZIP file structure
        processing_time = time.perf_counter() - start_time
        if not skip_errors:
            # Re-raise in strict mode so caller can surface the error
            raise
        return {
            "file": str(file_p),
            "status": "error",
            "rows": None,
            "columns": None,
            "sample_name": None,
            "processing_time": processing_time,
            "error": f"{type(e).__name__}: {e!s}",
        }


class BatchProcessor:
    """High-performance batch processing for multiple NGB files.

    Provides parallel processing, progress tracking, error handling, and
    flexible output formats for processing collections of NGB files.

    Examples:
    >>> from pyngb.batch import BatchProcessor
    >>>
    >>> processor = BatchProcessor(max_workers=4)
    >>> results = processor.process_directory("./data/", output_format="parquet")
    >>> print(f"Processed {len(results)} files")
    >>>
    >>> # Custom processing with error handling
    >>> results = processor.process_files(
    ...     file_list,
    ...     output_dir="./output/",
    ...     skip_errors=True
    ... )
    """

    def __init__(self, max_workers: int | None = None, verbose: bool = True):
        """Initialize batch processor.

        Args:
            max_workers: Maximum number of parallel processes (default: CPU count)
            verbose: Whether to show progress information
        """
        self.max_workers = max_workers
        self.verbose = verbose
        self._setup_logging()

    def _setup_logging(self) -> None:
        """Configure logging for batch processing without altering global config."""
        has_real_handler = any(
            not isinstance(h, logging.NullHandler) for h in logger.handlers
        )
        if self.verbose and not has_real_handler:
            handler = logging.StreamHandler()
            handler.setFormatter(
                logging.Formatter(
                    "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
                )
            )
            logger.addHandler(handler)
            logger.setLevel(logging.INFO)

    def process_directory(
        self,
        directory: str | Path,
        pattern: str | Sequence[str] = DEFAULT_PATTERNS,
        output_format: str = "parquet",
        output_dir: str | Path | None = None,
        skip_errors: bool = True,
    ) -> list[BatchResult]:
        """Process all NGB files in a directory.

        Args:
            directory: Directory containing NGB files
            pattern: File pattern to match, or several (default:
                :data:`DEFAULT_PATTERNS`, every type of sample measurement)
            output_format: Output format ("parquet", "csv", "both")
            output_dir: Output directory (default: same as input)
            skip_errors: Whether to continue processing if individual files fail

        Returns:
            List of processing results with status and metadata

        Examples:
            >>> processor = BatchProcessor()
            >>> results = processor.process_directory(
            ...     "./experiments/",
            ...     output_format="both",
            ...     skip_errors=True
            ... )
            >>>
            >>> # Check for errors
            >>> errors = [r for r in results if r['status'] == 'error']
            >>> print(f"Failed to process {len(errors)} files")
        """
        directory = Path(directory)
        if not directory.exists():
            raise FileNotFoundError(f"Directory not found: {directory}")

        # Find all matching files
        files = _matching_files(directory, pattern)
        if not files:
            logger.warning(
                f"No files matching pattern '{pattern}' found in {directory}"
            )
            return []

        logger.info(f"Found {len(files)} files to process")

        return self.process_files(
            files,  # type: ignore[arg-type]
            output_format=output_format,
            output_dir=output_dir or directory,
            skip_errors=skip_errors,
        )

    def process_files(
        self,
        files: list[str | Path],
        output_format: str = "parquet",
        output_dir: str | Path | None = None,
        skip_errors: bool = True,
    ) -> list[BatchResult]:
        """Process a list of NGB files with parallel execution.

        Args:
            files: List of file paths to process
            output_format: Output format ("parquet", "csv", "both")
            output_dir: Output directory
            skip_errors: Whether to continue if individual files fail

        Returns:
            List of processing results
        """
        if not files:
            return []

        output_dir = Path(output_dir) if output_dir else Path.cwd()
        output_dir.mkdir(parents=True, exist_ok=True)

        results = []
        start_time = time.perf_counter()

        if self.max_workers == 1:
            # Sequential processing for debugging
            for file_path in files:
                result = _process_single_file_worker(
                    file_path, output_format, output_dir, skip_errors
                )
                results.append(result)
                if self.verbose:
                    self._log_progress(len(results), len(files), start_time)
        else:
            # Parallel processing
            # Use 'spawn' to avoid fork-safety issues with PyArrow/Polars
            with ProcessPoolExecutor(
                max_workers=self.max_workers,
                mp_context=mp.get_context("spawn"),
            ) as executor:
                # Submit all tasks
                future_to_file = {
                    executor.submit(
                        _process_single_file_worker,
                        file_path,
                        output_format,
                        output_dir,
                        skip_errors,
                    ): file_path
                    for file_path in files
                }

                # Collect results as they complete
                result_by_future: dict[Future[BatchResult], BatchResult] = {}
                for future in as_completed(future_to_file):
                    src = future_to_file[future]
                    try:
                        result = future.result()
                    except Exception as e:
                        if not skip_errors:
                            # Strict mode: surface the failure instead of
                            # recording it. Workers re-raise when strict, so
                            # the exception arrives here via future.result().
                            for pending in future_to_file:
                                pending.cancel()
                            logger.error("Failed to process %s in strict mode", src)
                            raise
                        # Broad catch is intentional: this is a subprocess boundary,
                        # and any unhandled worker failure must become an error record
                        # so the rest of the batch can continue. logger.exception
                        # preserves the traceback for post-mortem debugging.
                        result = {
                            "file": str(src),
                            "status": "error",
                            "rows": None,
                            "columns": None,
                            "sample_name": None,
                            "processing_time": 0.0,
                            "error": f"{type(e).__name__}: {e!s}",
                        }
                        logger.exception("Failed to process %s", src)
                    result_by_future[future] = result

                    if self.verbose:
                        self._log_progress(
                            len(result_by_future), len(files), start_time
                        )

                # Return results in input order (matching sequential mode);
                # future_to_file preserves submission order.
                results.extend(result_by_future[f] for f in future_to_file)

        self._log_summary(results, start_time)
        return results

    # Note: per-file processing moved to module-level worker to be multiprocessing-safe

    def _log_progress(self, completed: int, total: int, start_time: float) -> None:
        """Log processing progress."""
        if (
            completed % 10 == 0 or completed == total
        ):  # Log every 10 files or at completion
            elapsed = time.perf_counter() - start_time
            rate = completed / elapsed if elapsed > 0 else 0
            eta = (total - completed) / rate if rate > 0 else 0

            logger.info(
                f"Progress: {completed}/{total} ({completed / total * 100:.1f}%) "
                f"- Rate: {rate:.1f} files/sec - ETA: {eta:.0f}s"
            )

    def _log_summary(self, results: list[BatchResult], start_time: float) -> None:
        """Log processing summary."""
        total_time = time.perf_counter() - start_time
        successful = sum(1 for r in results if r["status"] == "success")
        failed = len(results) - successful

        total_rows = sum(r["rows"] or 0 for r in results if r["rows"])
        avg_rate = len(results) / total_time if total_time > 0 else 0

        logger.info(
            f"Batch processing completed in {total_time:.1f}s:\n"
            f"  Successful: {successful}\n"
            f"  Failed: {failed}\n"
            f"  Total rows processed: {total_rows:,}\n"
            f"  Average rate: {avg_rate:.1f} files/sec"
        )


class NGBDataset:
    """Dataset management for collections of NGB files.

    Provides high-level operations for managing and analyzing
    collections of NGB files including metadata aggregation,
    summary statistics, and batch operations.

    Examples:
    >>> from pyngb.batch import NGBDataset
    >>>
    >>> # Create dataset from directory
    >>> dataset = NGBDataset.from_directory("./experiments/")
    >>>
    >>> # Get overview
    >>> summary = dataset.summary()
    >>> print(f"Dataset contains {len(dataset)} files")
    >>>
    >>> # Export metadata
    >>> dataset.export_metadata("experiment_summary.csv")
    >>>
    >>> # Filter by criteria
    >>> polymer_samples = dataset.filter_by_metadata(
    ...     lambda meta: 'polymer' in meta.get('material', '').lower()
    ... )
    """

    def __init__(self, files: list[Path]):
        """Initialize dataset with file list.

        Args:
            files: List of NGB file paths
        """
        self.files = files
        self._metadata_cache: dict[str, FileMetadata] = {}

    @classmethod
    def from_directory(
        cls, directory: str | Path, pattern: str | Sequence[str] = DEFAULT_PATTERNS
    ) -> NGBDataset:
        """Create dataset from directory.

        Args:
            directory: Directory containing NGB files
            pattern: File pattern to match, or several (default:
                :data:`DEFAULT_PATTERNS`, every type of sample measurement)

        Returns:
            NGBDataset instance
        """
        directory = Path(directory)
        return cls(_matching_files(directory, pattern))

    def __len__(self) -> int:
        """Return number of files in dataset."""
        return len(self.files)

    def __repr__(self) -> str:
        return f"<NGBDataset: {len(self.files)} files>"

    def summary(
        self,
    ) -> dict[str, int | float | list[str] | tuple[float, float] | None]:
        """Generate dataset summary statistics.

        Returns:
            Dictionary with summary information
        """
        if not self.files:
            return {"file_count": 0}

        # Load all metadata (cached)
        all_metadata = []
        for file_path in self.files:
            try:
                metadata = self._get_metadata(file_path)
                all_metadata.append(metadata)
            except Exception as e:
                logger.warning(f"Failed to load metadata for {file_path}: {e}")

        if not all_metadata:
            return {"file_count": len(self.files), "loadable_files": 0}

        # Extract statistics
        instruments = [m.get("instrument", "Unknown") for m in all_metadata]
        operators = [m.get("operator", "Unknown") for m in all_metadata]
        materials = [m.get("material", "Unknown") for m in all_metadata]

        sample_masses = [
            float(mass)
            for m in all_metadata
            if (mass := m.get("sample_mass")) is not None
        ]

        return {
            "file_count": len(self.files),
            "loadable_files": len(all_metadata),
            "unique_instruments": list(set(instruments)),
            "unique_operators": list(set(operators)),
            "unique_materials": list(set(materials)),
            "sample_mass_range": (min(sample_masses), max(sample_masses))
            if sample_masses
            else None,
            "avg_sample_mass": sum(sample_masses) / len(sample_masses)
            if sample_masses
            else None,
        }

    def export_metadata(self, output_path: str | Path, format: str = "csv") -> None:
        """Export metadata for all files.

        Args:
            output_path: Output file path
            format: Output format ("csv", "json", "parquet")
        """
        all_metadata = []

        for file_path in self.files:
            try:
                metadata = self._get_metadata(file_path)
                # Flatten metadata for tabular export
                flat_meta = {
                    "file_path": str(file_path),
                    "file_name": file_path.name,
                    **metadata,
                }
                all_metadata.append(flat_meta)
            except Exception as e:
                logger.warning(f"Failed to load metadata for {file_path}: {e}")
                all_metadata.append(
                    {
                        "file_path": str(file_path),
                        "file_name": file_path.name,
                        "error": str(e),
                    }
                )

        if not all_metadata:
            logger.warning("No metadata to export")
            return

        # Convert to DataFrame for export
        df = pl.DataFrame(all_metadata)

        output_path = Path(output_path)
        if format.lower() == "csv":
            # Flatten nested data for CSV compatibility
            df_flattened = self._flatten_dataframe_for_csv(df)
            df_flattened.write_csv(output_path)
        elif format.lower() == "json":
            df.write_json(output_path)
        elif format.lower() == "parquet":
            df.write_parquet(output_path)
        else:
            raise ValueError(f"Unsupported format: {format}")

        logger.info(f"Exported metadata for {len(all_metadata)} files to {output_path}")

    def _flatten_dataframe_for_csv(self, df: pl.DataFrame) -> pl.DataFrame:
        """Flatten nested data structures for CSV export compatibility.

        Args:
            df: DataFrame with potentially nested data

        Returns:
            DataFrame with flattened data suitable for CSV export
        """
        import json

        # Create a new dataframe with flattened columns
        flattened_data = []

        for row in df.iter_rows(named=True):
            flattened_row = {}
            for key, value in row.items():
                if isinstance(value, (dict, list)):
                    # Convert nested structures to JSON strings
                    flattened_row[key] = (
                        json.dumps(value) if value is not None else None
                    )
                else:
                    flattened_row[key] = value
            flattened_data.append(flattened_row)

        return pl.DataFrame(flattened_data)

    def filter_by_metadata(
        self, predicate: Callable[[FileMetadata], bool]
    ) -> NGBDataset:
        """Filter dataset by metadata criteria.

        Args:
            predicate: Function that takes metadata dict and returns bool

        Returns:
            New NGBDataset with filtered files
        """
        filtered_files = []

        for file_path in self.files:
            try:
                metadata = self._get_metadata(file_path)
                if predicate(metadata):
                    filtered_files.append(file_path)
            except Exception as e:
                logger.warning(f"Failed to check metadata for {file_path}: {e}")

        return NGBDataset(filtered_files)

    def _get_metadata(self, file_path: Path) -> FileMetadata:
        """Get metadata for file with caching.

        Uses the parser's metadata-only mode: dataset operations never touch
        the measurement data, so streams 2/3 are not decoded. The resulting
        dict has the same shape as ``read_ngb(..., return_metadata=True)``,
        including the file hash.

        Args:
            file_path: Path to NGB file

        Returns:
            File metadata
        """
        cache_key = str(file_path)

        if cache_key not in self._metadata_cache:
            metadata = read_ngb_metadata(file_path)
            file_hash = get_hash(file_path)
            if file_hash is not None:
                metadata["file_hash"] = {
                    "file": Path(file_path).name,
                    "method": "BLAKE2b",
                    "hash": file_hash,
                }
            self._metadata_cache[cache_key] = metadata

        return self._metadata_cache[cache_key]


# Convenience functions
def process_directory(
    directory: str | Path,
    pattern: str | Sequence[str] = DEFAULT_PATTERNS,
    output_format: str = "parquet",
    max_workers: int | None = None,
) -> list[BatchResult]:
    """Process all NGB files in a directory.

    Convenience function for quick batch processing.

    Args:
        directory: Directory containing NGB files
        pattern: File pattern to match, or several (default:
            :data:`DEFAULT_PATTERNS`, every type of sample measurement)
        output_format: Output format ("parquet", "csv", "both")
        max_workers: Maximum parallel processes

    Returns:
        List of processing results

    Examples:
    >>> from pyngb.batch import process_directory
    >>>
    >>> results = process_directory("./data/", output_format="both")
    >>> successful = [r for r in results if r['status'] == 'success']
    >>> print(f"Successfully processed {len(successful)} files")
    """
    processor = BatchProcessor(max_workers=max_workers)
    return processor.process_directory(directory, pattern, output_format)


def process_files(
    files: list[str | Path],
    output_format: str = "parquet",
    max_workers: int | None = None,
) -> list[BatchResult]:
    """Process a list of NGB files.

    Convenience function for batch processing specific files.

    Args:
        files: List of file paths
        output_format: Output format ("parquet", "csv", "both")
        max_workers: Maximum parallel processes

    Returns:
        List of processing results
    """
    processor = BatchProcessor(max_workers=max_workers)
    return processor.process_files(files, output_format=output_format)
