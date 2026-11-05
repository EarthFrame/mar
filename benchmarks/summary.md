# MAR Benchmark Summary

Quick takeaways (median of repeats):

- **dickens**: create speedup (mar zstd vs tar none): **0.70×**
- **dickens**: create speedup (mar zstd vs tar gzip): **11.06×**
- **dickens**: extract speedup (mar zstd vs tar none): **0.99×**
- **dickens**: extract speedup (mar zstd vs tar gzip): **2.23×**
- **linux-6.18.5**: create speedup (mar zstd vs tar none): **6.67×**
- **linux-6.18.5**: create speedup (mar zstd vs tar gzip): **11.50×**
- **linux-6.18.5**: extract speedup (mar zstd vs tar none): **2.04×**
- **linux-6.18.5**: extract speedup (mar zstd vs tar gzip): **2.71×**
- **numpy-2.4.1**: create speedup (mar zstd vs tar none): **2.74×**
- **numpy-2.4.1**: create speedup (mar zstd vs tar gzip): **4.05×**
- **numpy-2.4.1**: extract speedup (mar zstd vs tar none): **1.43×**
- **numpy-2.4.1**: extract speedup (mar zstd vs tar gzip): **1.67×**
- **webster**: create speedup (mar zstd vs tar none): **0.52×**
- **webster**: create speedup (mar zstd vs tar gzip): **7.17×**
- **webster**: extract speedup (mar zstd vs tar none): **1.22×**
- **webster**: extract speedup (mar zstd vs tar gzip): **3.47×**

Notes:
- TAR “get” is simulated with `tar -xOf` and is not true random access.
- Redaction metrics are reported as N/A until the CLI supports redaction.
- Raw per-run data: `benchmarks/scratch_easy/raw_runs.csv`
