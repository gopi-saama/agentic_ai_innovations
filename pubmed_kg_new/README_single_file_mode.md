# PubMed Knowledge Graph - Single File Processing Mode

## Overview

This implementation provides a more efficient processing approach for PubMed XML files by processing one file at a time using multiple processes. This approach offers several advantages:

1. **Reduced memory pressure**: Only one file is loaded into memory at a time, rather than trying to process multiple files concurrently
2. **Better cache efficiency**: Working on a single file allows for better CPU cache utilization
3. **Simpler resource management**: Resources are focused on processing a single file before moving to the next one

## How It Works

The implementation in `pubmed_processor_single_file.py` follows this pattern:

1. **Serial file processing**: Files are processed one at a time in sequence
2. **Parallel article processing**: For each file, multiple processes handle article batches in parallel
3. **Batched database operations**: After processing, all results are batched for efficient database insertion

### Processing Flow:

```
For each XML file:
  1. Parse all articles from the file
  2. Split articles into batches
  3. Process each batch in parallel using multiple processes
     - Generate embeddings
     - Prepare data for Neo4j
  4. Collect all processed data
  5. Insert into Neo4j in batches
  6. Move to next file
```

## Configuration

To use the single-file processing mode, set `"single_file_mode": true` in your `config.json` file under the `processing` section.

## Benefits

- **Lower memory footprint**: Especially important for large XML files
- **Better cache locality**: Processing focused on a single file's data structure
- **More predictable resource usage**: Easier to monitor and manage system resources
- **Improved stability**: Less likely to encounter memory-related issues

## When to Use

This mode is particularly beneficial when:

- Processing very large XML files
- Running on systems with limited memory
- Experiencing performance issues with the standard multi-file approach
- Prioritizing system stability over maximum throughput


### /Users/gopinathbalu/Workspace/Office/agentic_ai_innovations/test_dir
### /Users/gopinathbalu/Workspace/Office/agentic_ai_innovations/pubmed_baseline2025