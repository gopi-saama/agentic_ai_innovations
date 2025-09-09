#!/usr/bin/env python3
"""
pubmed_count_stats.py - Count valid and invalid values in PubMed data

This script analyzes PubMed XML files to count how many articles have valid values 
for each key in the data_we_collect list, as well as how many have null/missing values.
It also reports the total number of files and articles processed.

The script uses multiprocessing to leverage all available CPUs and outputs results 
both to the console and to a markdown file for easy sharing.
"""

import os
import json
import datetime as dt
import multiprocessing as mp
from pathlib import Path
import pubmed_parser_xml as ppx
from tqdm import tqdm
from collections import Counter, defaultdict
from functools import partial

# Get current time for report timestamp
import_time = dt.datetime.now()

# Get maximum available CPU count
CPU_COUNT = mp.cpu_count()

# Helper function for defaultdict to avoid lambda pickling issues
def default_field_dict():
    return {'valid': 0, 'invalid': 0}

def process_xml_file(xml_file, data_we_collect):
    """Process a single XML file and return its statistics"""
    file_stats = {
        'articles_count': 0,
        'fields': defaultdict(default_field_dict)
    }
    
    # Parse the XML file
    articles = ppx.parse_and_process_pubmed_xml(str(xml_file))
    
    if not articles:
        return file_stats
    
    # Update article count
    file_stats['articles_count'] = len(articles)
    
    # Process each article
    for article in articles:
        # Count valid and invalid values for each field
        for field in data_we_collect:
            if field in article and article[field] and article[field] != "null":
                # Check if the value is actually valid (not empty list, etc.)
                if isinstance(article[field], list) and not article[field]:
                    file_stats['fields'][field]['invalid'] += 1
                elif isinstance(article[field], dict) and not article[field]:
                    file_stats['fields'][field]['invalid'] += 1
                else:
                    file_stats['fields'][field]['valid'] += 1
            else:
                file_stats['fields'][field]['invalid'] += 1
                
    return file_stats

def combine_stats(results, data_we_collect):
    """Combine statistics from multiple processes"""
    combined_stats = {
        'total_files': len(results),
        'total_articles': 0,
        'fields': defaultdict(default_field_dict)
    }
    
    # Combine all results
    for result in results:
        combined_stats['total_articles'] += result['articles_count']
        
        # Combine field statistics
        for field in data_we_collect:
            combined_stats['fields'][field]['valid'] += result['fields'][field]['valid']
            combined_stats['fields'][field]['invalid'] += result['fields'][field]['invalid']
    
    return combined_stats

def main():
    # Path to the PubMed XML files
    pubmed_dir = Path("/Users/gopinath.balu/Workspace/agentic_project/agentic_ai_innovations/pubmed_baseline2025")
    
    # Output markdown file
    output_file = Path("/Users/gopinath.balu/Workspace/agentic_project/agentic_ai_innovations") / "pubmed_stats.md"

    # Limit the number of files to process (set to None to process all files)
    max_files = None  # Set to a small number for testing, None for all files
    
    # Define fields we're collecting (same as in pubmed_to_csv.py)
    data_we_collect = [
        'pmid',
        'abstract', 
        'authors',
        'chemical_list', 
        'country',
        'doi',
        'grant_ids',
        'journal_info',
        'keywords',
        'languages',
        'medline_ta',
        'mesh_terms',
        'nlm_unique_id',
        'pages',
        'pubdate',
        'publication_types',
        'references',
        'title'
    ]
    
    # Choose the XML files in the directory
    xml_files = list(pubmed_dir.glob("*.xml.gz"))
    if not xml_files:
        print("No XML files found in the directory.")
        return
    
    # Limit the number of files if specified
    if max_files is not None:
        xml_files = xml_files[:max_files]
        print(f"Found {len(xml_files)} XML files (limited to {max_files} for testing).")
    else:
        print(f"Found {len(xml_files)} XML files.")
    
    # Determine number of processes to use (use all available CPUs)
    num_processes = min(CPU_COUNT, len(xml_files))
    print(f"Using {num_processes} CPU cores for processing")
    
    # Process XML files in parallel
    process_func = partial(process_xml_file, data_we_collect=data_we_collect)
    
    # Use 'if __name__ == "__main__"' guard for multiprocessing
    # Process files in parallel
    results = []
    with mp.Pool(processes=num_processes) as pool:
        # Process files in parallel and show progress
        for result in tqdm(pool.imap_unordered(process_func, xml_files), 
                          total=len(xml_files), 
                          desc="Processing XML files", 
                          unit="file"):
            results.append(result)
    
    # Combine statistics from all processes
    stats = combine_stats(results, data_we_collect)
    
    # Generate statistics text for both console and markdown
    field_stats = []
    for field in sorted(data_we_collect):
        valid = stats['fields'][field]['valid']
        invalid = stats['fields'][field]['invalid']
        total = valid + invalid
        percent = (valid / total * 100) if total > 0 else 0
        field_stats.append({
            'field': field,
            'valid': valid,
            'invalid': invalid,
            'percent': percent
        })
    
    # Print statistics to console
    print("\n=== PUBMED DATA STATISTICS ===")
    print(f"Total files processed: {stats['total_files']}")
    print(f"Total articles processed: {stats['total_articles']}")
    
    # Field statistics (console)
    print("\n=== FIELD STATISTICS ===")
    print(f"{'Field':<20} {'Valid':<10} {'Invalid':<10} {'Valid %':<10}")
    print("-" * 50)
    
    for stat in field_stats:
        print(f"{stat['field']:<20} {stat['valid']:<10} {stat['invalid']:<10} {stat['percent']:.2f}%")
    
    # Save statistics to a JSON file
    stats_file = Path("/Users/gopinath.balu/Workspace/agentic_project/pubmed_kg/pubmed_stats.json")
    with open(stats_file, 'w', encoding='utf-8') as f:
        json.dump(stats, f, indent=2)
    
    # Write statistics to markdown file
    with open(output_file, 'w', encoding='utf-8') as md_file:
        # Write markdown header
        md_file.write("# PubMed Data Statistics\n\n")
        md_file.write(f"*Generated on: {Path.cwd().name} - {import_time.strftime('%Y-%m-%d %H:%M:%S')}*\n\n")
        
        # Write summary section
        md_file.write("## Summary\n\n")
        md_file.write(f"- **Total files processed:** {stats['total_files']}\n")
        md_file.write(f"- **Total articles processed:** {stats['total_articles']}\n\n")
        
        # Write field statistics as a table
        md_file.write("## Field Statistics\n\n")
        md_file.write("| Field | Valid Values | Invalid/Missing Values | Valid % |\n")
        md_file.write("| ----- | ------------ | --------------------- | ------- |\n")
        
        for stat in field_stats:
            md_file.write(f"| {stat['field']} | {stat['valid']} | {stat['invalid']} | {stat['percent']:.2f}% |\n")
        
        # Add insights section
        md_file.write("## Insights\n\n")
        md_file.write("- Fields with high missing values (< 50% valid):\n")
        low_valid_fields = [stat['field'] for stat in field_stats if stat['percent'] < 50]
        if low_valid_fields:
            for field in low_valid_fields:
                md_file.write(f"  - `{field}`\n")
        else:
            md_file.write("  - None\n")
            
        md_file.write("\n- Fields with 100% valid values:\n")
        full_valid_fields = [stat['field'] for stat in field_stats if stat['percent'] == 100]
        if full_valid_fields:
            for field in full_valid_fields:
                md_file.write(f"  - `{field}`\n")
        else:
            md_file.write("  - None\n")
    
    print(f"\nStatistics saved to JSON: {stats_file}")
    print(f"Markdown report saved to: {output_file}")

if __name__ == "__main__":
    # This guard is required for multiprocessing to work correctly on some platforms
    main()
