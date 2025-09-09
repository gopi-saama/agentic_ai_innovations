#!/usr/bin/env python3
"""
pubmed_to_csv.py - Extract PubMed data and save it to a CSV file

This script uses the pubmed_parser_xml.py module to load data from PubMed XML files
and creates a CSV file with pmid as the first column, followed by all other fields
from the data_we_collect list. If a value is not available or valid, "null" is used.
"""

import os
import csv
import json
from pathlib import Path
import pubmed_parser_xml as ppx
from tqdm import tqdm

def flatten_value(value):
    """Convert complex values to string representation for CSV"""
    if value is None:
        return "null"
    elif isinstance(value, (list, dict)):
        # Convert to JSON string
        return json.dumps(value)
    else:
        # Return string representation
        return str(value)

def main():
    # Path to the PubMed XML files
    pubmed_dir = Path("/Users/gopinath.balu/Workspace/agentic_project/agentic_ai_innovations/pubmed_baseline2025")
    
    # Output CSV file
    csv_file = Path("/Users/gopinath.balu/Workspace/agentic_project/agentic_ai_innovations") / "pubmed_data.csv"
    
    # Limit the number of files to process (set to None to process all files)
    max_files = 1  # Set to a small number for testing, None for all files
    
    # Define fields we're collecting (ensure pmid is first)
    data_we_collect = [
        'pmid',  # Make sure PMID is first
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
    
    # Create and open the CSV file
    with open(csv_file, 'w', newline='', encoding='utf-8') as f:
        # Create the CSV writer with the fields
        writer = csv.DictWriter(f, fieldnames=data_we_collect, 
                                extrasaction='ignore', # Ignore extra fields
                                restval="null")  # Default value for missing fields
        
        # Write the header
        writer.writeheader()
        
        # Process each XML file with progress bar
        for xml_file in tqdm(xml_files, desc="Processing XML files", unit="file"):
            # Parse the XML file
            articles = ppx.parse_and_process_pubmed_xml(str(xml_file))
            
            if not articles:
                print(f"No articles found in {xml_file}.")
                continue
                
            # Process each article with nested progress bar
            for article in tqdm(articles, desc=f"Processing articles in {xml_file.name}", unit="article", leave=False):
                # Create a row with "null" for missing values
                row = {field: "null" for field in data_we_collect}
                
                # Update with available values
                for field in data_we_collect:
                    if field in article and article[field]:
                        row[field] = flatten_value(article[field])
                
                # Write the row
                writer.writerow(row)
    
    print(f"CSV file created: {csv_file}")
    print(f"Total number of XML files processed: {len(xml_files)}")

if __name__ == "__main__":
    main()