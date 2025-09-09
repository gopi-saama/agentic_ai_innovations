#!/usr/bin/env python3
"""
pubmed_stats.py - Load and analyze data from PubMed XML files

This script uses the pubmed_parser_xml.py module to load data from PubMed XML files
and print all values from a single article as an example.
"""

import os
import json
from pathlib import Path
import pubmed_parser_xml as ppx

def main():
    # Path to the PubMed XML files
    pubmed_dir = Path("/Users/gopinath.balu/Workspace/agentic_project/agentic_ai_innovations/pubmed_baseline2025")
    
    # Choose the first XML file in the directory
    xml_files = list(pubmed_dir.glob("*.xml.gz"))
    if not xml_files:
        print("No XML files found in the directory.")
        return
    
    # Use the first file for demonstration
    xml_file = xml_files[0]
    print(f"Processing file: {xml_file}")
    
    # Parse the XML file
    articles = ppx.parse_and_process_pubmed_xml(str(xml_file))
    
    if not articles:
        print("No articles found in the XML file.")
        return
    
    # Get the first article for demonstration
    article = articles[0]
    
    # Define fields we're collecting as a hardcoded list
    data_we_collect = [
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
        'pmid',
        'pubdate',
        'publication_types',
        'references',
        'title'
    ]
    
    # Print all values from the article
    print("\n=== ARTICLE DATA ===")
    print(f"Total articles in file: {len(articles)}")
    print(f"\nShowing data for article with PMID: {article.get('pmid', 'N/A')}")
    
    # Print a summary of all keys in the article
    print("\n=== AVAILABLE FIELDS ===")
    keys = sorted(article.keys())
    print(f"Total fields: {len(keys)}")
    print("Field names:")
    for i, key in enumerate(keys):
        print(f"  {i+1}. {key}")
    
    # Print the fields we're collecting
    print("\n=== FIELDS WE COLLECT ===")
    data_we_collect = sorted(data_we_collect)  # Sort for better readability
    print(f"Total fields we collect: {len(data_we_collect)}")
    print("Fields we collect:")
    for i, key in enumerate(data_we_collect):
        print(f"  {i+1}. {key}")
    
    # Print all fields and values in the article
    print("\n=== FIELD VALUES ===")
    for key, value in article.items():
        print(f"\n{key}:")
        
        # Format the output based on the data type
        if isinstance(value, list):
            if value and isinstance(value[0], dict):
                # Handle list of dictionaries (like authors)
                for i, item in enumerate(value[:5]):  # Show first 5 items
                    print(f"  [{i}]")
                    for k, v in item.items():
                        print(f"    {k}: {v}")
                if len(value) > 5:
                    print(f"  ... and {len(value) - 5} more items")
            else:
                # Handle regular lists
                for i, item in enumerate(value[:10]):  # Show first 10 items
                    print(f"  [{i}] {item}")
                if len(value) > 10:
                    print(f"  ... and {len(value) - 10} more items")
        elif isinstance(value, dict):
            # Handle dictionaries
            for k, v in value.items():
                print(f"  {k}: {v}")
        else:
            # Handle simple values
            print(f"  {value}")

if __name__ == "__main__":
    main()