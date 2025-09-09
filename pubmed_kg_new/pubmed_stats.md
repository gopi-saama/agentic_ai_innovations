# PubMed Data Statistics

*Generated on: pubmed_kg - 2025-09-04 12:36:21*

## Summary

- **Total files processed:** 1274
- **Total articles processed:** 38201553

## Field Statistics

| Field | Valid Values | Invalid/Missing Values | Valid % |
| ----- | ------------ | --------------------- | ------- |
| abstract | 26748659 | 11452894 | 70.02% |
| authors | 37443714 | 757839 | 98.02% |
| chemical_list | 17034526 | 21167027 | 44.59% |
| country | 38201202 | 351 | 100.00% |
| doi | 28344390 | 9857163 | 74.20% |
| grant_ids | 4931569 | 33269984 | 12.91% |
| journal_info | 38201553 | 0 | 100.00% |
| keywords | 11588691 | 26612862 | 30.34% |
| languages | 38201553 | 0 | 100.00% |
| medline_ta | 38201503 | 50 | 100.00% |
| mesh_terms | 32025822 | 6175731 | 83.83% |
| nlm_unique_id | 38201553 | 0 | 100.00% |
| pages | 36856032 | 1345521 | 96.48% |
| pmid | 38201553 | 0 | 100.00% |
| pubdate | 38201553 | 0 | 100.00% |
| publication_types | 38201533 | 20 | 100.00% |
| references | 11151454 | 27050099 | 29.19% |
| title | 38164330 | 37223 | 99.90% |
## Insights

- Fields with high missing values (< 50% valid):
  - `chemical_list`
  - `grant_ids`
  - `keywords`
  - `references`

- Fields with 100% valid values:
  - `journal_info`
  - `languages`
  - `nlm_unique_id`
  - `pmid`
  - `pubdate`


<!-- My problem 
Clinical study has a title and description., 

Problem statement -> Site selection! To find whether the author is competent to write the study. (Key Opinion Leader detection)
Input -> study design, author name, title and description.
Output -> author's total publication, publication as primary and secondary author, citations, collaborations. \
       -> similar author for the same TA and country. 

ENDGOAL -> this is the trial, this is the person and is he the competent person to write this trial?
how many publication as primary and secondary author? How many citations and how many he has collaborations he has done?

We have now PubMed KG. which has 70,777,545 nodes and 1,135,032,091 edges. We is the schema of it, we don't have the abstract_embeddings in place in the Paper node. But we will have it in the future. 

Here are some steps I'm thinking how we can do it, First for sample we take one oncology study paper from CT.gov and get the author name from it. Then we will find the author publication in pubmed KG we have. Next steps is to comeup with a query to find the author publication as primary and secondary author, citations, collaborations using the given schema. And maybe how to find the similar author for the same TA and country. In general how we can frame the solution to the problem maybe?

Write a llm code to discover the  
end question -> this is the trial, this is the person and is he the competent person to write this trial?
how many publication as primary and secondary author? How many citations and how many he has collaborations he has done?


My idea, 

We are recruiting a site for a trial based on the PI performance. 

+1-408-656-8283

CT 
1. Find oncology only trial papers in CT.gov
2. Get one of the author name from the trial paper.
3. Find the author publication in pubmed KG we have.
4. Get the embeddings for author publication. 


1. How many articles a person has written? -->
