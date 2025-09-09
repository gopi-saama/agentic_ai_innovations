"""
Fixed Collaboration Metrics Query

This file provides the corrected Cypher query for get_collaboration_metrics 
that resolves the "Invalid input 'WHERE'" syntax error.
"""

def get_fixed_collaboration_metrics_query():
    """
    Returns the corrected Cypher query for collaboration metrics
    that fixes the syntax error with WHERE clause in NOT EXISTS.
    """
    return """
        MATCH (a:Author {name: $author_name})
        OPTIONAL MATCH (a)-[:AUTHORED]->(p:Paper)<-[:AUTHORED]-(collaborator:Author)
        WHERE collaborator.name <> $author_name
        WITH a, collaborator, COUNT(p) as collaboration_count
        WHERE collaborator IS NOT NULL
        RETURN a.name as author_name,
               COALESCE(COUNT(collaborator), 0) as unique_collaborators,
               COALESCE(SUM(collaboration_count), 0) as total_collaborations,
               COALESCE(MAX(collaboration_count), 0) as max_collaborations_with_single_author,
               CASE WHEN COUNT(collaborator) > 0 
                    THEN ROUND(AVG(collaboration_count * 1.0), 2) 
                    ELSE 0.0 
               END as avg_collaborations_per_collaborator
        UNION
        MATCH (a:Author {name: $author_name})
        WHERE NOT EXISTS((a)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(:Author))
           OR NOT EXISTS {
               MATCH (a)-[:AUTHORED]->(:Paper)<-[:AUTHORED]-(other:Author)
               WHERE other.name <> $author_name
           }
        RETURN a.name as author_name,
               0 as unique_collaborators,
               0 as total_collaborations,
               0 as max_collaborations_with_single_author,
               0.0 as avg_collaborations_per_collaborator
        """

# Usage example
if __name__ == "__main__":
    print("Fixed Collaboration Metrics Query:")
    print(get_fixed_collaboration_metrics_query())
