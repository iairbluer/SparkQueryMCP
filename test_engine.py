"""
Test Script for Spark Query Engine

This script demonstrates and tests the SparkQueryEngine functionality
by executing various SQL queries on the emp.json sample data file.
"""

import json
import logging
from engine import SparkQueryEngine

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def print_results(query_description: str, results: str):
    """
    Pretty print query results.
    
    Args:
        query_description (str): Description of the query
        results (str): JSON string of query results
    """
    print("\n" + "=" * 80)
    print(f"TEST: {query_description}")
    print("=" * 80)
    
    try:
        results_list = json.loads(results)
        print(f"Results: {len(results_list)} rows")
        print(json.dumps(results_list, indent=2))
    except json.JSONDecodeError:
        print(f"Results: {results}")
    
    print("=" * 80 + "\n")


def main():
    """
    Main test function that runs various queries against the emp.json file.
    """
    print("\n" + "#" * 80)
    print("# Spark Query Engine - Test Suite")
    print("#" * 80 + "\n")
    
    # Initialize the query engine
    logger.info("Initializing SparkQueryEngine...")
    engine = SparkQueryEngine()
    
    # Test data file
    json_file = "emp.json"
    
    try:
        # Test 1: Select all records (limited)
        print_results(
            "Get first 5 employees",
            engine.query_json(json_file, "SELECT * FROM data LIMIT 5")
        )
        
        # Test 2: Filter by salary
        print_results(
            "Employees with salary > 40000",
            engine.query_json(
                json_file,
                "SELECT FIRSTNME, LASTNAME, JOB, SALARY FROM data WHERE CAST(SALARY AS DOUBLE) > 40000"
            )
        )
        
        # Test 3: Filter by job title
        print_results(
            "Find all managers",
            engine.query_json(
                json_file,
                "SELECT FIRSTNME, LASTNAME, JOB, WORKDEPT FROM data WHERE JOB LIKE '%MANAGER%'"
            )
        )
        
        # Test 4: Group by department
        print_results(
            "Average salary by department",
            engine.query_json(
                json_file,
                """
                SELECT WORKDEPT, 
                       ROUND(AVG(CAST(SALARY AS DOUBLE)), 2) as avg_salary,
                       COUNT(*) as employee_count
                FROM data 
                GROUP BY WORKDEPT
                ORDER BY avg_salary DESC
                """
            )
        )
        
        # Test 5: Top earners
        print_results(
            "Top 3 highest paid employees",
            engine.query_json(
                json_file,
                """
                SELECT FIRSTNME, LASTNAME, JOB, SALARY 
                FROM data 
                ORDER BY CAST(SALARY AS DOUBLE) DESC 
                LIMIT 3
                """
            )
        )
        
        # Test 6: Filter by gender and department
        print_results(
            "Female employees in department A00",
            engine.query_json(
                json_file,
                """
                SELECT FIRSTNME, LASTNAME, JOB, SALARY 
                FROM data 
                WHERE SEX = 'F' AND WORKDEPT = 'A00'
                """
            )
        )
        
        # Test 7: Aggregate statistics
        print_results(
            "Overall salary statistics",
            engine.query_json(
                json_file,
                """
                SELECT 
                    COUNT(*) as total_employees,
                    ROUND(AVG(CAST(SALARY AS DOUBLE)), 2) as avg_salary,
                    ROUND(MIN(CAST(SALARY AS DOUBLE)), 2) as min_salary,
                    ROUND(MAX(CAST(SALARY AS DOUBLE)), 2) as max_salary,
                    ROUND(SUM(CAST(SALARY AS DOUBLE)), 2) as total_salary
                FROM data
                """
            )
        )
        
        # Test 8: Complex filter
        print_results(
            "Employees hired after 1970 with high salary",
            engine.query_json(
                json_file,
                """
                SELECT FIRSTNME, LASTNAME, HIREDATE, SALARY, JOB
                FROM data 
                WHERE HIREDATE > '1970-01-01' 
                  AND CAST(SALARY AS DOUBLE) > 35000
                ORDER BY HIREDATE
                """
            )
        )
        
        # Test 9: Count by job type
        print_results(
            "Employee count by job title",
            engine.query_json(
                json_file,
                """
                SELECT TRIM(JOB) as job_title, 
                       COUNT(*) as count
                FROM data 
                GROUP BY TRIM(JOB)
                ORDER BY count DESC
                """
            )
        )
        
        print("\n" + "#" * 80)
        print("# All tests completed successfully!")
        print("#" * 80 + "\n")
        
    except FileNotFoundError as e:
        logger.error(f"Test failed - File not found: {e}")
        print(f"\nERROR: Could not find {json_file}")
        print("Make sure emp.json is in the current directory.")
        
    except Exception as e:
        logger.error(f"Test failed with error: {e}", exc_info=True)
        print(f"\nERROR: Test failed - {str(e)}")
    
    finally:
        # Cleanup
        logger.info("Stopping SparkSession...")
        engine.stop()
        logger.info("Tests complete")


if __name__ == "__main__":
    main()
