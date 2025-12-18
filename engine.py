"""
Spark Query Engine Module

This module provides a SparkQueryEngine class that enables SQL queries on JSON files
using Apache Spark. It manages SparkSession lifecycle and handles query execution.
"""

import json
import logging
import os
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SparkQueryEngine:
    """
    A query engine that uses Apache Spark to execute SQL queries on JSON files.
    
    This class manages a SparkSession and provides methods to load JSON data
    and execute SQL queries against it.
    """
    
    _instance: Optional['SparkQueryEngine'] = None
    _spark: Optional[SparkSession] = None
    
    def __new__(cls):
        """Implement singleton pattern to ensure only one SparkSession exists."""
        if cls._instance is None:
            cls._instance = super(SparkQueryEngine, cls).__new__(cls)
        return cls._instance
    
    def __init__(self):
        """Initialize the SparkQueryEngine with a SparkSession."""
        if self._spark is None:
            logger.info("Initializing SparkSession...")
            self._spark = SparkSession.builder \
                .appName("SparkQueryMCP") \
                .master("local[*]") \
                .config("spark.sql.shuffle.partitions", "2") \
                .config("spark.ui.enabled", "false") \
                .getOrCreate()
            
            # Set log level to reduce Spark verbosity
            self._spark.sparkContext.setLogLevel("WARN")
            logger.info("SparkSession initialized successfully")
    
    @property
    def spark(self) -> SparkSession:
        """Get the SparkSession instance."""
        return self._spark
    
    def query_json(self, json_file: str, sql_query: str) -> str:
        """
        Load a JSON file into Spark and execute an SQL query on it.
        
        Args:
            json_file (str): Path to the JSON file to load
            sql_query (str): SQL query to execute on the data
            
        Returns:
            str: Query results formatted as a JSON string
            
        Raises:
            FileNotFoundError: If the JSON file doesn't exist
            ValueError: If the JSON file is invalid or empty
            AnalysisException: If the SQL query has syntax errors
            Exception: For other unexpected errors
        """
        try:
            # Validate file exists
            if not os.path.exists(json_file):
                error_msg = f"File not found: {json_file}"
                logger.error(error_msg)
                raise FileNotFoundError(error_msg)
            
            if not os.path.isfile(json_file):
                error_msg = f"Path is not a file: {json_file}"
                logger.error(error_msg)
                raise ValueError(error_msg)
            
            logger.info(f"Loading JSON file: {json_file}")
            
            # Load JSON file into Spark DataFrame
            # multiLine=True handles pretty-printed JSON arrays
            df = self.spark.read.option("multiLine", "true").json(json_file)
            
            # Check if DataFrame is empty
            if df.count() == 0:
                logger.warning(f"JSON file is empty: {json_file}")
                return json.dumps([], indent=2)
            
            logger.info(f"Loaded {df.count()} records from {json_file}")
            logger.info(f"Schema: {df.schema}")
            
            # Register DataFrame as temporary view
            df.createOrReplaceTempView("data")
            logger.info("Created temporary view 'data'")
            
            # Execute SQL query
            logger.info(f"Executing SQL query: {sql_query}")
            result_df = self.spark.sql(sql_query)
            
            # Print results for debugging
            logger.info("Query executed successfully. Results:")
            result_df.show(truncate=False)
            
            # Convert results to JSON
            json_results = [json.loads(row) for row in result_df.toJSON().collect()]
            result_json = json.dumps(json_results, indent=2)
            
            logger.info(f"Returned {len(json_results)} result rows")
            
            return result_json
            
        except FileNotFoundError as e:
            logger.error(f"File error: {str(e)}")
            raise
            
        except AnalysisException as e:
            error_msg = f"SQL query error: {str(e)}"
            logger.error(error_msg)
            raise AnalysisException(error_msg)
            
        except json.JSONDecodeError as e:
            error_msg = f"Invalid JSON in file {json_file}: {str(e)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
            
        except Exception as e:
            error_msg = f"Unexpected error: {str(e)}"
            logger.error(error_msg)
            raise Exception(error_msg)
    
    def stop(self):
        """Stop the SparkSession and release resources."""
        if self._spark is not None:
            logger.info("Stopping SparkSession...")
            self._spark.stop()
            self._spark = None
            logger.info("SparkSession stopped")
