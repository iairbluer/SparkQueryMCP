"""
MCP Server Module

This module provides an MCP server that exposes the Spark query engine
as a tool that can be used through the Model Context Protocol.
"""

import logging
from typing import Any

from mcp.server import Server
from mcp.types import Tool, TextContent

from engine import SparkQueryEngine

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Create MCP server instance
server = Server("spark-query-mcp")

# Initialize query engine
query_engine = SparkQueryEngine()


@server.list_tools()
async def list_tools() -> list[Tool]:
    """
    List all available tools provided by this MCP server.
    
    Returns:
        list[Tool]: A list of available tools
    """
    return [
        Tool(
            name="query_json_using_spark",
            description="Execute SQL queries on JSON files using Apache Spark. "
                       "The JSON data is loaded into a temporary view named 'data' "
                       "which can be queried using standard SQL syntax.",
            inputSchema={
                "type": "object",
                "properties": {
                    "json_file": {
                        "type": "string",
                        "description": "Path to the JSON file to query. Can be absolute or relative path."
                    },
                    "sql_query": {
                        "type": "string",
                        "description": "SQL query to execute on the data. Use 'data' as the table name. "
                                     "Example: 'SELECT * FROM data WHERE age > 25'"
                    }
                },
                "required": ["json_file", "sql_query"]
            }
        )
    ]


@server.call_tool()
async def call_tool(name: str, arguments: Any) -> list[TextContent]:
    """
    Handle tool calls from MCP clients.
    
    Args:
        name (str): Name of the tool to call
        arguments (Any): Arguments passed to the tool
        
    Returns:
        list[TextContent]: Results of the tool execution
        
    Raises:
        ValueError: If the tool name is unknown
    """
    if name != "query_json_using_spark":
        raise ValueError(f"Unknown tool: {name}")
    
    try:
        # Extract parameters
        json_file = arguments.get("json_file")
        sql_query = arguments.get("sql_query")
        
        # Validate parameters
        if not json_file:
            return [TextContent(
                type="text",
                text="Error: 'json_file' parameter is required"
            )]
        
        if not sql_query:
            return [TextContent(
                type="text",
                text="Error: 'sql_query' parameter is required"
            )]
        
        logger.info(f"Executing query on file: {json_file}")
        logger.info(f"SQL query: {sql_query}")
        
        # Execute query using the engine
        result = query_engine.query_json(json_file, sql_query)
        
        # Return results
        return [TextContent(
            type="text",
            text=result
        )]
        
    except FileNotFoundError as e:
        error_msg = f"File not found: {str(e)}"
        logger.error(error_msg)
        return [TextContent(
            type="text",
            text=f"Error: {error_msg}"
        )]
        
    except ValueError as e:
        error_msg = f"Invalid input: {str(e)}"
        logger.error(error_msg)
        return [TextContent(
            type="text",
            text=f"Error: {error_msg}"
        )]
        
    except Exception as e:
        error_msg = f"Query execution failed: {str(e)}"
        logger.error(error_msg)
        return [TextContent(
            type="text",
            text=f"Error: {error_msg}"
        )]
