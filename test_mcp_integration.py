"""
End-to-End Integration Tests for Spark Query MCP Server

This test suite validates the complete MCP server functionality including:
- Server initialization and tool listing
- Query execution through MCP protocol
- Error handling
- Various SQL query types
"""

import asyncio
import json
import logging
from typing import List, Dict, Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MCPTestClient:
    """Test client for MCP server integration testing."""
    
    def __init__(self, python_path: str, script_path: str):
        """
        Initialize the test client.
        
        Args:
            python_path: Path to Python interpreter
            script_path: Path to main.py server script
        """
        self.python_path = python_path
        self.script_path = script_path
        self.session: ClientSession | None = None
        self.server_params: StdioServerParameters | None = None
        # Async context manager returned by stdio_client
        self._client_ctx = None
    
    async def connect(self):
        """Establish connection to MCP server."""
        logger.info(f"Connecting to MCP server: {self.python_path} {self.script_path}")
        
        # Create server parameters for stdio transport
        self.server_params = StdioServerParameters(
            command=self.python_path,
            args=[self.script_path],
            env=None,
        )

        # Create stdio client connection (async context manager)
        self._client_ctx = stdio_client(self.server_params)

        # Connect and initialize session
        read_stream, write_stream = await self._client_ctx.__aenter__()
        self.session = ClientSession(read_stream, write_stream)

        await self.session.__aenter__()

        # Initialize the connection
        await self.session.initialize()

        logger.info("✓ Connected to MCP server successfully")
    
    async def disconnect(self):
        """Disconnect from MCP server."""
        if self.session is not None:
            await self.session.__aexit__(None, None, None)
            self.session = None

        if self._client_ctx is not None:
            await self._client_ctx.__aexit__(None, None, None)
            self._client_ctx = None

        logger.info("✓ Disconnected from MCP server")
    
    async def list_tools(self) -> List[Dict[str, Any]]:
        """
        List available tools from the server.
        
        Returns:
            List of tool definitions
        """
        logger.info("Listing available tools...")
        result = await self.session.list_tools()
        tools = result.tools
        logger.info(f"✓ Found {len(tools)} tool(s)")
        return tools
    
    async def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> str:
        """
        Call a tool on the server.
        
        Args:
            tool_name: Name of the tool to call
            arguments: Arguments to pass to the tool
            
        Returns:
            Tool response as string
        """
        logger.info(f"Calling tool: {tool_name}")
        logger.info(f"Arguments: {json.dumps(arguments, indent=2)}")
        
        result = await self.session.call_tool(tool_name, arguments)
        
        # Extract text content from result
        if result.content and len(result.content) > 0:
            response = result.content[0].text
            logger.info("✓ Tool call successful")
            return response
        else:
            raise ValueError("No content in tool response")


async def run_test_suite():
    """Run complete end-to-end test suite."""
    
    print("\n" + "=" * 80)
    print("SPARK QUERY MCP SERVER - END-TO-END INTEGRATION TESTS")
    print("=" * 80 + "\n")
    
    # Initialize test client
    client = MCPTestClient(
        python_path="./venv/bin/python",
        script_path="./main.py"
    )
    
    test_results = []
    
    try:
        # Test 1: Connect to server
        print("\n[TEST 1] Connecting to MCP server...")
        await client.connect()
        test_results.append(("Server Connection", True))
        print("✓ PASS\n")
        
        # Test 2: List tools
        print("\n[TEST 2] Listing available tools...")
        tools = await client.list_tools()
        assert len(tools) > 0, "No tools found"
        assert tools[0].name == "query_json_using_spark", f"Expected 'query_json_using_spark', got '{tools[0].name}'"
        print(f"✓ PASS - Found tool: {tools[0].name}\n")
        print(f"   Description: {tools[0].description}\n")
        test_results.append(("List Tools", True))
        
        # Test 3: Basic query - SELECT ALL
        print("\n[TEST 3] Basic query - Select all records (limited)...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "emp.json",
                "sql_query": "SELECT * FROM data LIMIT 3"
            }
        )
        data = json.loads(result)
        assert len(data) == 3, f"Expected 3 records, got {len(data)}"
        assert "FIRSTNME" in data[0], "Missing FIRSTNME field"
        print(f"✓ PASS - Retrieved {len(data)} records\n")
        test_results.append(("Basic SELECT Query", True))
        
        # Test 4: Filtering query
        print("\n[TEST 4] Filtering query - High salary employees...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "emp.json",
                "sql_query": "SELECT FIRSTNME, LASTNAME, SALARY FROM data WHERE CAST(SALARY AS DOUBLE) > 40000"
            }
        )
        data = json.loads(result)
        assert len(data) >= 3, f"Expected at least 3 high earners"
        for record in data:
            salary = float(record["SALARY"])
            assert salary > 40000, f"Salary {salary} is not > 40000"
        print(f"✓ PASS - Found {len(data)} employees with salary > 40000\n")
        test_results.append(("Filtering Query", True))
        
        # Test 5: Aggregation query
        print("\n[TEST 5] Aggregation query - Average salary by department...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "emp.json",
                "sql_query": """
                    SELECT WORKDEPT, 
                           ROUND(AVG(CAST(SALARY AS DOUBLE)), 2) as avg_salary,
                           COUNT(*) as count
                    FROM data 
                    GROUP BY WORKDEPT
                """
            }
        )
        data = json.loads(result)
        assert len(data) > 0, "No departments found"
        assert "avg_salary" in data[0], "Missing avg_salary field"
        assert "count" in data[0], "Missing count field"
        print(f"✓ PASS - Calculated averages for {len(data)} departments\n")
        test_results.append(("Aggregation Query", True))
        
        # Test 6: JOIN / Complex query
        print("\n[TEST 6] Complex query - Managers sorted by salary...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "emp.json",
                "sql_query": """
                    SELECT FIRSTNME, LASTNAME, JOB, SALARY
                    FROM data 
                    WHERE JOB LIKE '%MANAGER%'
                    ORDER BY CAST(SALARY AS DOUBLE) DESC
                """
            }
        )
        data = json.loads(result)
        assert len(data) > 0, "No managers found"
        # Verify sorting
        salaries = [float(record["SALARY"]) for record in data]
        assert salaries == sorted(salaries, reverse=True), "Results not properly sorted"
        print(f"✓ PASS - Found {len(data)} managers, properly sorted\n")
        test_results.append(("Complex Query with Sorting", True))
        
        # Test 7: Error handling - Invalid file
        print("\n[TEST 7] Error handling - Non-existent file...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "nonexistent.json",
                "sql_query": "SELECT * FROM data"
            }
        )
        assert "Error" in result or "not found" in result.lower(), "Expected error message"
        print("✓ PASS - Error handled gracefully\n")
        test_results.append(("Error Handling - File Not Found", True))
        
        # Test 8: Error handling - Invalid SQL
        print("\n[TEST 8] Error handling - Invalid SQL syntax...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "emp.json",
                "sql_query": "SELECT * FROM nonexistent_table"
            }
        )
        assert "Error" in result or "error" in result.lower(), "Expected error message"
        print("✓ PASS - SQL error handled gracefully\n")
        test_results.append(("Error Handling - Invalid SQL", True))
        
        # Test 9: Performance - Multiple queries
        print("\n[TEST 9] Performance - Multiple consecutive queries...")
        import time
        start_time = time.time()
        
        for i in range(5):
            result = await client.call_tool(
                "query_json_using_spark",
                {
                    "json_file": "emp.json",
                    "sql_query": f"SELECT * FROM data LIMIT {i+1}"
                }
            )
            data = json.loads(result)
            assert len(data) == i + 1, f"Expected {i+1} records"
        
        elapsed = time.time() - start_time
        print(f"✓ PASS - Executed 5 queries in {elapsed:.2f} seconds\n")
        test_results.append(("Performance - Multiple Queries", True))
        
        # Test 10: Edge case - Empty result
        print("\n[TEST 10] Edge case - Query with no results...")
        result = await client.call_tool(
            "query_json_using_spark",
            {
                "json_file": "emp.json",
                "sql_query": "SELECT * FROM data WHERE SALARY = '9999999'"
            }
        )
        data = json.loads(result)
        assert len(data) == 0, f"Expected empty result, got {len(data)} records"
        print("✓ PASS - Empty result handled correctly\n")
        test_results.append(("Edge Case - Empty Result", True))
        
    except Exception as e:
        logger.error(f"✗ TEST FAILED: {str(e)}", exc_info=True)
        test_results.append(("Last Test", False))
        
    finally:
        # Disconnect
        print("\n[CLEANUP] Disconnecting from server...")
        await client.disconnect()
        print("✓ DONE\n")
    
    # Print summary
    print("\n" + "=" * 80)
    print("TEST SUMMARY")
    print("=" * 80)
    
    passed = sum(1 for _, result in test_results if result)
    total = len(test_results)
    
    for test_name, result in test_results:
        status = "✓ PASS" if result else "✗ FAIL"
        print(f"{status:8} - {test_name}")
    
    print("\n" + "-" * 80)
    print(f"TOTAL: {passed}/{total} tests passed ({passed/total*100:.0f}%)")
    print("=" * 80 + "\n")
    
    return passed == total


async def main():
    """Main entry point for test suite."""
    success = await run_test_suite()
    
    if success:
        print("✓ All tests passed! MCP server is working correctly.\n")
        return 0
    else:
        print("✗ Some tests failed. Please review the errors above.\n")
        return 1


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    exit(exit_code)
