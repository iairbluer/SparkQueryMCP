"""
Main Entry Point for Spark Query MCP Server

This script starts the MCP server and makes it available through stdio transport.
It can be used with MCP Inspector or integrated into MCP-compatible applications.
"""

import asyncio
import logging

from mcp.server.stdio import stdio_server

from mcp_server import server

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    """
    Main entry point for the MCP server.
    
    Starts the server using stdio transport for communication with MCP clients.
    """
    logger.info("Starting Spark Query MCP Server...")
    
    try:
        async with stdio_server() as (read_stream, write_stream):
            logger.info("Server running on stdio transport")
            await server.run(
                read_stream,
                write_stream,
                server.create_initialization_options()
            )
    except Exception as e:
        logger.error(f"Server error: {str(e)}", exc_info=True)
        raise
    finally:
        logger.info("Server shutdown complete")


if __name__ == "__main__":
    logger.info("Spark Query MCP Server - Starting up")
    logger.info("Use MCP Inspector to test: npx @modelcontextprotocol/inspector python main.py")
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Server interrupted by user")
    except Exception as e:
        logger.error(f"Fatal error: {str(e)}", exc_info=True)
        exit(1)
