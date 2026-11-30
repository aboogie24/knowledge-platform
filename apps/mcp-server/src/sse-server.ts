/**
 * Knowledge Platform MCP Server - Streamable HTTP Transport
 * 
 * HTTP server for MCP over Streamable HTTP.
 * Used for deployment in Kubernetes where stdio isn't available.
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
  Tool,
} from "@modelcontextprotocol/sdk/types.js";
import { MeiliSearch } from "meilisearch";
import { createServer, IncomingMessage, ServerResponse } from "http";
import { parse } from "url";
import { createHash, randomUUID, timingSafeEqual } from "crypto";
import { pino, type LevelWithSilent } from "pino";
import { READ_ONLY, callGraphTool, graphEnabled, graphTools, isGraphTool } from "./graph.js";

// Configuration
const config = {
  meilisearchUrl: process.env.MEILISEARCH_URL || "http://localhost:7700",
  meilisearchApiKey: process.env.MEILISEARCH_API_KEY || "",
  indexName: process.env.MEILI_INDEX_NAME || "documents",
  chunksIndexName: process.env.MEILI_INDEX_NAME 
    ? `${process.env.MEILI_INDEX_NAME}_chunks` 
    : "documents_chunks",
  port: parseInt(process.env.PORT || "3000"),
  // Clients must send "Authorization: Bearer <token>" to use /mcp. Empty: the endpoint is open to anyone who can reach it.
  authToken: (process.env.MCP_AUTH_TOKEN || "").trim(),
  logLevel: (process.env.LOG_LEVEL || "info") as LevelWithSilent,
};

// Logger
const logger = pino({
  level: config.logLevel,
});

// Meilisearch client
const meili = new MeiliSearch({
  host: config.meilisearchUrl,
  apiKey: config.meilisearchApiKey,
});

// Tool definitions
const searchTools: Tool[] = [
  {
    name: "search_docs",
    description: "Search the knowledge base for documents matching a query.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string", description: "Search query" },
        limit: { type: "number", description: "Max results (default: 10)" },
        tags: { type: "array", items: { type: "string" }, description: "Filter by tags" },
      },
      required: ["query"],
    },
  },
  {
    name: "search_chunks",
    description: "Search document chunks for granular results.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string", description: "Search query" },
        limit: { type: "number", description: "Max chunks (default: 10)" },
        document_id: { type: "string", description: "Filter to specific document" },
      },
      required: ["query"],
    },
  },
  {
    name: "get_document",
    description: "Retrieve a specific document by ID.",
    inputSchema: {
      type: "object",
      properties: {
        id: { type: "string", description: "Document ID or path" },
      },
      required: ["id"],
    },
  },
  {
    name: "lookup_decision",
    description: "Look up why a technology/pattern is or isn't used.",
    inputSchema: {
      type: "object",
      properties: {
        question: { type: "string", description: "Question about a decision" },
      },
      required: ["question"],
    },
  },
];

// Everything offered only reads, and says so, so a client can run it without asking its user each time.
// The graph tools are listed only when the Graph API is configured.
const tools: Tool[] = [...searchTools, ...(graphEnabled ? graphTools : [])].map((tool) => ({ ...tool, annotations: READ_ONLY }));

// Tool handlers
/** How many words of the page a search result shows around the match. */
const SNIPPET_WORDS = 60;
/** The most of one page returned by get_document. A longer page is cut and says so; search_chunks reaches the rest. */
const DOCUMENT_CHARS = 15000;

/** The passage around the match; the page's description when the index returns no text (an index set up before content was returned). */
function snippetOf(hit: any): string {
  return hit._formatted?.content || hit._formatted?.description || hit.description || "";
}

/** A document with its text, cut to a size a client can take in one answer. */
function wholeDocument(doc: any) {
  if (typeof doc?.content !== "string") {
    return { ...doc, note: "This index does not return page text yet. Restart the ingestion worker so it updates the index settings." };
  }
  if (doc.content.length <= DOCUMENT_CHARS) return doc;
  return { ...doc, content: doc.content.slice(0, DOCUMENT_CHARS), truncated: true, note: `The page is ${doc.content.length} characters long; this is the first ${DOCUMENT_CHARS}. Use search_chunks with document_id to find a passage further in.` };
}

async function handleSearchDocs(args: { query: string; limit?: number; tags?: string[] }) {
  const { query, limit = 10, tags } = args;
  const index = meili.index(config.indexName);
  
  const searchParams: any = {
    limit: Math.min(limit, 50),
    attributesToHighlight: ["content", "title"],
    highlightPreTag: "**",
    highlightPostTag: "**",
    // A short passage around the match, not the whole page.
    attributesToCrop: ["content"],
    cropLength: SNIPPET_WORDS,
    attributesToRetrieve: ["id", "title", "path", "description", "tags", "source_url", "updated_at"],
  };
  
  if (tags?.length) {
    searchParams.filter = tags.map((t) => `tags = "${t}"`).join(" OR ");
  }
  
  const results = await index.search(query, searchParams);
  
  return {
    total: results.estimatedTotalHits,
    results: results.hits.map((hit: any) => ({
      id: hit.id,
      title: hit.title,
      path: hit.path,
      tags: hit.tags || [],
      source_url: hit.source_url,
      snippet: snippetOf(hit),
    })),
  };
}

async function handleSearchChunks(args: { query: string; limit?: number; document_id?: string }) {
  const { query, limit = 10, document_id } = args;
  const index = meili.index(config.chunksIndexName);
  
  const searchParams: any = { limit };
  if (document_id) searchParams.filter = `document_id = "${document_id}"`;
  
  const results = await index.search(query, searchParams);
  
  return {
    total: results.estimatedTotalHits,
    chunks: results.hits,
  };
}

async function handleGetDocument(args: { id: string }) {
  const index = meili.index(config.indexName);
  try {
    return wholeDocument(await index.getDocument(args.id));
  } catch {
    const results = await index.search("", { filter: `path = "${args.id}"`, limit: 1 });
    if (results.hits.length) return wholeDocument(results.hits[0]);
    throw new Error(`Document not found: ${args.id}`);
  }
}

async function handleLookupDecision(args: { question: string }) {
  const results = await handleSearchDocs({ query: args.question, limit: 5 });
  
  if (!results.results.length) {
    return { found: false, message: "No relevant decisions found." };
  }
  
  return {
    found: true,
    question: args.question,
    relevant_documents: results.results,
  };
}

// Create MCP server instance
function createMCPServer(): Server {
  const server = new Server(
    { name: "knowledge-platform", version: "0.1.0" },
    { capabilities: { tools: {} } }
  );

  server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools }));

  server.setRequestHandler(CallToolRequestSchema, async (request) => {
    const { name, arguments: args } = request.params;
    
    logger.info({ tool: name, args }, "Tool called");
    
    try {
      let result: any;
      if (isGraphTool(name)) {
        result = await callGraphTool(name, (args ?? {}) as Record<string, unknown>);
      } else switch (name) {
        case "search_docs":
          result = await handleSearchDocs(args as any);
          break;
        case "search_chunks":
          result = await handleSearchChunks(args as any);
          break;
        case "get_document":
          result = await handleGetDocument(args as any);
          break;
        case "lookup_decision":
          result = await handleLookupDecision(args as any);
          break;
        default:
          throw new Error(`Unknown tool: ${name}`);
      }
      
      return { content: [{ type: "text", text: JSON.stringify(result, null, 2) }] };
    } catch (error: any) {
      logger.error({ error: error.message, tool: name }, "Tool error");
      return { content: [{ type: "text", text: JSON.stringify({ error: error.message }) }], isError: true };
    }
  });

  return server;
}

// Transport auth: a single shared bearer token. Both sides are hashed first so the comparison takes the same
// time whatever was sent, and a token of the wrong length cannot be told apart from a wrong token.
const digest = (value: string) => createHash("sha256").update(value).digest();
function authorized(req: IncomingMessage): boolean {
  if (!config.authToken) return true;
  const header = req.headers.authorization || "";
  const match = /^Bearer\s+(.+)$/i.exec(Array.isArray(header) ? header[0] ?? "" : header);
  if (!match) return false;
  return timingSafeEqual(digest(match[1].trim()), digest(config.authToken));
}

// Session management for stateful connections
const sessions = new Map<string, { server: Server; transport: StreamableHTTPServerTransport }>();

async function handleMCPRequest(req: IncomingMessage, res: ServerResponse) {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;
  
  // Handle POST requests (new session or existing session)
  if (req.method === "POST") {
    // Check for existing session
    if (sessionId && sessions.has(sessionId)) {
      const session = sessions.get(sessionId)!;
      await session.transport.handleRequest(req, res);
      return;
    }
    
    // New session - create server and transport
    const server = createMCPServer();
    const transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      onsessioninitialized: (newSessionId) => {
        logger.info({ sessionId: newSessionId }, "Session initialized");
        sessions.set(newSessionId, { server, transport });
      },
    });
    
    // Clean up on close
    transport.onclose = () => {
      const sid = transport.sessionId;
      if (sid) {
        logger.info({ sessionId: sid }, "Session closed");
        sessions.delete(sid);
      }
    };
    
    await server.connect(transport);
    await transport.handleRequest(req, res);
    return;
  }
  
  // Handle GET requests (SSE stream for existing session)
  if (req.method === "GET") {
    if (!sessionId || !sessions.has(sessionId)) {
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Invalid or missing session ID" }));
      return;
    }
    
    const session = sessions.get(sessionId)!;
    await session.transport.handleRequest(req, res);
    return;
  }
  
  // Handle DELETE requests (close session)
  if (req.method === "DELETE") {
    if (sessionId && sessions.has(sessionId)) {
      const session = sessions.get(sessionId)!;
      await session.transport.close();
      sessions.delete(sessionId);
      res.writeHead(200);
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
    return;
  }
  
  res.writeHead(405, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "Method not allowed" }));
}

// HTTP server
const httpServer = createServer(async (req, res) => {
  const url = parse(req.url || "", true);

  // CORS headers for browser clients
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, mcp-session-id");
  
  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  // Health check
  if (url.pathname === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ 
      status: "healthy",
      activeSessions: sessions.size,
    }));
    return;
  }

  // MCP endpoint
  if (url.pathname === "/mcp") {
    // Checked on every request, an existing session's included: a session id alone is not proof of anything.
    if (!authorized(req)) {
      logger.warn({ method: req.method, hasHeader: Boolean(req.headers.authorization) }, "Rejected an MCP request without a valid bearer token");
      res.writeHead(401, { "Content-Type": "application/json", "WWW-Authenticate": 'Bearer error="invalid_token"' });
      res.end(JSON.stringify({ error: "invalid_token", error_description: "Send the MCP auth token as: Authorization: Bearer <token>" }));
      return;
    }
    try {
      await handleMCPRequest(req, res);
    } catch (error: any) {
      logger.error({ error: error.message }, "MCP request error");
      if (!res.headersSent) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "Internal server error" }));
      }
    }
    return;
  }

  res.writeHead(404);
  res.end("Not found");
});

httpServer.listen(config.port, () => {
  logger.info({ port: config.port, meilisearch: config.meilisearchUrl, graphTools: graphEnabled, auth: Boolean(config.authToken) }, "MCP HTTP server started");
  if (!config.authToken) {
    logger.warn("MCP_AUTH_TOKEN is not set: anyone who can reach this port can search the knowledge base. Set it, or keep the port off untrusted networks.");
  }
});

// Graceful shutdown
process.on("SIGTERM", async () => {
  logger.info("Shutting down...");
  
  // Close all sessions
  for (const [sessionId, session] of sessions) {
    await session.transport.close();
  }
  sessions.clear();
  
  httpServer.close(() => {
    logger.info("Server closed");
    process.exit(0);
  });
});