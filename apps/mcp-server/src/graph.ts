/**
 * Graph tools: read-only questions put to the Graph API (GraphQL over the knowledge graph).
 *
 * Offered only when GRAPH_API_URL is set, so a deployment without the Graph API lists no tools it cannot run.
 * Shared by the stdio and the HTTP server.
 */

import type { Tool } from "@modelcontextprotocol/sdk/types.js";

/** Every tool this server offers only reads. Clients use this to decide what may run without asking. */
export const READ_ONLY = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false } as const;

const graphApiUrl = (process.env.GRAPH_API_URL || "").replace(/\/+$/, "");
const timeoutMs = parseInt(process.env.GRAPH_API_TIMEOUT_MS || "20000");

export const graphEnabled = graphApiUrl !== "";

const ENTITY = "uuid name summary groupId createdAt";
const RELATIONSHIP = "uuid name fact sourceUuid targetUuid createdAt validAt expiredAt";

export const graphTools: Tool[] = [
  {
    name: "graph_search_entities",
    description:
      "Search the knowledge graph for entities (people, systems, teams, technologies, concepts) matching a query. Returns each entity's name, summary and uuid.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string", description: "What to look for" },
        limit: { type: "number", description: "Max entities (default: 20, max: 50)" },
      },
      required: ["query"],
    },
  },
  {
    name: "graph_get_entity",
    description: "Look up one entity in the knowledge graph by name, or by uuid when you have it. Returns its summary.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "The entity's name" },
        uuid: { type: "string", description: "The entity's uuid (preferred when known)" },
      },
    },
  },
  {
    name: "graph_relationships",
    description:
      "List relationships (facts connecting two entities) in the knowledge graph, optionally centred on an entity name. Each has the fact in words and the uuids of both ends.",
    inputSchema: {
      type: "object",
      properties: {
        entity_name: { type: "string", description: "Centre the search on this entity" },
        limit: { type: "number", description: "Max relationships (default: 30, max: 100)" },
      },
    },
  },
  {
    name: "graph_entity_graph",
    description:
      "Fetch the neighbourhood of an entity: the relationships within a few hops of it. Use it to see how something connects to the rest of the knowledge graph.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "The entity at the centre" },
        depth: { type: "number", description: "How many hops out (default: 2, max: 4)" },
        limit: { type: "number", description: "Max relationships (default: 30, max: 100)" },
      },
      required: ["name"],
    },
  },
  {
    name: "graph_recent_episodes",
    description: "List the most recent episodes (pieces of source material) ingested into the knowledge graph.",
    inputSchema: {
      type: "object",
      properties: {
        limit: { type: "number", description: "Max episodes (default: 10, max: 50)" },
      },
    },
  },
  {
    name: "graph_stats",
    description: "Approximate size of the knowledge graph: counts from a broad sample, not exact totals.",
    inputSchema: { type: "object", properties: {} },
  },
];

const names = new Set(graphTools.map((t) => t.name));
export const isGraphTool = (name: string) => names.has(name);

const clamp = (value: unknown, fallback: number, max: number) => {
  const n = typeof value === "number" && Number.isFinite(value) ? Math.floor(value) : fallback;
  return Math.min(max, Math.max(1, n));
};
const text = (value: unknown) => (typeof value === "string" ? value.trim() : "");

async function gql<T>(query: string, variables: Record<string, unknown>): Promise<T> {
  if (!graphEnabled) throw new Error("The Graph API is not configured (GRAPH_API_URL is not set).");
  let res: Response;
  try {
    res = await fetch(`${graphApiUrl}/graphql`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (error: any) {
    throw new Error(`Could not reach the Graph API: ${error?.name === "TimeoutError" ? "it did not answer in time" : error?.message || "connection failed"}`);
  }
  if (!res.ok) throw new Error(`The Graph API answered ${res.status}.`);
  const body = (await res.json()) as { data?: T; errors?: { message?: string }[] };
  if (body.errors?.length) throw new Error(`The Graph API reported: ${body.errors.map((e) => e.message || "an error").join("; ").slice(0, 500)}`);
  if (!body.data) throw new Error("The Graph API returned nothing.");
  return body.data;
}

/** Long episode text is cut so one call cannot flood the client. */
const short = (value: unknown, max: number) => (typeof value === "string" && value.length > max ? `${value.slice(0, max)}… (cut)` : value);

export async function callGraphTool(name: string, args: Record<string, unknown> = {}): Promise<unknown> {
  switch (name) {
    case "graph_search_entities": {
      const query = text(args.query);
      if (!query) throw new Error("Give a query to search for.");
      const data = await gql<{ searchEntities: unknown[] }>(`query ($pattern: String!, $limit: Int!) { searchEntities(pattern: $pattern, limit: $limit) { ${ENTITY} } }`, {
        pattern: query,
        limit: clamp(args.limit, 20, 50),
      });
      return { total: data.searchEntities.length, entities: data.searchEntities };
    }
    case "graph_get_entity": {
      const uuid = text(args.uuid);
      const entityName = text(args.name);
      if (!uuid && !entityName) throw new Error("Give the entity's name or uuid.");
      const data = await gql<{ entity: unknown | null }>(`query ($uuid: String, $name: String) { entity(uuid: $uuid, name: $name) { ${ENTITY} } }`, {
        uuid: uuid || null,
        name: uuid ? null : entityName,
      });
      return data.entity ? { found: true, entity: data.entity } : { found: false, message: "No such entity in the knowledge graph." };
    }
    case "graph_relationships": {
      const data = await gql<{ relationships: unknown[] }>(`query ($limit: Int!, $entityName: String) { relationships(limit: $limit, entityName: $entityName) { ${RELATIONSHIP} } }`, {
        limit: clamp(args.limit, 30, 100),
        entityName: text(args.entity_name) || null,
      });
      return { total: data.relationships.length, relationships: data.relationships };
    }
    case "graph_entity_graph": {
      const centre = text(args.name);
      if (!centre) throw new Error("Give the name of the entity at the centre.");
      const data = await gql<{ entityGraph: unknown[] }>(
        `query ($centerName: String!, $depth: Int!, $limit: Int!) { entityGraph(centerName: $centerName, depth: $depth, limit: $limit) { ${RELATIONSHIP} } }`,
        { centerName: centre, depth: clamp(args.depth, 2, 4), limit: clamp(args.limit, 30, 100) },
      );
      return { centre, total: data.entityGraph.length, relationships: data.entityGraph };
    }
    case "graph_recent_episodes": {
      const data = await gql<{ episodes: { content?: unknown }[] }>(`query ($limit: Int!) { episodes(limit: $limit) { uuid name content createdAt validAt } }`, { limit: clamp(args.limit, 10, 50) });
      return { total: data.episodes.length, episodes: data.episodes.map((e) => ({ ...e, content: short(e.content, 1500) })) };
    }
    case "graph_stats": {
      const data = await gql<{ stats: unknown }>(`query { stats { entityCount relationshipCount episodeCount } }`, {});
      return { approximate: true, note: "Counts come from a broad sample of the graph, not exact totals.", ...(data.stats as object) };
    }
    default:
      throw new Error(`Unknown tool: ${name}`);
  }
}
