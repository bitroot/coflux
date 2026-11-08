// Live, read-only views over the database. Wire-compatible with Topical, so Studio
// and the CLI don't change.
//
// A topic holds the last value it sent, and only while someone is subscribed. An
// event marks part of a topic dirty, and that part is rebuilt from SQL and compared.
// The cached value is lost across hibernation, in which case the next change sends
// the whole value as a reset. Nothing changes while the engine sleeps, because it's
// the only writer, so that reset is only ever a larger frame, never a surprise.
//
// A connection can see the workspaces its grant covers and nothing else. A topic
// about one workspace is refused outright to a grant that doesn't cover it; one
// that lists across workspaces is filtered, and held once per grant.

import type { ConnId, Effect } from "./host.ts";

export type Json =
  | null
  | boolean
  | number
  | string
  | Json[]
  | { [key: string]: Json };

type Update = [0, string[], Json] | [1, string[], string];

export interface TopicSource {
  // Null for a topic that doesn't exist. `part` rebuilds one key under `root`, or
  // gives undefined for one that's gone; without it, any change rebuilds the
  // whole value.
  full(): Json | undefined;
  root: string[];
  part?(key: string): Json | undefined;
  // Turns the keys touched into the keys under `root` to rebuild, or "all" for
  // the whole value. Without it, they're the same keys.
  affected?(touched: Set<string>): Set<string> | "all";
  // Topics showing the same thing from different places, to be touched as one.
  group?: string;
  // Whether what it shows depends on the subscriber's grant.
  scoped?: boolean;
}

export type Route = (path: string, scopes: string[]) => TopicSource | null | "forbidden";

interface Topic {
  path: string;
  key: string;
  source: TopicSource;
  subscribers: Map<ConnId, Set<number>>;
  value: Json | undefined;
  dirty: Set<string> | "all";
}

const REQUEST = { subscribe: 2, unsubscribe: 3 };
const RESPONSE = { error: 0, reset: 2, updates: 3 };

function diff(path: string[], before: Json, after: Json, out: Update[]): void {
  if (
    typeof before === "object" &&
    typeof after === "object" &&
    before !== null &&
    after !== null &&
    !Array.isArray(before) &&
    !Array.isArray(after)
  ) {
    for (const key in before) {
      if (!(key in after)) out.push([1, path, key]);
    }
    for (const key in after) {
      if (key in before) {
        diff([...path, key], before[key]!, after[key]!, out);
      } else {
        out.push([0, [...path, key], after[key]!]);
      }
    }
  } else if (JSON.stringify(before) !== JSON.stringify(after)) {
    out.push([0, path, after]);
  }
}

function at(value: Json, path: string[]): { [key: string]: Json } {
  let node = value;
  for (const key of path) node = (node as { [key: string]: Json })[key]!;
  return node as { [key: string]: Json };
}

const FULL = ["*"];

export class Topics {
  // By path, and then by grant for those that are scoped.
  private readonly topics = new Map<string, Map<string, Topic>>();
  private readonly connections = new Map<ConnId, Map<number, Topic>>();
  private readonly grants = new Map<ConnId, string[]>();
  private readonly groups = new Map<string, Set<Topic>>();

  constructor(
    private readonly route: Route,
    private readonly emit: (effect: Effect) => void,
  ) {}

  // Re-establishes subscriptions after hibernation. The values come back lazily.
  restore(conn: ConnId, subscriptions: Record<string, string>, scopes: string[] = FULL): void {
    this.grants.set(conn, scopes);
    for (const [channel, path] of Object.entries(subscriptions)) {
      this.add(conn, Number(channel), path);
    }
  }

  // What a connection is granted, for as long as it's open.
  grant(conn: ConnId, scopes: string[]): void {
    this.grants.set(conn, scopes);
  }

  private add(conn: ConnId, channel: number, path: string): Topic | null | "forbidden" {
    const scopes = this.grants.get(conn) ?? FULL;
    const variants = this.topics.get(path);
    const grantKey = scopes.join("\0");
    let topic = variants?.get(grantKey) ?? variants?.get("");
    // An unscoped topic is shared, but who may subscribe is still a question.
    if (topic && !topic.source.scoped && grantKey !== "*") {
      if (this.route(path, scopes) === "forbidden") return "forbidden";
    }
    if (!topic) {
      const source = this.route(path, scopes);
      if (source === null || source === "forbidden") return source;
      const key = source.scoped ? grantKey : "";
      topic = { path, key, source, subscribers: new Map(), value: undefined, dirty: new Set() };
      if (variants) variants.set(key, topic);
      else this.topics.set(path, new Map([[key, topic]]));
      if (source.group !== undefined) {
        let group = this.groups.get(source.group);
        if (!group) this.groups.set(source.group, (group = new Set()));
        group.add(topic);
      }
    }
    let channels = topic.subscribers.get(conn);
    if (!channels) topic.subscribers.set(conn, (channels = new Set()));
    channels.add(channel);
    let connection = this.connections.get(conn);
    if (!connection) this.connections.set(conn, (connection = new Map()));
    connection.set(channel, topic);
    return topic;
  }

  private send(conn: ConnId, frame: Json): void {
    this.emit({ type: "send", conn, frame: JSON.stringify(frame) });
  }

  private attach(conn: ConnId): void {
    const subscriptions = Object.fromEntries(
      [...(this.connections.get(conn) ?? [])].map(([channel, topic]) => [channel, topic.path]),
    );
    const workspaces = this.grants.get(conn) ?? FULL;
    this.emit({ type: "attach", conn, attachment: { kind: "topics", subscriptions, workspaces } });
  }

  capture(path: string, scopes: string[]): Json | undefined | "forbidden" {
    const source = this.route(path, scopes);
    return source === "forbidden" ? source : source?.full();
  }

  message(conn: ConnId, text: string): void {
    const frame = JSON.parse(text) as Json[];
    if (frame[0] === REQUEST.subscribe) {
      const channel = frame[1] as number;
      const topicPath = frame[2] as string | string[];
      const path = Array.isArray(topicPath) ? topicPath.join("/") : topicPath;
      const topic = this.add(conn, channel, path);
      if (topic === "forbidden") {
        this.send(conn, [RESPONSE.error, channel, "forbidden"]);
        return;
      }
      const value = topic ? (topic.value ?? topic.source.full()) : undefined;
      if (!topic || value === undefined) {
        if (topic) this.remove(conn, channel);
        this.send(conn, [RESPONSE.error, channel, "not_found"]);
        return;
      }
      topic.value = value;
      this.send(conn, [RESPONSE.reset, channel, value]);
      this.attach(conn);
    } else if (frame[0] === REQUEST.unsubscribe) {
      this.remove(conn, frame[1] as number);
      this.attach(conn);
    }
  }

  private remove(conn: ConnId, channel: number): void {
    const connection = this.connections.get(conn);
    const topic = connection?.get(channel);
    if (topic === undefined) return;
    connection!.delete(channel);
    const channels = topic.subscribers.get(conn)!;
    channels.delete(channel);
    if (channels.size === 0) topic.subscribers.delete(conn);
    if (topic.subscribers.size > 0) return;
    const variants = this.topics.get(topic.path)!;
    variants.delete(topic.key);
    if (variants.size === 0) this.topics.delete(topic.path);
    const { group } = topic.source;
    if (group === undefined) return;
    const topics = this.groups.get(group)!;
    topics.delete(topic);
    if (topics.size === 0) this.groups.delete(group);
  }

  closed(conn: ConnId): void {
    for (const channel of this.connections.get(conn)?.keys() ?? []) {
      this.remove(conn, channel);
    }
    this.connections.delete(conn);
    this.grants.delete(conn);
  }

  touch(path: string, key?: string): void {
    for (const topic of this.topics.get(path)?.values() ?? []) {
      if (topic.dirty === "all") continue;
      if (key === undefined) topic.dirty = "all";
      else topic.dirty.add(key);
    }
  }

  private *all(): Generator<Topic> {
    for (const variants of this.topics.values()) yield* variants.values();
  }

  touchGroup(group: string, key: string): void {
    for (const topic of this.groups.get(group) ?? []) {
      if (topic.dirty !== "all") topic.dirty.add(key);
    }
  }

  // Rebuilds a group's topics whole, as for a run brought back from cold
  // storage, whose topics were built from its bundle.
  resetGroup(group: string): void {
    for (const topic of this.groups.get(group) ?? []) topic.dirty = "all";
  }

  flush(): void {
    for (const topic of this.all()) {
      let { dirty } = topic;
      if (dirty !== "all" && dirty.size === 0) continue;
      topic.dirty = new Set();
      if (topic.value !== undefined && dirty !== "all" && topic.source.affected) {
        dirty = topic.source.affected(dirty);
      }

      if (topic.value === undefined || dirty === "all" || !topic.source.part) {
        const value = topic.source.full();
        if (value === undefined) continue;
        if (topic.value === undefined) {
          topic.value = value;
          this.broadcast(topic, (channel) => [RESPONSE.reset, channel, value]);
        } else {
          const updates: Update[] = [];
          diff([], topic.value, value, updates);
          topic.value = value;
          this.update(topic, updates);
        }
        continue;
      }

      const updates: Update[] = [];
      const parent = at(topic.value, topic.source.root);
      for (const key of dirty) {
        const value = topic.source.part!(key);
        if (value === undefined) {
          if (key in parent) {
            updates.push([1, topic.source.root, key]);
            delete parent[key];
          }
          continue;
        }
        const path = [...topic.source.root, key];
        if (key in parent) diff(path, parent[key]!, value, updates);
        else updates.push([0, path, value]);
        parent[key] = value;
      }
      this.update(topic, updates);
    }
  }

  private update(topic: Topic, updates: Update[]): void {
    if (updates.length === 0) return;
    this.broadcast(topic, (channel) => [RESPONSE.updates, channel, updates]);
  }

  private broadcast(topic: Topic, frame: (channel: number) => Json): void {
    for (const [conn, channels] of topic.subscribers) {
      for (const channel of channels) this.send(conn, frame(channel));
    }
  }

  // Forgets every cached value, as hibernation would.
  dropValues(): void {
    for (const topic of this.all()) topic.value = undefined;
  }
}
