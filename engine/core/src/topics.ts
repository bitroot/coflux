// Live, read-only views over the database. Wire-compatible with Topical, so Studio
// and the CLI don't change.
//
// A topic holds the last value it sent, and only while someone is subscribed. An
// event marks part of a topic dirty, and that part is rebuilt from SQL and compared.
// The cached value is lost across hibernation, in which case the next change sends
// the whole value as a reset. Nothing changes while the engine sleeps, because it's
// the only writer, so that reset is only ever a larger frame, never a surprise.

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
  // Null for a topic that doesn't exist. `part` rebuilds one key under `root`.
  full(): Json | undefined;
  root: string[];
  part(key: string): Json | undefined;
}

interface Topic {
  path: string;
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

export class Topics {
  private readonly topics = new Map<string, Topic>();
  private readonly connections = new Map<ConnId, Map<number, string>>();

  constructor(
    private readonly route: (path: string) => TopicSource | null,
    private readonly emit: (effect: Effect) => void,
  ) {}

  // Re-establishes subscriptions after hibernation. The values come back lazily.
  restore(conn: ConnId, subscriptions: Record<string, string>): void {
    for (const [channel, path] of Object.entries(subscriptions)) {
      this.add(conn, Number(channel), path);
    }
  }

  private add(conn: ConnId, channel: number, path: string): Topic | null {
    let topic = this.topics.get(path);
    if (!topic) {
      const source = this.route(path);
      if (!source) return null;
      topic = { path, source, subscribers: new Map(), value: undefined, dirty: new Set() };
      this.topics.set(path, topic);
    }
    let channels = topic.subscribers.get(conn);
    if (!channels) topic.subscribers.set(conn, (channels = new Set()));
    channels.add(channel);
    let connection = this.connections.get(conn);
    if (!connection) this.connections.set(conn, (connection = new Map()));
    connection.set(channel, path);
    return topic;
  }

  private send(conn: ConnId, frame: Json): void {
    this.emit({ type: "send", conn, frame: JSON.stringify(frame) });
  }

  private attach(conn: ConnId): void {
    const subscriptions = Object.fromEntries(this.connections.get(conn) ?? []);
    this.emit({ type: "attach", conn, attachment: { kind: "topics", subscriptions } });
  }

  capture(path: string): Json | undefined {
    return this.route(path)?.full();
  }

  message(conn: ConnId, text: string): void {
    const frame = JSON.parse(text) as Json[];
    if (frame[0] === REQUEST.subscribe) {
      const channel = frame[1] as number;
      const topicPath = frame[2] as string | string[];
      const path = Array.isArray(topicPath) ? topicPath.join("/") : topicPath;
      const topic = this.add(conn, channel, path);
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
    const path = connection?.get(channel);
    if (path === undefined) return;
    connection!.delete(channel);
    const topic = this.topics.get(path)!;
    const channels = topic.subscribers.get(conn)!;
    channels.delete(channel);
    if (channels.size === 0) topic.subscribers.delete(conn);
    if (topic.subscribers.size === 0) this.topics.delete(path);
  }

  closed(conn: ConnId): void {
    for (const channel of this.connections.get(conn)?.keys() ?? []) {
      this.remove(conn, channel);
    }
    this.connections.delete(conn);
  }

  touch(path: string, key?: string): void {
    const topic = this.topics.get(path);
    if (!topic || topic.dirty === "all") return;
    if (key === undefined) topic.dirty = "all";
    else topic.dirty.add(key);
  }

  flush(): void {
    for (const topic of this.topics.values()) {
      const { dirty } = topic;
      if (dirty !== "all" && dirty.size === 0) continue;
      topic.dirty = new Set();

      if (topic.value === undefined || dirty === "all") {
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
        const value = topic.source.part(key);
        if (value === undefined) continue;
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
    for (const topic of this.topics.values()) topic.value = undefined;
  }
}
