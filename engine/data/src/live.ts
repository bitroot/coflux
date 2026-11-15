// Live delivery of what's written, to subscribers of a run.
//
// Where subscribers' connections are held depends on the host, so ingest only
// hands what it stored to a `Publisher`. `Hub` is a publisher that keeps its
// subscribers in memory, as callbacks it gives frames to, for a host where
// ingest and the connections are in the same process.

import {
  type LogSubscription,
  type MetricSubscription,
  type Subscription,
  liveFrame,
} from "./http.ts";
import { type LogEntry, logJson } from "./logs.ts";
import { type MetricEntry, metricJson } from "./metrics.ts";

export type Published =
  | { feed: "logs"; run: string; entries: LogEntry[] }
  | { feed: "metrics"; run: string; entries: MetricEntry[] };

export interface Publisher {
  publish(published: Published): void;
}

// What a subscriber's filter lets through, formatted as a frame, or null if
// nothing is.
export function deliverable(subscription: Subscription, published: Published): string | null {
  if (subscription.feed !== published.feed || subscription.run !== published.run) return null;
  const { execution, workspaces } = subscription;
  const matches = (entry: LogEntry | MetricEntry) =>
    (execution === null || entry.executionId === execution) &&
    (workspaces === null || workspaces.includes(entry.workspaceId));
  if (published.feed === "logs") {
    const entries = published.entries.filter(matches);
    return entries.length > 0 ? liveFrame(entries.map(logJson)) : null;
  }
  const { keys } = subscription as MetricSubscription;
  const entries = published.entries.filter(
    (entry) => matches(entry) && (keys === null || keys.includes(entry.key)),
  );
  return entries.length > 0 ? liveFrame(entries.map(metricJson)) : null;
}

interface Subscriber {
  subscription: LogSubscription | MetricSubscription;
  send: (frame: string) => void;
}

export class Hub implements Publisher {
  // By feed and run.
  private readonly subscribers = new Map<string, Set<Subscriber>>();

  // Returns a function that unsubscribes.
  subscribe(subscription: Subscription, send: (frame: string) => void): () => void {
    const key = `${subscription.feed}\0${subscription.run}`;
    let set = this.subscribers.get(key);
    if (!set) {
      set = new Set();
      this.subscribers.set(key, set);
    }
    const subscriber = { subscription, send };
    set.add(subscriber);
    return () => {
      set.delete(subscriber);
      if (set.size === 0 && this.subscribers.get(key) === set) this.subscribers.delete(key);
    };
  }

  publish(published: Published): void {
    const set = this.subscribers.get(`${published.feed}\0${published.run}`);
    if (!set) return;
    for (const { subscription, send } of [...set]) {
      const text = deliverable(subscription, published);
      if (text !== null) send(text);
    }
  }

  get size(): number {
    let count = 0;
    for (const set of this.subscribers.values()) count += set.size;
    return count;
  }
}
