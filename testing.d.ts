import type { Snapshot, Task, TaskState } from "@pal-lang/sdk/hub";

/** The parts of the conformance kit. */
export type ConformancePart = "hello" | "snapshot" | "events" | "tasks" | "trace";

export interface ConformanceOptions {
  /** Default: every part. */
  readonly parts?: readonly ConformancePart[];
  /** A token of another project on the same hub: checks that it gets 403 on this project. Skipped without it. */
  readonly otherToken?: string;
  /** That other project's name: checks that this project's token gets 403 there. */
  readonly otherProject?: string;
  /**
   * Appends one hub-to-ground event of `kind` to this project's log and gives its seq (or the envelope). The stream,
   * long poll and acknowledgement checks are skipped without it.
   */
  readonly publish?: (kind: string, data: unknown) => Promise<number | { readonly seq: number }> | number | { readonly seq: number };
  /** Makes the hub drop old events and gives a cursor older than its oldest kept event. The 410 check is skipped without it. */
  readonly expire?: () => Promise<number> | number;
  /**
   * Holds `task` on the hub (as if a person wrote it) and sends it to the ground as a `task` event. The `tasks` part,
   * but its unknown-task check, is skipped without it. `raisedBy` (the `trace` part only): the id of the ground `needs`
   * event the task answers, whose `trace.starts` the hub takes as the task's correlation id.
   */
  readonly putTask?: (task: Task, raisedBy?: string) => unknown;
  /** Makes one of the hub's own moves (the author answered: `sent`; `withdrawn`; `confirmed`), `text` in the thread. */
  readonly moveTask?: (id: string, to: TaskState, text: string | null) => unknown;
  /** Sent as `Pal-Client-Id`. Default: a new ULID per run. */
  readonly clientId?: string;
}

/**
 * Registers `node:test` suites that drive a hub through protocol version 1 over plain `fetch`. Run it against a
 * project kept for tests: the `snapshot` part replaces that project's snapshot.
 */
export declare function runHubConformance(baseUrl: string, token: string, project: string, options?: ConformanceOptions): void;

/** A valid task in state `sent`, with `overrides` applied. */
export declare function sampleTask(overrides?: Partial<Task>): Task;

/** A small valid snapshot: `count` decisions under one story; `extra` goes into a note so digests differ per run. */
export declare function sampleSnapshot(project: string, options?: { readonly count?: number; readonly extra?: string }): Snapshot;
